"""取包批次：建批时从同一现库版本核对并保留一整套包，之后凭批次号+摘要取包。

与需求逐条对应：

- **建批**：请求给出 `<name, tag, sha256>` 清单。整批只在一个确定的现库版本
  （建批瞬间解析出的 release 目录）上核对索引与文件。任一包缺件、摘要不符
  （索引或文件）、size 不符、已下架，整批拒绝并逐条列出问题，**不创建批次、
  不开放部分下载**。
- **保留**：校验通过后把清单内每个 blob 复制进 `batches/<id>/blobs/`，并写
  `meta.json`。批次从此自包含：此后 `current` 切到别的现库、退役 release 目录
  被移走、或服务重启，只要批次未关闭，取包依旧可用。
- **取包**：只能取该批清单内的摘要；每次取包都重新读 `takedowns.db` 判定，
  下架即 404；下架库读不到则 503 停供；保留文件摘要不符则 404（fail-closed）。
- **关闭**：标记 closed 后不再受理下载，并删除该批保留文件；其他批次不受影响。
  关闭幂等。
- 批次状态全部落盘在 `meta.json`，重启时从磁盘恢复，无需额外数据库。
"""

from __future__ import annotations

import json
import os
import re
import shutil
import threading
import uuid
from datetime import datetime, timezone
from pathlib import Path

from .storage import connect, is_digest, sha256_bytes

BATCH_ID_RE = re.compile(r"^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$")
BLOBS_SUBDIR = "blobs"
META_FILE = "meta.json"


def _now() -> str:
    return datetime.now(timezone.utc).isoformat()


class BatchError(ValueError):
    """建批请求本身不合法（清单为空、格式错误、批内重复等）。"""


class BatchNotFound(LookupError):
    """批次不存在、批次号格式非法，或摘要不在该批清单内。"""


class BatchClosed(RuntimeError):
    """批次已关闭：不再受理取包。"""


class BatchItemProblem:
    """清单里单条包的问题描述。"""

    def __init__(self, index: int, name: str, tag: str, sha256: str, reason: str):
        self.index = index
        self.name = name
        self.tag = tag
        self.sha256 = sha256
        self.reason = reason

    def as_dict(self) -> dict:
        return {
            "index": self.index,
            "name": self.name,
            "tag": self.tag,
            "sha256": self.sha256,
            "reason": self.reason,
        }


class BatchProblems(RuntimeError):
    """整批校验失败：携带逐条问题，整批不开放下载。"""

    def __init__(self, problems: list[BatchItemProblem]):
        self.problems = problems
        super().__init__(f"{len(problems)} item(s) failed batch validation")

    def as_dict(self) -> dict:
        return {
            "error": "batch validation failed",
            "message": "整批被拒绝：未创建批次，不开放部分下载",
            "problems": [p.as_dict() for p in self.problems],
        }


class BatchStore:
    """批次元数据 + 保留文件的磁盘存储。线程安全，可在重启后自愈。"""

    def __init__(self, batches_dir: Path):
        self.batches_dir = Path(batches_dir)
        self.lock = threading.RLock()

    # ---------- 路径 ----------

    def _batch_dir(self, batch_id: str) -> Path:
        return self.batches_dir / batch_id

    def _blobs_dir(self, batch_id: str) -> Path:
        return self._batch_dir(batch_id) / BLOBS_SUBDIR

    def _meta_path(self, batch_id: str) -> Path:
        return self._batch_dir(batch_id) / META_FILE

    # ---------- 元数据 ----------

    def _read_meta(self, batch_id: str) -> dict | None:
        try:
            return json.loads(self._meta_path(batch_id).read_text())
        except FileNotFoundError:
            return None
        except (OSError, ValueError) as exc:
            raise BatchNotFound(f"batch {batch_id} metadata unreadable: {exc}") from exc

    def _write_meta(self, batch_id: str, meta: dict) -> None:
        path = self._meta_path(batch_id)
        path.parent.mkdir(parents=True, exist_ok=True)
        tmp = path.with_name(META_FILE + ".tmp")
        tmp.write_text(json.dumps(meta, ensure_ascii=False, indent=2))
        os.replace(tmp, path)

    def _validate_id(self, batch_id: str) -> None:
        if not BATCH_ID_RE.fullmatch(batch_id or ""):
            raise BatchNotFound("batch not found")

    def get(self, batch_id: str) -> dict:
        self._validate_id(batch_id)
        meta = self._read_meta(batch_id)
        if meta is None:
            raise BatchNotFound("batch not found")
        return meta

    # ---------- 建批 ----------

    @staticmethod
    def _parse_items(raw_items: list[dict]) -> list[dict]:
        if not raw_items:
            raise BatchError("batch item list is empty")
        items: list[dict] = []
        seen: set[str] = set()
        for idx, raw in enumerate(raw_items):
            name = (raw.get("name") or "").strip()
            tag = (raw.get("tag") or "").strip()
            digest = (raw.get("sha256") or "").strip().lower()
            if not name or not tag:
                raise BatchError(f"item[{idx}]: name and tag are required")
            if not is_digest(digest):
                raise BatchError(f"item[{idx}]: invalid sha256 {digest!r}")
            if digest in seen:
                raise BatchError(f"item[{idx}]: duplicate sha256 in batch {digest}")
            seen.add(digest)
            items.append({"name": name, "tag": tag, "sha256": digest})
        return items

    def _validate_against_release(
        self,
        items: list[tuple[int, dict]],
        release_dir: Path,
        problems: list[BatchItemProblem],
    ) -> None:
        """核对索引 + 磁盘文件；问题逐条追加到 problems。

        items 为 (原始序号, 条目) 对，保证问题里报告的 index 对应请求清单。
        """
        conn = connect(release_dir / "registry.db")
        try:
            for idx, item in items:
                digest = item["sha256"]
                row = conn.execute(
                    "SELECT name, tag, sha256, size FROM artifacts"
                    " WHERE name=? AND tag=?",
                    (item["name"], item["tag"]),
                ).fetchone()
                if row is None:
                    problems.append(BatchItemProblem(
                        idx, item["name"], item["tag"], digest,
                        "missing: no index entry for name/tag in current registry",
                    ))
                    continue
                if row["sha256"] != digest:
                    problems.append(BatchItemProblem(
                        idx, item["name"], item["tag"], digest,
                        "digest mismatch: index for "
                        f"{item['name']}:{item['tag']} has {row['sha256']}",
                    ))
                    continue
                path = release_dir / BLOBS_SUBDIR / digest
                if not path.is_file():
                    problems.append(BatchItemProblem(
                        idx, item["name"], item["tag"], digest,
                        "missing: blob file not found in current registry",
                    ))
                    continue
                data = path.read_bytes()
                actual = sha256_bytes(data)
                if actual != digest:
                    problems.append(BatchItemProblem(
                        idx, item["name"], item["tag"], digest,
                        f"digest mismatch: file content hashes to {actual}",
                    ))
                    continue
                if row["size"] != len(data):
                    problems.append(BatchItemProblem(
                        idx, item["name"], item["tag"], digest,
                        "size mismatch: index size differs from file size",
                    ))
                    continue
        finally:
            conn.close()

    def create(
        self,
        raw_items: list[dict],
        release_dir: Path,
        release_name: str,
        takedown_snapshot,
        confirm: bool = True,
    ) -> dict:
        """校验整批并落盘保留文件。

        - release_dir / release_name：建批瞬间锁定的同一现库版本。
        - takedown_snapshot: 无参可调用对象，返回当前下架集合；
          读不到下架库时必须抛异常（由接口层转成 503）。
        下架集合在核对前后各取一次；期间若有变化则整批拒绝。
        - confirm=False 时批次落为 pending，需另行 confirm 才能取包。
        """
        with self.lock:
            items = self._parse_items(raw_items)
            blocked = takedown_snapshot()
            problems: list[BatchItemProblem] = []
            for idx, item in enumerate(items):
                if item["sha256"] in blocked:
                    problems.append(BatchItemProblem(
                        idx, item["name"], item["tag"], item["sha256"],
                        "taken down: artifact is no longer downloadable",
                    ))
            unchecked = [(idx, i) for idx, i in enumerate(items)
                         if i["sha256"] not in blocked]
            self._validate_against_release(unchecked, release_dir, problems)
            if problems:
                raise BatchProblems(problems)

            # 复制前再取下架集合，确认核对期间没有新增下架
            blocked_again = takedown_snapshot()
            newly_blocked = [
                (idx, i) for idx, i in enumerate(items) if i["sha256"] in blocked_again
            ]
            if newly_blocked:
                raise BatchProblems([
                    BatchItemProblem(
                        idx, i["name"], i["tag"], i["sha256"],
                        "taken down: artifact is no longer downloadable",
                    )
                    for idx, i in newly_blocked
                ])
            # 建批时保留整批文件；确认后的批次只依赖批次目录内的文件
            return self._persist(
                items, release_dir, release_name, takedown_snapshot, confirm
            )

    def _persist(
        self,
        items: list[dict],
        release_dir: Path,
        release_name: str,
        takedown_snapshot,
        confirm: bool,
    ) -> dict:
        batch_id = str(uuid.uuid4())
        batch_dir = self._batch_dir(batch_id)
        meta = {
            "batch_id": batch_id,
            "state": "open" if confirm else "pending",
            "created_at": _now(),
            "closed_at": None,
            "release": release_name,
            # 记录建批锁定的版本路径；批次取包不依赖它，只用于审计/说明
            "release_dir": str(release_dir),
            "items": [
                dict(i, size=(release_dir / BLOBS_SUBDIR / i["sha256"]).stat().st_size)
                for i in items
            ],
        }

        staging = batch_dir.with_name(batch_id + ".tmp")
        try:
            staging.mkdir(parents=True, exist_ok=False)
            (staging / BLOBS_SUBDIR).mkdir()
            bad_copies: list[BatchItemProblem] = []
            for idx, item in enumerate(meta["items"]):
                src = release_dir / BLOBS_SUBDIR / item["sha256"]
                dst = staging / BLOBS_SUBDIR / item["sha256"]
                shutil.copy2(src, dst)
                # 保留副本自校验：摘要必须与清单一致
                if sha256_bytes(dst.read_bytes()) != item["sha256"]:
                    bad_copies.append(BatchItemProblem(
                        idx, item["name"], item["tag"], item["sha256"],
                        "retained copy digest mismatch after copying",
                    ))
            if bad_copies:
                raise BatchProblems(bad_copies)
            # 复制完成后再取下架集合：期间新增下架则该批拒绝（fail-closed）
            blocked_after_copy = takedown_snapshot()
            if any(item["sha256"] in blocked_after_copy for item in meta["items"]):
                raise BatchProblems([
                    BatchItemProblem(
                        idx, item["name"], item["tag"], item["sha256"],
                        "taken down while staging batch: artifact is no longer downloadable",
                    )
                    for idx, item in enumerate(meta["items"])
                    if item["sha256"] in blocked_after_copy
                ])
            (staging / META_FILE).write_text(
                json.dumps(meta, ensure_ascii=False, indent=2)
            )
            os.replace(staging, batch_dir)
        except BatchProblems:
            shutil.rmtree(staging, ignore_errors=True)
            raise
        except Exception:
            shutil.rmtree(staging, ignore_errors=True)
            shutil.rmtree(batch_dir, ignore_errors=True)
            raise

        return meta

    # ---------- 取包 ----------

    def _find_item(self, meta: dict, digest: str) -> dict | None:
        for item in meta.get("items", []):
            if item["sha256"] == digest:
                return item
        return None

    def locate_blob(self, batch_id: str, digest: str, takedown_is_blocked) -> dict:
        """读取某批内某个摘要的保留文件内容。

        调用方须先确认下架库可读；takedown_is_blocked(digest) 每次取包都判一次。
        违规情形（批次已关、摘要不在清单、已下架、保留文件丢失/不符）一律拒绝。
        读取与校验都在批次锁内完成，避免与 close 释放文件并发时读到半截数据。
        """
        if not is_digest(digest):
            raise ValueError("invalid sha256")
        with self.lock:
            meta = self.get(batch_id)
            if meta.get("state") != "open":
                if meta.get("state") == "pending":
                    raise BatchClosed(f"batch {batch_id} is not confirmed")
                raise BatchClosed(f"batch {batch_id} is closed")
            item = self._find_item(meta, digest)
            if item is None:
                raise BatchNotFound("artifact not in this batch")
            path = self._blobs_dir(batch_id) / digest
            if not path.is_file():
                # 保留文件不见了：即便批次仍标 open 也不能放行
                raise BatchNotFound("retained blob missing for open batch")
            if takedown_is_blocked(digest):
                raise BatchNotFound("artifact not found")
            data = path.read_bytes()
            if sha256_bytes(data) != digest:
                raise BatchNotFound("retained blob corrupted")
            if item.get("size") is not None and len(data) != item["size"]:
                raise BatchNotFound("retained blob size mismatch")
            return {"data": data, "name": item["name"], "tag": item["tag"]}

    def verify(self, batch_id: str, takedown_snapshot) -> dict:
        """确认批次：重新校验保留文件、下架库可读与清单完好。幂等。"""
        with self.lock:
            meta = self.get(batch_id)
            takedown_snapshot()
            if meta.get("state") == "closed":
                raise BatchClosed(f"batch {batch_id} is closed")
            missing = []
            for item in meta.get("items", []):
                path = self._blobs_dir(batch_id) / item["sha256"]
                if not path.is_file():
                    missing.append({"sha256": item["sha256"], "reason": "file missing"})
                    continue
                data = path.read_bytes()
                if sha256_bytes(data) != item["sha256"]:
                    missing.append({"sha256": item["sha256"], "reason": "digest mismatch"})
                elif item.get("size") is not None and len(data) != item["size"]:
                    missing.append({"sha256": item["sha256"], "reason": "size mismatch"})
            if missing:
                raise BatchProblems([
                    BatchItemProblem(0, "", "", m["sha256"], m["reason"])
                    for m in missing
                ])
            if meta.get("state") == "pending":
                meta["state"] = "open"
                self._write_meta(batch_id, meta)
            return meta

    # ---------- 查询 ----------

    def list_batches(self) -> list[dict]:
        result = []
        if not self.batches_dir.is_dir():
            return result
        for entry in sorted(self.batches_dir.iterdir()):
            if not entry.is_dir() or not BATCH_ID_RE.fullmatch(entry.name):
                continue
            try:
                meta = self.get(entry.name)
            except BatchNotFound:
                result.append({"batch_id": entry.name, "state": "unreadable"})
                continue
            result.append({
                "batch_id": meta["batch_id"],
                "state": meta["state"],
                "created_at": meta.get("created_at"),
                "closed_at": meta.get("closed_at"),
                "release": meta.get("release"),
                "item_count": len(meta.get("items", [])),
            })
        return result

    # ---------- 关闭 ----------

    def close(self, batch_id: str) -> dict:
        with self.lock:
            meta = self.get(batch_id)
            if meta.get("state") == "closed":
                # 幂等：确保保留文件确已释放，再返回原记录
                shutil.rmtree(self._blobs_dir(batch_id), ignore_errors=True)
                return dict(meta, already_closed=True)
            # open 或 pending 都直接转为 closed 并释放文件；
            # 先落盘状态（下载/确认立刻不再受理），再删文件。
            meta["state"] = "closed"
            meta["closed_at"] = _now()
            self._write_meta(batch_id, meta)
            shutil.rmtree(self._blobs_dir(batch_id), ignore_errors=True)
            return meta

    # ---------- 启动自愈 ----------

    def recover(self) -> dict:
        """启动时对齐磁盘：清掉 tmp 残留、清掉已关闭批次的文件。

        open 批次原样保留——这是服务重启后仍能继续取包的基础。
        """
        self.batches_dir.mkdir(parents=True, exist_ok=True)
        cleaned = 0
        for entry in sorted(self.batches_dir.iterdir()):
            if entry.name.endswith(".tmp"):
                shutil.rmtree(entry, ignore_errors=True)
                continue
            if not entry.is_dir() or not BATCH_ID_RE.fullmatch(entry.name):
                continue
            try:
                meta = self.get(entry.name)
            except BatchNotFound:
                continue
            if meta.get("state") == "closed" and (entry / BLOBS_SUBDIR).exists():
                shutil.rmtree(entry / BLOBS_SUBDIR, ignore_errors=True)
                cleaned += 1
        return {"batches_dir": str(self.batches_dir), "closed_blobs_cleaned": cleaned}
