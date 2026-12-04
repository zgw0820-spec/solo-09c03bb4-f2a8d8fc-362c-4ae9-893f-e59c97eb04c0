"""FastAPI 接口层。

供包接口（索引/列表/下载/批次取包）先做下架库健康检查：下架库读不到一律 503 暂停供包。
"""

from __future__ import annotations

import sqlite3

from fastapi import Depends, FastAPI, Header, HTTPException, Request, Response
from pydantic import BaseModel, Field

from . import batches, recovery
from .batches import BatchClosed, BatchError, BatchNotFound, BatchProblems
from .storage import (
    assert_digest,
    blob_path,
    connect,
    is_digest,
    registry_db_of,
    sha256_bytes,
    write_blob,
)
from .takedowns import TakedownStore, TakedownUnavailable


class TakedownRequest(BaseModel):
    sha256: str = Field(..., description="要下架制品的 SHA-256（64 位十六进制）")
    reason: str | None = None


class PrepareRequest(BaseModel):
    snapshot: str = Field(..., description="snapshots/ 下的快照目录名")


class BatchItemRequest(BaseModel):
    name: str = Field(..., description="包名")
    tag: str = Field(..., description="标签")
    sha256: str = Field(..., description="预期 SHA-256（64 位十六进制）")


class CreateBatchRequest(BaseModel):
    items: list[BatchItemRequest] = Field(..., description="整批包的清单")
    confirm: bool = Field(
        True,
        description="true（默认）表示校验通过后立即确认可下载；false 只建草稿，需再调 confirm",
    )


def create_app(
    takedown_store: TakedownStore,
    manager: recovery.RecoveryManager,
    batch_store: batches.BatchStore,
) -> FastAPI:
    app = FastAPI(
        title="artifact-registry",
        version="1.0.0",
        description="冷备恢复 + 紧急下架的制品仓（下架记录独立持久化）",
    )

    def require_supply_ready() -> None:
        """供包前置检查：下架库读不到就暂停供包（503）。"""
        try:
            takedown_store.check_readable()
        except TakedownUnavailable as exc:
            raise HTTPException(status_code=503, detail=f"supply paused: {exc}")

    def registry_conn():
        try:
            db = registry_db_of(recovery.current_release_dir())
            return connect(db)
        except (sqlite3.Error, RuntimeError) as exc:
            raise HTTPException(status_code=503, detail=f"registry unavailable: {exc}")

    def takedown_snapshot() -> set[str]:
        """读当前下架集合；读不到抛 TakedownUnavailable（接口层转 503）。"""
        return takedown_store.active_digests()

    def batch_meta_payload(meta: dict) -> dict:
        return {
            "batch_id": meta["batch_id"],
            "state": meta["state"],
            "created_at": meta.get("created_at"),
            "closed_at": meta.get("closed_at"),
            "release": meta.get("release"),
            "item_count": len(meta.get("items", [])),
            "total_bytes": sum(i.get("size") or 0 for i in meta.get("items", [])),
            "items": [
                {"name": i["name"], "tag": i["tag"], "sha256": i["sha256"],
                 "size": i.get("size")}
                for i in meta.get("items", [])
            ],
        }

    # ---------- 取包批次 ----------
    #
    # 建批时锁定的现库版本 = 请求开始那一刻解析出的 release 目录。
    # 索引查询与文件读取全部针对这同一个目录，绝不跨版本混取。
    # 批次确认后文件被复制到 batches/<id>/，与现库切换/退役/重启解耦。

    @app.post("/v1/batches", status_code=201)
    def create_batch(body: CreateBatchRequest):
        try:
            takedown_store.check_readable()
        except TakedownUnavailable as exc:
            raise HTTPException(status_code=503, detail=f"supply paused: {exc}")
        try:
            release_dir = recovery.current_release_dir()
        except RuntimeError as exc:
            raise HTTPException(status_code=503, detail=f"registry unavailable: {exc}")
        release_name = release_dir.name
        try:
            meta = batch_store.create(
                [i.model_dump() for i in body.items],
                release_dir,
                release_name,
                takedown_snapshot,
                confirm=body.confirm,
            )
        except BatchError as exc:
            raise HTTPException(status_code=400, detail=str(exc))
        except BatchProblems as exc:
            raise HTTPException(
                status_code=409,
                detail=exc.as_dict(),
            )
        except TakedownUnavailable as exc:
            raise HTTPException(status_code=503, detail=f"supply paused: {exc}")
        except (sqlite3.Error, OSError, RuntimeError) as exc:
            raise HTTPException(status_code=503, detail=f"registry unavailable: {exc}")
        return batch_meta_payload(meta)

    @app.post("/v1/batches/{batch_id}/confirm")
    def confirm_batch(batch_id: str):
        try:
            takedown_store.check_readable()
            meta = batch_store.verify(batch_id, takedown_snapshot)
        except BatchNotFound as exc:
            raise HTTPException(status_code=404, detail=str(exc))
        except BatchClosed:
            raise HTTPException(status_code=409, detail="batch is closed")
        except BatchProblems as exc:
            raise HTTPException(
                status_code=409,
                detail=exc.as_dict(),
            )
        except TakedownUnavailable as exc:
            raise HTTPException(status_code=503, detail=f"supply paused: {exc}")
        return batch_meta_payload(meta)

    @app.get("/v1/batches")
    def list_batches():
        entries = batch_store.list_batches()
        return {"count": len(entries), "batches": entries}

    @app.get("/v1/batches/{batch_id}")
    def get_batch(batch_id: str):
        try:
            meta = batch_store.get(batch_id)
        except BatchNotFound as exc:
            raise HTTPException(status_code=404, detail=str(exc))
        return batch_meta_payload(meta)

    @app.get("/v1/batches/{batch_id}/blobs/{sha256}",
             dependencies=[Depends(require_supply_ready)])
    def download_batch_blob(batch_id: str, sha256: str):
        if not is_digest(sha256):
            raise HTTPException(status_code=400, detail="invalid sha256")
        try:
            found = batch_store.locate_blob(
                batch_id, sha256, takedown_store.is_taken_down
            )
        except ValueError as exc:
            raise HTTPException(status_code=400, detail=str(exc))
        except BatchNotFound as exc:
            raise HTTPException(status_code=404, detail=str(exc))
        except BatchClosed:
            raise HTTPException(status_code=409, detail="batch is closed")
        except TakedownUnavailable as exc:
            # 前置检查之后下架库恰好读不到：同样停供
            raise HTTPException(status_code=503, detail=f"supply paused: {exc}")
        data = found["data"]
        return Response(
            content=data,
            media_type="application/octet-stream",
            headers={
                "Content-Length": str(len(data)),
                "X-Artifact-Name": found["name"],
                "X-Artifact-Tag": found["tag"],
                "X-Batch-Id": batch_id,
            },
        )

    @app.delete("/v1/batches/{batch_id}")
    def close_batch(batch_id: str):
        try:
            meta = batch_store.close(batch_id)
        except BatchNotFound as exc:
            raise HTTPException(status_code=404, detail=str(exc))
        except BatchClosed:
            raise HTTPException(status_code=409, detail="batch is closed")
        except OSError as exc:
            raise HTTPException(status_code=500, detail=f"close failed: {exc}")
        return batch_meta_payload(meta)

    # ---------- 健康与状态 ----------
    @app.get("/health")
    def health():
        td_ok = True
        try:
            takedown_store.check_readable()
        except TakedownUnavailable:
            td_ok = False
        state = recovery.get_state()
        return {
            "status": "ok" if td_ok else "paused",
            "takedown_db_readable": td_ok,
            "recovery": state,
        }

    # ---------- 供包：索引 / 列表 / 下载 ----------

    @app.get("/v1/artifacts", dependencies=[Depends(require_supply_ready)])
    def list_artifacts(name: str | None = None):
        try:
            blocked = takedown_store.active_digests()
        except TakedownUnavailable as exc:
            raise HTTPException(status_code=503, detail=f"supply paused: {exc}")
        conn = registry_conn()
        try:
            if name is not None:
                rows = conn.execute(
                    "SELECT name, tag, sha256, size, created_at FROM artifacts"
                    " WHERE name=? ORDER BY tag",
                    (name,),
                ).fetchall()
            else:
                rows = conn.execute(
                    "SELECT name, tag, sha256, size, created_at FROM artifacts"
                    " ORDER BY name, tag"
                ).fetchall()
        finally:
            conn.close()
        items = [dict(r) for r in rows if r["sha256"] not in blocked]
        return {"count": len(items), "artifacts": items}

    @app.get("/v1/artifacts/{name}/tags/{tag}",
             dependencies=[Depends(require_supply_ready)])
    def get_index_entry(name: str, tag: str):
        conn = registry_conn()
        try:
            row = conn.execute(
                "SELECT name, tag, sha256, size, created_at FROM artifacts"
                " WHERE name=? AND tag=?",
                (name, tag),
            ).fetchone()
        finally:
            conn.close()
        # 已下架与“不存在”对外表现一致：索引里找不到
        if row is None or takedown_store.is_taken_down(row["sha256"]):
            raise HTTPException(status_code=404, detail="artifact not found")
        return dict(row)

    @app.get("/v1/blobs/{sha256}", dependencies=[Depends(require_supply_ready)])
    def download_blob(sha256: str):
        if not is_digest(sha256):
            raise HTTPException(status_code=400, detail="invalid sha256")
        if takedown_store.is_taken_down(sha256):
            # 已下架的包不能重新被拉取，与不存在同样表现为 404
            raise HTTPException(status_code=404, detail="artifact not found")
        conn = registry_conn()
        try:
            row = conn.execute(
                "SELECT name, tag, size FROM artifacts WHERE sha256=?", (sha256,)
            ).fetchone()
        finally:
            conn.close()
        if row is None:
            raise HTTPException(status_code=404, detail="artifact not found")
        path = blob_path(recovery.current_release_dir(), sha256)
        if not path.is_file():
            raise HTTPException(status_code=404, detail="blob missing on disk")
        data = path.read_bytes()
        if sha256_bytes(data) != sha256:
            raise HTTPException(status_code=500, detail="blob corrupted")
        return Response(
            content=data,
            media_type="application/octet-stream",
            headers={
                "Content-Length": str(len(data)),
                "X-Artifact-Name": row["name"],
                "X-Artifact-Tag": row["tag"],
            },
        )

    # ---------- 上传（演示/测试用） ----------

    @app.post("/v1/artifacts", dependencies=[Depends(require_supply_ready)])
    async def upload_artifact(
        request: Request,
        x_artifact_name: str = Header(..., alias="X-Artifact-Name"),
        x_artifact_tag: str = Header(..., alias="X-Artifact-Tag"),
    ):
        data = await request.body()
        digest = sha256_bytes(data)
        release_dir = recovery.current_release_dir()
        conn = registry_conn()
        try:
            existing = conn.execute(
                "SELECT name, tag, sha256 FROM artifacts WHERE sha256=?", (digest,)
            ).fetchone()
            if existing is not None:
                raise HTTPException(
                    status_code=409,
                    detail={
                        "message": "artifact already exists",
                        "artifact": dict(existing),
                    },
                )
            write_blob(release_dir, digest, data)
            conn.execute(
                "INSERT INTO artifacts(name, tag, sha256, size) VALUES(?,?,?,?)",
                (x_artifact_name, x_artifact_tag, digest, len(data)),
            )
            conn.commit()
        finally:
            conn.close()
        return Response(
            status_code=201,
            media_type="application/json",
            content=(
                '{"name":"%s","tag":"%s","sha256":"%s","size":%d}'
                % (x_artifact_name, x_artifact_tag, digest, len(data))
            ),
        )

    # ---------- 下架管理 ----------

    @app.post("/admin/takedowns")
    def create_takedown(body: TakedownRequest):
        try:
            assert_digest(body.sha256)
            record = takedown_store.add(body.sha256, body.reason)
        except ValueError as exc:
            raise HTTPException(status_code=400, detail=str(exc))
        except TakedownUnavailable as exc:
            raise HTTPException(status_code=503, detail=f"supply paused: {exc}")
        return record

    @app.get("/admin/takedowns")
    def list_takedowns():
        try:
            records = takedown_store.list_all()
        except TakedownUnavailable as exc:
            raise HTTPException(status_code=503, detail=f"supply paused: {exc}")
        return {"count": len(records), "takedowns": records}

    # ---------- 恢复管理 ----------

    @app.get("/admin/recovery")
    def recovery_status():
        return recovery.get_state()

    @app.get("/admin/recovery/events")
    def recovery_events():
        return {"events": recovery.list_events()}

    @app.get("/admin/snapshots")
    def snapshots():
        return {"snapshots": recovery.list_snapshots()}

    @app.post("/admin/recovery/prepare")
    def prepare_recovery(body: PrepareRequest):
        try:
            return manager.prepare(body.snapshot)
        except recovery.SnapshotError as exc:
            # 坏快照：现库不变，返回 400
            raise HTTPException(status_code=400, detail=f"bad snapshot: {exc}")
        except recovery.RecoveryConflict as exc:
            raise HTTPException(status_code=409, detail=str(exc))

    @app.post("/admin/recovery/commit")
    def commit_recovery():
        try:
            return manager.commit(takedown_store.check_readable)
        except recovery.SnapshotError as exc:
            raise HTTPException(status_code=400, detail=f"bad snapshot: {exc}")
        except recovery.RecoveryConflict as exc:
            raise HTTPException(status_code=409, detail=str(exc))
        except TakedownUnavailable as exc:
            # 下架记录读不到：拒绝切换，暂停供包
            raise HTTPException(status_code=503, detail=f"supply paused: {exc}")

    @app.post("/admin/recovery/abort")
    def abort_recovery():
        try:
            return manager.abort()
        except recovery.RecoveryConflict as exc:
            raise HTTPException(status_code=409, detail=str(exc))

    return app
