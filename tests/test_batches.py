"""取包批次：整批同库核对、缺件/摘要不符/下架拒绝、取包范围约束、
换库/退役/重启后续取、关批释放文件。"""

import os
import shutil

from app.storage import sha256_bytes

ALPHA_10 = b"libalpha-1.0 payload\n"
ALPHA_11 = b"libalpha-1.1 payload\n"
BETA_20 = b"libbeta-2.0 payload\n"
GAMMA_09 = b"libgamma-0.9 cold-backup payload\n"


def _d(payload: bytes) -> str:
    return sha256_bytes(payload)


def _item(name: str, tag: str, payload: bytes) -> dict:
    return {"name": name, "tag": tag, "sha256": _d(payload)}


def _create_batch(c, items: list[dict], confirm: bool = True):
    return c.post("/v1/batches", json={"items": items, "confirm": confirm})


def _batch_dir(ctx, batch_id: str):
    return ctx["config"].BATCHES_DIR / batch_id


# ---------- 建批 / 确认 / 取包 ----------

def test_batch_create_then_download(ctx):
    c = ctx["client"]
    items = [_item("libalpha", "1.0", ALPHA_10), _item("libbeta", "2.0", BETA_20)]
    r = _create_batch(c, items)
    assert r.status_code == 201
    body = r.json()
    assert body["state"] == "open"
    assert body["item_count"] == 2
    batch_id = body["batch_id"]

    for it in items:
        rr = c.get(f"/v1/batches/{batch_id}/blobs/{it['sha256']}")
        assert rr.status_code == 200
        assert rr.headers["X-Batch-Id"] == batch_id
    assert c.get(f"/v1/batches/{batch_id}/blobs/{_d(ALPHA_10)}").content == ALPHA_10

    # 只能取该批清单内的包
    assert c.get(f"/v1/batches/{batch_id}/blobs/{_d(ALPHA_11)}").status_code == 404
    # 未知批次
    assert c.get(
        f"/v1/batches/00000000-0000-0000-0000-000000000000/blobs/{_d(ALPHA_10)}"
    ).status_code == 404
    assert c.get(f"/v1/batches/not-a-uuid/blobs/{_d(ALPHA_10)}").status_code == 404


def test_batch_requires_confirm_when_requested(ctx):
    c = ctx["client"]
    r = _create_batch(c, [_item("libalpha", "1.0", ALPHA_10)], confirm=False)
    assert r.status_code == 201
    body = r.json()
    assert body["state"] == "pending"
    batch_id = body["batch_id"]
    # 未确认不可下载
    assert c.get(f"/v1/batches/{batch_id}/blobs/{_d(ALPHA_10)}").status_code == 409
    assert c.post(f"/v1/batches/{batch_id}/confirm").status_code == 200
    assert c.get(f"/v1/batches/{batch_id}/blobs/{_d(ALPHA_10)}").status_code == 200


# ---------- 整批拒绝 ----------

def test_missing_item_rejects_whole_batch(ctx):
    c = ctx["client"]
    items = [_item("libalpha", "1.0", ALPHA_10), _item("libalpha", "9.9", b"nope\n")]
    r = _create_batch(c, items)
    assert r.status_code == 409
    problems = r.json()["detail"]["problems"]
    assert any(p["index"] == 1 and "missing" in p["reason"] for p in problems)
    # 整批未创建：没有可用批次
    assert c.get("/v1/batches").json()["count"] == 0


def test_missing_blob_file_rejects_whole_batch(ctx):
    c = ctx["client"]
    # 索引里有、磁盘上缺文件
    release_dir = ctx["config"].CURRENT_LINK.resolve()
    (release_dir / "blobs" / _d(ALPHA_10)).unlink()
    r = _create_batch(
        c, [_item("libbeta", "2.0", BETA_20), _item("libalpha", "1.0", ALPHA_10)]
    )
    assert r.status_code == 409
    problems = r.json()["detail"]["problems"]
    assert any(p["index"] == 1 and "blob file not found" in p["reason"]
               for p in problems)
    assert c.get("/v1/batches").json()["count"] == 0


def test_digest_mismatch_rejects_whole_batch(ctx):
    c = ctx["client"]
    wrong = {"name": "libalpha", "tag": "1.0", "sha256": _d(b"something else\n")}
    items = [_item("libbeta", "2.0", BETA_20), wrong]
    r = _create_batch(c, items)
    assert r.status_code == 409
    problems = r.json()["detail"]["problems"]
    assert any(p["index"] == 1 and "digest mismatch" in p["reason"] for p in problems)
    assert c.get("/v1/batches").json()["count"] == 0


def test_file_content_mismatch_rejects_whole_batch(ctx):
    c = ctx["client"]
    # 篡改现库磁盘文件：索引仍自称 alpha 的摘要，但文件内容不符
    release_dir = ctx["config"].CURRENT_LINK.resolve()
    (release_dir / "blobs" / _d(ALPHA_10)).write_bytes(ALPHA_10 + b"TAMPERED")
    items = [_item("libbeta", "2.0", BETA_20), _item("libalpha", "1.0", ALPHA_10)]
    r = _create_batch(c, items)
    assert r.status_code == 409
    problems = r.json()["detail"]["problems"]
    assert any(p["index"] == 1 and "file content" in p["reason"] for p in problems)
    assert c.get("/v1/batches").json()["count"] == 0


def test_takendown_item_rejects_whole_batch(ctx):
    c = ctx["client"]
    c.post("/admin/takedowns", json={"sha256": _d(ALPHA_10)})
    items = [_item("libbeta", "2.0", BETA_20), _item("libalpha", "1.0", ALPHA_10)]
    r = _create_batch(c, items)
    assert r.status_code == 409
    problems = r.json()["detail"]["problems"]
    assert any(p["index"] == 1 and "taken down" in p["reason"] for p in problems)
    assert c.get("/v1/batches").json()["count"] == 0


def test_invalid_batch_requests(ctx):
    c = ctx["client"]
    assert _create_batch(c, []).status_code == 400
    assert _create_batch(
        c, [{"name": "x", "tag": "1", "sha256": "xyz"}]
    ).status_code == 400
    assert _create_batch(
        c,
        [_item("libalpha", "1.0", ALPHA_10), _item("libalpha", "1.0", ALPHA_10)],
    ).status_code == 400


# ---------- 换库 / 退役 / 重启 ----------

def test_batch_survives_release_switch_and_retirement(ctx):
    """建批 -> 换库 -> 移走旧 release -> 取包仍可用（同批文件自包含）。"""
    c = ctx["client"]
    batch_id = _create_batch(c, [_item("libalpha", "1.0", ALPHA_10)]).json()["batch_id"]
    old_release = ctx["config"].CURRENT_LINK.resolve()

    # 换库：恢复快照，commit 后 current 指向新 release
    assert c.post(
        "/admin/recovery/prepare", json={"snapshot": "snap-2026-11-good"}
    ).status_code == 200
    assert c.post("/admin/recovery/commit").status_code == 200
    new_release = ctx["config"].CURRENT_LINK.resolve()
    assert new_release != old_release

    # 退役旧目录：物理移走
    shutil.rmtree(old_release)
    assert not old_release.exists()

    # 批次取包仍可用
    r = c.get(f"/v1/batches/{batch_id}/blobs/{_d(ALPHA_10)}")
    assert r.status_code == 200
    assert r.content == ALPHA_10


def test_batch_survives_service_restart(ctx):
    """重启（重新加载模块与 app）后，未关闭批次仍可取包。"""
    import importlib

    from fastapi.testclient import TestClient

    c = ctx["client"]
    batch_id = _create_batch(c, [_item("libalpha", "1.0", ALPHA_10)]).json()["batch_id"]
    created = c.get(f"/v1/batches/{batch_id}").json()
    assert created["state"] == "open"

    # 模拟进程重启：重新导入模块并重建 app，共享同一数据目录
    import app.batches as batches_mod
    import app.bootstrap as bootstrap_mod
    import app.config as config_mod
    import app.main as main_mod
    import app.recovery as recovery_mod
    import app.takedowns as takedowns_mod

    for mod in (config_mod, takedowns_mod, batches_mod, recovery_mod,
                bootstrap_mod, main_mod):
        importlib.reload(mod)
    bootstrap_mod.bootstrap()
    store = takedowns_mod.TakedownStore(config_mod.TAKEDOWN_DB)
    batch_store = batches_mod.BatchStore(config_mod.BATCHES_DIR)
    manager = recovery_mod.RecoveryManager()
    app2 = main_mod.create_app(store, manager, batch_store)
    with TestClient(app2) as c2:
        r = c2.get(f"/v1/batches/{batch_id}/blobs/{_d(ALPHA_10)}")
        assert r.status_code == 200
        assert r.content == ALPHA_10
        assert c2.get(f"/v1/batches/{batch_id}").json()["state"] == "open"


# ---------- 每次取包都挡下架 ----------

def test_download_blocked_by_later_takedown(ctx):
    c = ctx["client"]
    batch_id = _create_batch(
        c, [_item("libalpha", "1.0", ALPHA_10), _item("libbeta", "2.0", BETA_20)]
    ).json()["batch_id"]
    # 建批后下架：该批内该摘要不再可取
    c.post("/admin/takedowns", json={"sha256": _d(ALPHA_10)})
    assert c.get(f"/v1/batches/{batch_id}/blobs/{_d(ALPHA_10)}").status_code == 404
    # 同批其他未下架包仍可取
    assert c.get(f"/v1/batches/{batch_id}/blobs/{_d(BETA_20)}").status_code == 200


def test_download_blocked_when_takedown_db_missing(ctx):
    c = ctx["client"]
    batch_id = _create_batch(c, [_item("libalpha", "1.0", ALPHA_10)]).json()["batch_id"]
    db = ctx["config"].TAKEDOWN_DB
    gone = db.with_name(db.name + ".gone")
    db.rename(gone)
    try:
        # 下架库读不到：批次取包一律 503（停供）
        assert c.get(f"/v1/batches/{batch_id}/blobs/{_d(ALPHA_10)}").status_code == 503
        # 也不能建批
        assert _create_batch(c, [_item("libbeta", "2.0", BETA_20)]).status_code == 503
    finally:
        gone.rename(db)
    assert c.get(f"/v1/batches/{batch_id}/blobs/{_d(ALPHA_10)}").status_code == 200


# ---------- 关批 ----------

def test_close_batch_releases_files_and_rejects_downloads(ctx):
    c = ctx["client"]
    b1 = _create_batch(c, [_item("libalpha", "1.0", ALPHA_10)]).json()["batch_id"]
    b2 = _create_batch(c, [_item("libbeta", "2.0", BETA_20)]).json()["batch_id"]

    r = c.delete(f"/v1/batches/{b1}")
    assert r.status_code == 200
    assert r.json()["state"] == "closed"
    # 下载不再受理
    assert c.get(f"/v1/batches/{b1}/blobs/{_d(ALPHA_10)}").status_code == 409
    # 保留文件已释放
    assert not (_batch_dir(ctx, b1) / "blobs").exists()
    # 其他批次不受影响
    assert c.get(f"/v1/batches/{b2}/blobs/{_d(BETA_20)}").status_code == 200
    # 关闭幂等
    assert c.delete(f"/v1/batches/{b1}").status_code == 200
    # 未知批次 -> 404
    assert c.delete(
        "/v1/batches/00000000-0000-0000-0000-000000000000").status_code == 404


# ---------- 同一现库版本 ----------

def test_batch_uses_single_immutable_release(ctx):
    """建批后换库，批次元数据仍记录建批时版本；不跨版本混取。"""
    c = ctx["client"]
    r = _create_batch(c, [_item("libalpha", "1.0", ALPHA_10)])
    assert r.status_code == 201
    batch = r.json()
    assert batch["release"] == ctx["config"].CURRENT_LINK.resolve().name
    # 快照独有的 libgamma 不在建批时的现库内 -> 不能混入
    bad = _create_batch(c, [_item("libgamma", "0.9", GAMMA_09)])
    assert bad.status_code == 409
    assert "missing" in bad.json()["detail"]["problems"][0]["reason"]


# ---------- 保留文件被破坏：fail-closed ----------

def test_corrupted_retained_blob_is_refused(ctx):
    c = ctx["client"]
    batch_id = _create_batch(c, [_item("libalpha", "1.0", ALPHA_10)]).json()["batch_id"]
    blob = _batch_dir(ctx, batch_id) / "blobs" / _d(ALPHA_10)
    original = blob.read_bytes()
    blob.write_bytes(original + b"TAMPERED")
    assert c.get(f"/v1/batches/{batch_id}/blobs/{_d(ALPHA_10)}").status_code == 404
    blob.write_bytes(original)
    assert c.get(f"/v1/batches/{batch_id}/blobs/{_d(ALPHA_10)}").status_code == 200


def test_closed_batch_stays_closed_after_restart(ctx):
    import importlib

    from fastapi.testclient import TestClient

    c = ctx["client"]
    batch_id = _create_batch(c, [_item("libalpha", "1.0", ALPHA_10)]).json()["batch_id"]
    assert c.delete(f"/v1/batches/{batch_id}").status_code == 200

    import app.batches as batches_mod
    import app.bootstrap as bootstrap_mod
    import app.config as config_mod
    import app.main as main_mod
    import app.recovery as recovery_mod
    import app.takedowns as takedowns_mod

    for mod in (config_mod, takedowns_mod, batches_mod, recovery_mod,
                bootstrap_mod, main_mod):
        importlib.reload(mod)
    bootstrap_mod.bootstrap()
    batch_store = batches_mod.BatchStore(config_mod.BATCHES_DIR)
    app2 = main_mod.create_app(
        takedowns_mod.TakedownStore(config_mod.TAKEDOWN_DB),
        recovery_mod.RecoveryManager(),
        batch_store,
    )
    with TestClient(app2) as c2:
        assert c2.get(f"/v1/batches/{batch_id}").json()["state"] == "closed"
        assert c2.get(
            f"/v1/batches/{batch_id}/blobs/{_d(ALPHA_10)}").status_code == 409
        # 已关闭批次的保留文件不会被 recover 复活
        assert not (_batch_dir(ctx, batch_id) / "blobs").exists()
