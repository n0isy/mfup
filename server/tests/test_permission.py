import asyncio
import errno

import pytest
from fastapi.testclient import TestClient
from mfup_core import Engine
from mfup_fastapi import create_app
from support import call, send, ticket


def make_app(base, files, quota, **options):
    return create_app(
        base,
        lambda r: {},
        sweep_interval_ms=0,
        on_error=lambda e: None,
        max_meta_bytes=65536,
        files=files,
        connect=quota.connect,
        **options,
    )


@pytest.fixture
def app(tmp_path, files, quota):
    return make_app(tmp_path, files, quota)


def seed(base):
    target = base / "published/test"
    target.mkdir(parents=True)
    for name in ["a", "later"]:
        (target / name).write_bytes(b"old")


@pytest.mark.parametrize("phase", ["during", "after"])
def test_one_approval_covers_whole_session(client, tmp_path, phase):
    seed(tmp_path)
    t = ticket(client, targetDir="test")
    assert send(client, t, [("a", b"new")], "first").status_code == 200
    state = call(client, t).json()
    assert state["overwriteRequired"] and len(state["asks"]) == 1
    if phase == "during":
        assert call(client, t, "/properties", dict(overwrite=True)).status_code == 200
    assert (tmp_path / "published/test/a").read_bytes() == b"old"
    assert send(client, t, [("later", b"new"), ("unique", b"new")], "next").status_code == 200
    assert call(client, t, "/commit", dict(files=3, dirs=0, bytes=9)).status_code == 200
    if phase == "after":
        assert call(client, t, "/publish", {}).json()["error"] == "answers_required"
        assert call(client, t, "/properties", dict(overwrite=True)).status_code == 200
    assert call(client, t).json()["asks"] == []
    assert call(client, t, "/properties", dict(overwrite=True)).status_code == 200
    assert call(client, t, "/properties", dict(overwrite=False)).status_code == 409
    assert call(client, t, "/resume", {}).json()["overwrite"] is True
    assert call(client, t, "/publish", {}).status_code == 200
    assert (tmp_path / "published/test/later").read_bytes() == b"new"


@pytest.mark.parametrize("phase", ["during", "after"])
def test_cancel_preserves_every_destination(client, app, tmp_path, phase):
    seed(tmp_path)
    t = ticket(client, targetDir="test")
    assert send(client, t, [("a", b"new"), ("unique", b"new")], "first").status_code == 200
    if phase == "after":
        assert call(client, t, "/commit", dict(files=2, dirs=0, bytes=6)).status_code == 200
    state = call(client, t, "/cancel", {}).json()
    assert state["state"] == "cancelled" and not state["overwriteRequired"] and not state["asks"]
    assert call(client, t, "/properties", dict(overwrite=True)).status_code == 409
    assert call(client, t, "/publish", {}).status_code == 409
    assert (tmp_path / "published/test/a").read_bytes() == b"old"
    assert not (tmp_path / "published/test/unique").exists()
    assert not app.state.mfup.engine.staging(t["id"]).exists()


def test_preapproval_and_late_cancel(client, tmp_path):
    seed(tmp_path)
    t = ticket(client, targetDir="test", overwrite=True)
    assert send(client, t, [("a", b"new")], "first").status_code == 200
    assert call(client, t).json()["asks"] == []
    call(client, t, "/commit", dict(files=1, dirs=0, bytes=3))
    assert call(client, t, "/publish", {}).status_code == 200
    assert call(client, t, "/cancel", {}).json()["state"] == "published"


def test_real_sqlite_allocation_failure(client, quota, tmp_path):
    quota.freeze()
    result = client.post("/mfup/sessions", json=dict(protocol="MFUP/3", meta="m" * 32768))
    assert result.status_code == 507, result.text
    assert result.json()["error"] == "storage_full"
    assert not list((tmp_path / "staging").iterdir())
    quota.release()
    assert ticket(client, targetDir="test")["id"]


def test_eio_is_not_reported_as_malformed_multipart(client, files):
    t = ticket(client, targetDir="test")
    files.create_error = OSError(errno.EIO, "test disk failure")
    try:
        result = send(client, t, [("a", b"abc")], "failed")
    finally:
        files.create_error = None
    assert result.status_code == 503, result.text
    assert result.json()["error"] == "storage_unavailable"
    assert call(client, t, "/batches/failed").status_code == 404
    assert call(client, t).json()["error"]["code"] == "storage_unavailable"
    t["epoch"] = call(client, t, "/resume", {}).json()["epoch"]
    assert send(client, t, [("a", b"abc")], "retry").status_code == 200


def test_approval_survives_restart(tmp_path):
    seed(tmp_path)
    with TestClient(create_app(tmp_path, lambda r: {})) as c:
        t = ticket(c, targetDir="test")
        send(c, t, [("a", b"new")], "first")
        assert call(c, t, "/properties", dict(overwrite=True)).status_code == 200
    with TestClient(create_app(tmp_path, lambda r: {})) as c:
        t["epoch"] = call(c, t, "/resume", {}).json()["epoch"]
        assert send(c, t, [("later", b"new")], "next").status_code == 200
        assert call(c, t).json()["asks"] == []
        call(c, t, "/commit", dict(files=2, dirs=0, bytes=6))
        assert call(c, t, "/publish", {}).status_code == 200


@pytest.mark.asyncio
async def test_cancel_during_committed_processing_cannot_publish_later(tmp_path):
    entered, release = asyncio.Event(), asyncio.Event()

    async def hook(event):
        entered.set()
        await release.wait()
        return True

    e = Engine(tmp_path, lambda r: {}, on_committed=hook, on_error=lambda e: None)
    try:
        t = await e.create(dict(protocol="MFUP/3"), {})
        commit = asyncio.create_task(e.commit(t["id"], dict(files=0, dirs=0, bytes=0)))
        await entered.wait()
        assert (await e.cancel(t["id"]))["state"] == "cancelled"
        release.set()
        await commit
        assert e.snapshot(t["id"])["state"] == "cancelled"
    finally:
        release.set()
        await e.close()


def test_recover_real_sqlite_full_after_file_moves(client, quota, tmp_path):
    t = ticket(client, targetDir="test", overwrite=True)
    files = [(f"f{i}-" + ("x" * 180), b"v") for i in range(80)]
    assert send(client, t, files, "data").status_code == 200
    assert call(client, t, "/commit", dict(files=80, dirs=0, bytes=80)).status_code == 200
    quota.connection.executescript(
        "CREATE TABLE allocation_probe(value BLOB); CREATE TRIGGER publication_allocation BEFORE UPDATE OF state ON sessions WHEN NEW.state='published' BEGIN INSERT INTO allocation_probe VALUES(zeroblob(1048576)); END;"
    )
    quota.freeze()
    failed = call(client, t, "/publish", {})
    assert failed.status_code == 507, failed.text
    assert failed.json()["error"] == "storage_full"
    assert (tmp_path / "published/test" / files[0][0]).read_bytes() == b"v"
    quota.release()
    assert call(client, t, "/resume", {}).json()["state"] == "publishing"
    assert len(call(client, t, "/publish", {}).json()["published"]) == 80
    assert call(client, t).json()["error"] is None


def test_missing_staged_file_does_not_publish_old_destination(client, app, tmp_path):
    seed(tmp_path)
    t = ticket(client, targetDir="test", overwrite=True)
    send(client, t, [("a", b"new")], "data")
    call(client, t, "/commit", dict(files=1, dirs=0, bytes=3))
    app.state.mfup.engine.payload(t["id"], "a").unlink()
    result = call(client, t, "/publish", {})
    assert result.status_code == 503
    assert result.json()["error"] == "storage_unavailable"
    assert call(client, t).json()["state"] == "committed"
    assert (tmp_path / "published/test/a").read_bytes() == b"old"


@pytest.mark.asyncio
async def test_cancel_with_active_range_drains_and_cleans(tmp_path):
    seed(tmp_path)
    e = Engine(tmp_path, lambda r: {})
    try:
        t = await e.create(dict(protocol="MFUP/3", targetDir="test"), {})
        batch = await e.begin(t["id"], 1, "active", lambda: e.end(batch))
        await e.prepare(batch, dict(files=[["a", 4096, 1, 0, 4096]], dirs=[]))
        assert e.snapshot(t["id"])["overwriteRequired"]
        results = await asyncio.gather(e.cancel(t["id"]), e.cancel(t["id"]))
        assert [r["state"] for r in results] == ["cancelled", "cancelled"]
        assert not e.staging(t["id"]).exists()
        assert (tmp_path / "published/test/a").read_bytes() == b"old"
    finally:
        await e.close()


def test_early_mapping_preserves_sqlite_full_on_rollback(tmp_path, files, quota):
    def mapping(r):
        return ("d" * 180) + "/" + ("e" * 180) + "/" + r["path"]

    app = make_app(tmp_path, files, quota, map_file=mapping)
    with TestClient(app) as client:
        engine = app.state.mfup.engine
        t = ticket(client, targetDir="test")
        names = [(f"f{i}", b"v") for i in range(80)]
        quota.freeze()
        failed = send(client, t, names, "data")
        assert failed.status_code == 507, failed.text
        assert engine.snapshot(t["id"])["files"] == 0
        quota.release()
        t["epoch"] = call(client, t, "/resume", {}).json()["epoch"]
        assert send(client, t, names, "data").status_code == 200
        assert call(client, t, "/commit", dict(files=80, dirs=0, bytes=80)).status_code == 200
        assert call(client, t, "/publish", {}).status_code == 200
