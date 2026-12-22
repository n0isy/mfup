import importlib.util
from pathlib import Path

from fastapi.testclient import TestClient
from support import call, create, upload

source = Path(__file__).resolve().parents[2] / "examples/multiuser-scopes/server/app.py"
spec = importlib.util.spec_from_file_location("scopes_example", source)
module = importlib.util.module_from_spec(spec)
spec.loader.exec_module(module)

API = "/api"


def open_scope(client, scope="workspace", target="ignored", meta=None):
    return create(
        client, API, targetDir=target, meta=dict(scope=scope) if meta is None else meta
    )


def upload_owned(client, ticket):
    result = upload(client, ticket, [("a.txt", b"owned")], prefix=API)
    assert result.status_code == 200, result.text


def test_example_identity_and_scope(tmp_path):
    app = module.create_example(tmp_path)
    with TestClient(app, base_url="https://testserver") as a:
        b = TestClient(app, base_url="https://testserver")
        uid_a, uid_b = (
            a.get("/api/whoami").json()["user_id"],
            b.get("/api/whoami").json()["user_id"],
        )
        assert uid_a != uid_b
        assert a.get("/api/whoami").json()["user_id"] == uid_a
        ticket = open_scope(a, target=uid_b + "/scratch").json()
        upload_owned(a, ticket)
        assert call(a, ticket, "/publish", {}, API).status_code == 200
        assert a.get("/api/files/workspace").json()["entries"] == [
            dict(name="a.txt", dir=False, size=5)
        ]
        assert a.get("/api/files/scratch").json()["entries"] == []
        assert b.get("/api/files/workspace").json()["entries"] == []
        assert b.get("/api/files/scratch").json()["entries"] == []
        assert (tmp_path / "published" / uid_a / "workspace/a.txt").read_bytes() == b"owned"
        assert b.get("/api/file/workspace?path=a.txt").status_code == 404


def test_example_requires_cookie_and_scope(tmp_path):
    with TestClient(module.create_example(tmp_path), base_url="https://testserver") as client:
        assert open_scope(client).status_code == 403
        assert client.get("/api/files/workspace").status_code == 403
        client.get("/api/whoami")
        for meta in ({}, {"scope": "unknown"}, {"scope": ["workspace"]}, []):
            assert open_scope(client, meta=meta).status_code == 403


def test_example_mapping_and_context_survive_restart(tmp_path):
    mapped = []

    def mapping(request):
        mapped.append(request)
        return "documents/" + request["path"]

    with TestClient(
        module.create_example(tmp_path, map_file=mapping), base_url="https://testserver"
    ) as client:
        uid = client.get("/api/whoami").json()["user_id"]
        ticket = open_scope(client, "uploads").json()
        upload_owned(client, ticket)
        assert len(mapped) == 1
        client.portal.call(client.app.state.mfup.engine.prepare_publish, ticket["id"])
        assert len(mapped) == 1
        assert mapped[0]["context"] == dict(uid=uid, scope="uploads")

    def no_mapping(request):
        raise AssertionError("Mapping must remain persisted")

    with TestClient(
        module.create_example(tmp_path, map_file=no_mapping), base_url="https://testserver"
    ) as resumed:
        assert call(resumed, ticket, "/resume", {}, API).status_code == 200
        assert call(resumed, ticket, "/publish", {}, API).status_code == 200
    assert (tmp_path / "published" / uid / "uploads/documents/a.txt").read_bytes() == b"owned"


def test_example_scope_root_uses_public_contract(tmp_path):
    root = tmp_path / "scope-storage"
    app = module.create_example(tmp_path, scope_roots=dict(uploads=str(root)))
    with TestClient(app, base_url="https://testserver") as c:
        uid = c.get("/api/whoami").json()["user_id"]
        t = open_scope(c, "uploads", target="other/scope").json()
        upload_owned(c, t)
        assert call(c, t, "/publish", {}, API).status_code == 200
        info = app.state.mfup.engine.get_session(t["id"])
        assert info["baseDir"] == str(root)
        assert info["targetDir"] == f"{uid}/uploads"
        assert c.get("/api/file/uploads?path=a.txt").content == b"owned"
        assert c.get("/api/files/workspace").json()["entries"] == []
