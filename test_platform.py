"""Pytest suite for the File Sharing PLATFORM (HTTP/Flask backend).

Exercises the REST contract in ``server_app.py`` via Flask's test client
(fast, no sockets) plus one true end-to-end test that drives a live
``werkzeug`` server on an ephemeral port through ``FileShareClient``.

Run with:
    python3 -m pytest test_platform.py -q

Every socket/server is bounded by a timeout and torn down in a fixture, so
the suite can never hang or leak a running server.
"""
from __future__ import annotations

import io
import threading

import pytest
from werkzeug.serving import make_server

from server_app import create_app
from fileshare_client import FileShareClient

ADMIN_KEY = "test-admin-key-123"
HELLO_BYTES = b"hello from the shared root\n"


# --------------------------------------------------------------------------
# Fixtures
# --------------------------------------------------------------------------
@pytest.fixture()
def seeded_root(tmp_path):
    """A shared root pre-populated with one directory and one file."""
    root = tmp_path / "shared_root"
    (root / "docs").mkdir(parents=True)
    (root / "hello.txt").write_bytes(HELLO_BYTES)
    return root


@pytest.fixture()
def app(seeded_root, tmp_path):
    spool = tmp_path / "spool"
    return create_app(root=str(seeded_root), admin_key=ADMIN_KEY, spool=str(spool))


@pytest.fixture()
def client(app):
    return app.test_client()


# --------------------------------------------------------------------------
# Helpers
# --------------------------------------------------------------------------
def register(client, name):
    """Register a client, returning (client_id, token)."""
    r = client.post("/api/register", json={"name": name})
    assert r.status_code == 200, r.data
    body = r.get_json()
    assert body["name"] == name
    return body["client_id"], body["token"]


def auth(token):
    return {"X-Client-Token": token}


def admin(key=ADMIN_KEY):
    return {"X-Admin-Key": key}


# --------------------------------------------------------------------------
# Health
# --------------------------------------------------------------------------
def test_health(client):
    r = client.get("/api/health")
    assert r.status_code == 200
    body = r.get_json()
    assert body["ok"] is True
    assert "server_time" in body
    assert body["clients"] == 0


# --------------------------------------------------------------------------
# Presence / peers
# --------------------------------------------------------------------------
def test_register_returns_credentials(client):
    r = client.post("/api/register", json={"name": "alice"})
    assert r.status_code == 200
    body = r.get_json()
    assert body["name"] == "alice"
    assert body["client_id"]
    assert body["token"]


def test_peers_requires_valid_token(client):
    r = client.get("/api/peers", headers=auth("bogus-token"))
    assert r.status_code == 401


def test_two_clients_see_each_other(client):
    alice_id, alice_tok = register(client, "alice")
    bob_id, bob_tok = register(client, "bob")

    r = client.get("/api/peers", headers=auth(alice_tok))
    assert r.status_code == 200
    body = r.get_json()
    assert body["self_id"] == alice_id

    peers = {p["id"]: p for p in body["peers"]}
    assert set(peers) == {alice_id, bob_id}
    assert peers[alice_id]["is_self"] is True
    assert peers[bob_id]["is_self"] is False
    assert peers[bob_id]["name"] == "bob"
    assert peers[alice_id]["online"] is True


# --------------------------------------------------------------------------
# Browsing the shared root
# --------------------------------------------------------------------------
def test_browse_seeded_root(client):
    _, tok = register(client, "alice")
    r = client.get("/api/files", headers=auth(tok))
    assert r.status_code == 200
    body = r.get_json()
    assert body["path"] == ""
    entries = {e["name"]: e for e in body["entries"]}
    assert entries["docs"]["is_dir"] is True
    assert entries["hello.txt"]["is_dir"] is False
    assert entries["hello.txt"]["size"] == len(HELLO_BYTES)


def test_path_traversal_rejected(client):
    _, tok = register(client, "alice")
    r = client.get("/api/files", query_string={"path": "../../etc"}, headers=auth(tok))
    assert r.status_code == 400
    assert "error" in r.get_json()


# --------------------------------------------------------------------------
# Upload / download
# --------------------------------------------------------------------------
def test_upload_then_browse_shows_it(client):
    _, tok = register(client, "alice")
    payload = b"uploaded-content-42"
    r = client.post(
        "/api/upload",
        data={"file": (io.BytesIO(payload), "note.txt"), "path": ""},
        content_type="multipart/form-data",
        headers=auth(tok),
    )
    assert r.status_code == 200
    body = r.get_json()
    assert body["ok"] is True
    assert body["name"] == "note.txt"
    assert body["size"] == len(payload)

    r = client.get("/api/files", headers=auth(tok))
    names = {e["name"] for e in r.get_json()["entries"]}
    assert "note.txt" in names


def test_download_returns_exact_bytes(client):
    _, tok = register(client, "alice")
    r = client.get("/api/download", query_string={"path": "hello.txt"}, headers=auth(tok))
    assert r.status_code == 200
    assert r.data == HELLO_BYTES


# --------------------------------------------------------------------------
# P2P transfer lifecycle
# --------------------------------------------------------------------------
def _offer(client, tok, target_id, filename, data):
    return client.post(
        "/api/transfer/offer",
        data={"file": (io.BytesIO(data), filename), "target_id": target_id},
        content_type="multipart/form-data",
        headers=auth(tok),
    )


def test_p2p_offer_approve_download_flow(client):
    alice_id, alice_tok = register(client, "alice")
    bob_id, bob_tok = register(client, "bob")
    payload = b"secret p2p payload"

    # alice offers a file to bob -> pending
    r = _offer(client, alice_tok, bob_id, "gift.bin", payload)
    assert r.status_code == 200
    offer = r.get_json()
    tid = offer["transfer_id"]
    assert offer["status"] == "pending"
    assert offer["size"] == len(payload)

    # bob's inbox has it
    r = client.get("/api/transfer/inbox", headers=auth(bob_tok))
    inbox = r.get_json()["offers"]
    assert len(inbox) == 1
    assert inbox[0]["id"] == tid
    assert inbox[0]["sender_name"] == "alice"
    assert inbox[0]["status"] == "pending"

    # download before approval is blocked
    r = client.get(f"/api/transfer/{tid}/download", headers=auth(bob_tok))
    assert r.status_code == 409

    # approve
    r = client.post(f"/api/transfer/{tid}/approve", headers=auth(bob_tok))
    assert r.status_code == 200
    assert r.get_json()["status"] == "approved"

    # download exact bytes
    r = client.get(f"/api/transfer/{tid}/download", headers=auth(bob_tok))
    assert r.status_code == 200
    assert r.data == payload

    # alice's outbox now shows it delivered
    r = client.get("/api/transfer/outbox", headers=auth(alice_tok))
    out = {o["id"]: o for o in r.get_json()["offers"]}
    assert out[tid]["status"] == "delivered"


def test_p2p_only_recipient_can_approve(client):
    alice_id, alice_tok = register(client, "alice")
    bob_id, bob_tok = register(client, "bob")
    r = _offer(client, alice_tok, bob_id, "gift.bin", b"data")
    tid = r.get_json()["transfer_id"]
    # sender (alice) is not the recipient -> forbidden
    r = client.post(f"/api/transfer/{tid}/approve", headers=auth(alice_tok))
    assert r.status_code == 403


def test_p2p_reject_removes_from_inbox(client):
    alice_id, alice_tok = register(client, "alice")
    bob_id, bob_tok = register(client, "bob")
    r = _offer(client, alice_tok, bob_id, "junk.bin", b"nope")
    tid = r.get_json()["transfer_id"]

    r = client.post(f"/api/transfer/{tid}/reject", headers=auth(bob_tok))
    assert r.status_code == 200
    assert r.get_json()["status"] == "rejected"

    # no longer pending -> gone from inbox
    r = client.get("/api/transfer/inbox", headers=auth(bob_tok))
    assert r.get_json()["offers"] == []

    # and download is refused (spool discarded)
    r = client.get(f"/api/transfer/{tid}/download", headers=auth(bob_tok))
    assert r.status_code in (409, 410)


# --------------------------------------------------------------------------
# Admin: push
# --------------------------------------------------------------------------
def test_admin_push_then_recipient_approves_exact_bytes(client):
    bob_id, bob_tok = register(client, "bob")
    payload = b"pushed by the server admin"

    r = client.post(
        "/api/admin/push",
        data={"file": (io.BytesIO(payload), "policy.pdf"), "target_id": bob_id},
        content_type="multipart/form-data",
        headers=admin(),
    )
    assert r.status_code == 200
    tid = r.get_json()["transfer_id"]

    r = client.get("/api/transfer/inbox", headers=auth(bob_tok))
    inbox = r.get_json()["offers"]
    assert len(inbox) == 1
    assert inbox[0]["kind"] == "server_push"
    assert inbox[0]["sender_name"] == "SERVER"

    client.post(f"/api/transfer/{tid}/approve", headers=auth(bob_tok))
    r = client.get(f"/api/transfer/{tid}/download", headers=auth(bob_tok))
    assert r.status_code == 200
    assert r.data == payload


# --------------------------------------------------------------------------
# Admin: auth / storage / permissions / kick
# --------------------------------------------------------------------------
def test_admin_wrong_key_forbidden(client):
    r = client.get("/api/admin/clients", headers=admin("wrong-key"))
    assert r.status_code == 403


def test_admin_storage_has_disk_and_shared_keys(client):
    r = client.get("/api/admin/storage", headers=admin())
    assert r.status_code == 200
    body = r.get_json()
    for key in ("disk_total", "disk_used", "disk_free", "disk_percent",
                "shared_files", "shared_bytes"):
        assert key in body, key
    # the seeded root already holds one file
    assert body["shared_files"] >= 1
    assert body["shared_bytes"] >= len(HELLO_BYTES)


def test_permissions_toggle_disables_and_reenables_upload(client):
    _, tok = register(client, "alice")

    # disable upload
    r = client.post("/api/admin/permissions", json={"allow_upload": False}, headers=admin())
    assert r.status_code == 200
    assert r.get_json()["permissions"]["allow_upload"] is False

    r = client.post(
        "/api/upload",
        data={"file": (io.BytesIO(b"x"), "blocked.txt"), "path": ""},
        content_type="multipart/form-data",
        headers=auth(tok),
    )
    assert r.status_code == 403

    # re-enable upload
    r = client.post("/api/admin/permissions", json={"allow_upload": True}, headers=admin())
    assert r.get_json()["permissions"]["allow_upload"] is True

    r = client.post(
        "/api/upload",
        data={"file": (io.BytesIO(b"x"), "allowed.txt"), "path": ""},
        content_type="multipart/form-data",
        headers=auth(tok),
    )
    assert r.status_code == 200


def test_admin_kick_invalidates_token(client):
    cid, tok = register(client, "alice")
    # token works before the kick
    assert client.get("/api/peers", headers=auth(tok)).status_code == 200

    r = client.post("/api/admin/kick", data={"client_id": cid}, headers=admin())
    assert r.status_code == 200

    # token is now dead
    assert client.get("/api/peers", headers=auth(tok)).status_code == 401


# --------------------------------------------------------------------------
# True end-to-end: live server + FileShareClient over real sockets
# --------------------------------------------------------------------------
@pytest.fixture()
def live_server(app):
    srv = make_server("127.0.0.1", 0, app, threaded=True)
    port = srv.server_port
    thread = threading.Thread(target=srv.serve_forever, daemon=True)
    thread.start()
    try:
        yield f"http://127.0.0.1:{port}"
    finally:
        srv.shutdown()
        thread.join(timeout=5)


def test_end_to_end_p2p_via_client_library(live_server, tmp_path):
    payload = b"real socket end-to-end payload\x00\x01\x02"
    src = tmp_path / "src.bin"
    src.write_bytes(payload)
    dst = tmp_path / "dst.bin"

    alice = FileShareClient(live_server, name="alice", timeout=5.0)
    bob = FileShareClient(live_server, name="bob", timeout=5.0)
    alice.register()
    bob.register()

    # alice sees bob as a peer
    peer_ids = {p["id"] for p in alice.peers()}
    assert bob.client_id in peer_ids

    offer = alice.send_to_peer(bob.client_id, str(src))
    tid = offer["transfer_id"]
    assert offer["status"] == "pending"

    # bob's inbox reflects the offer
    inbox = bob.inbox()
    assert any(o["id"] == tid for o in inbox)

    # approve + download in one step, verify exact bytes
    n = bob.accept(tid, str(dst))
    assert n == len(payload)
    assert dst.read_bytes() == payload

    alice.logout()
    bob.logout()
