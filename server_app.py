#!/usr/bin/env python3
"""File Sharing platform -- HTTP/Flask backend.

A single coordinator server that provides:

  * Client <-> Server file management: browse the server's shared root,
    upload files to it, and download files from it.
  * Server-initiated sends: the admin can push a file to a connected client
    (delivered only after the client approves it).
  * Peer discovery: every client that registers is visible to the others,
    and the server also broadcasts a UDP beacon so clients can auto-find it
    on the LAN.
  * Approval-gated peer-to-peer transfers: a client offers a file to another
    client; the file is held on the server until the recipient explicitly
    Approves (then downloads) or Rejects it.
  * A client web app (``/``) and an admin dashboard (``/admin``) rendered from
    ``templates/``, driven by the REST API below and a live SSE event stream.

Wire contract (JSON over HTTP; auth via the ``X-Client-Token`` header or a
``token`` query/form field; admin endpoints use ``X-Admin-Key``):

  POST /api/register        {name}                 -> {client_id, token, name}
  POST /api/heartbeat                               -> {ok, server_time}
  POST /api/logout                                  -> {ok}
  GET  /api/peers                                   -> {peers:[...], self_id}
  GET  /api/files?path=                             -> {path, parent, entries:[...]}
  GET  /api/download?path=                          -> file (attachment)
  POST /api/upload           (multipart file,path=) -> {ok, name, size}
  POST /api/transfer/offer   (multipart file,target_id) -> {transfer_id, status}
  GET  /api/transfer/inbox                          -> {offers:[...]}
  GET  /api/transfer/outbox                         -> {offers:[...]}
  POST /api/transfer/<id>/approve                   -> {ok, status}
  POST /api/transfer/<id>/reject                    -> {ok, status}
  POST /api/transfer/<id>/cancel                    -> {ok, status}
  GET  /api/transfer/<id>/download                  -> file (attachment)
  GET  /api/events                                  -> text/event-stream (SSE)

  GET  /api/admin/clients        (admin)            -> {clients:[...]}
  GET  /api/admin/transfers      (admin)            -> {transfers:[...]}
  GET  /api/admin/storage        (admin)            -> {disk..., shared...}
  GET  /api/admin/permissions    (admin)            -> {permissions}
  POST /api/admin/permissions    (admin, json)      -> {permissions}
  POST /api/admin/push           (admin, multipart) -> {transfer_id, status}
  POST /api/admin/kick           (admin, client_id) -> {ok}

The server keeps all coordination state in memory (thread-safe) and spools
in-flight transfer payloads to a temp directory, so nothing is persisted
beyond the shared root and the temp spool.
"""
from __future__ import annotations

import argparse
import io
import json
import os
import queue
import secrets
import shutil
import socket
import struct
import tempfile
import threading
import time
import uuid
from datetime import datetime, timezone
from functools import wraps

try:  # psutil powers the storage panel; degrade gracefully if absent.
    import psutil
except Exception:  # pragma: no cover
    psutil = None

from flask import (
    Flask,
    Response,
    abort,
    jsonify,
    render_template,
    request,
    send_file,
    stream_with_context,
)

PROJECT_DIR = os.path.dirname(os.path.abspath(__file__))

# UDP discovery beacon.
DISCOVERY_PORT = 50505
DISCOVERY_MAGIC = "FILESHARE_V1"

# A client is considered offline after this many seconds without a heartbeat.
CLIENT_TIMEOUT = 30.0

# Terminal transfer records (delivered/rejected/cancelled) are evicted this many
# seconds after creation so a long-running server's transfers dict cannot grow
# without bound.
TRANSFER_RETENTION = 3600.0


def _now() -> float:
    return time.time()


def _iso(ts: float) -> str:
    return datetime.fromtimestamp(ts, tz=timezone.utc).isoformat(timespec="seconds")


class ShareState:
    """Thread-safe in-memory coordination state for the platform."""

    def __init__(self, root: str, spool: str, admin_key: str):
        self.root = root
        self.spool = spool
        self.admin_key = admin_key
        self._lock = threading.RLock()
        self.clients: dict[str, dict] = {}
        self.transfers: dict[str, dict] = {}
        self._events: dict[str, "queue.Queue[dict]"] = {}
        self.permissions = {
            "allow_browse": True,
            "allow_download": True,
            "allow_upload": True,
            "allow_p2p": True,
        }
        os.makedirs(self.root, exist_ok=True)
        os.makedirs(self.spool, exist_ok=True)

    # -- clients -----------------------------------------------------------
    def register(self, name: str, ip: str) -> dict:
        with self._lock:
            client_id = uuid.uuid4().hex[:12]
            token = secrets.token_urlsafe(24)
            now = _now()
            rec = {
                "id": client_id,
                "name": name or f"client-{client_id[:4]}",
                "ip": ip,
                "token": token,
                "connected_at": now,
                "last_seen": now,
            }
            self.clients[client_id] = rec
            self._events[client_id] = queue.Queue(maxsize=256)
            self._broadcast_peer_update()
            return rec

    def client_by_token(self, token: str) -> dict | None:
        if not token:
            return None
        with self._lock:
            for rec in self.clients.values():
                if secrets.compare_digest(rec["token"], token):
                    return rec
            return None

    def touch(self, client_id: str) -> None:
        with self._lock:
            rec = self.clients.get(client_id)
            if rec:
                rec["last_seen"] = _now()

    def remove(self, client_id: str) -> None:
        with self._lock:
            self.clients.pop(client_id, None)
            self._events.pop(client_id, None)
            self._broadcast_peer_update()

    def prune(self) -> None:
        """Drop clients that have not been seen within CLIENT_TIMEOUT and
        reclaim the transfer state they would otherwise leak."""
        cutoff = _now() - CLIENT_TIMEOUT
        with self._lock:
            stale = [cid for cid, r in self.clients.items() if r["last_seen"] < cutoff]
            for cid in stale:
                self.clients.pop(cid, None)
                self._events.pop(cid, None)
                # A client that disconnects without acting on its pending
                # offers would otherwise keep their spool files on disk
                # forever. Discard those payloads and drop the records.
                for tid, rec in list(self.transfers.items()):
                    if rec["target_id"] == cid and rec["status"] in ("pending", "approved"):
                        self._discard_spool(rec)
                        self.transfers.pop(tid, None)
            # Evict terminal transfer records past the retention window so the
            # transfers dict cannot grow without bound.
            term_cutoff = _now() - TRANSFER_RETENTION
            for tid, rec in list(self.transfers.items()):
                if rec["status"] in ("rejected", "cancelled", "delivered") \
                        and rec["created_at"] < term_cutoff:
                    self._discard_spool(rec)
                    self.transfers.pop(tid, None)
            if stale:
                self._broadcast_peer_update()

    def peer_view(self, me: str | None) -> list[dict]:
        now = _now()
        with self._lock:
            out = []
            for r in self.clients.values():
                out.append({
                    "id": r["id"],
                    "name": r["name"],
                    "ip": r["ip"],
                    "connected_at": _iso(r["connected_at"]),
                    "last_seen": _iso(r["last_seen"]),
                    "online": (now - r["last_seen"]) <= CLIENT_TIMEOUT,
                    "is_self": r["id"] == me,
                })
            out.sort(key=lambda x: (not x["online"], x["name"].lower()))
            return out

    # -- events (SSE / polling) -------------------------------------------
    def push_event(self, client_id: str, event: dict) -> None:
        with self._lock:
            q = self._events.get(client_id)
        if q is not None:
            try:
                q.put_nowait(event)
            except queue.Full:  # pragma: no cover - slow consumer
                pass

    def _broadcast_peer_update(self) -> None:
        # caller holds the lock
        for cid, q in self._events.items():
            try:
                q.put_nowait({"type": "peers_changed", "ts": _iso(_now())})
            except queue.Full:  # pragma: no cover
                pass

    def event_queue(self, client_id: str) -> "queue.Queue[dict] | None":
        with self._lock:
            return self._events.get(client_id)

    # -- transfers ---------------------------------------------------------
    def create_transfer(self, sender_id, sender_name, target_id, filename, data: bytes, kind: str) -> dict:
        tid = uuid.uuid4().hex[:16]
        spool_path = os.path.join(self.spool, tid)
        # Write the (potentially multi-hundred-MB) payload to disk *outside* the
        # lock. Holding the global coordination lock across a large disk write
        # would stall heartbeats, peer lists, other transfers, and SSE
        # broadcasts for the whole duration of every offer.
        with open(spool_path, "wb") as fh:
            fh.write(data)
        with self._lock:
            rec = {
                "id": tid,
                "sender_id": sender_id,
                "sender_name": sender_name,
                "target_id": target_id,
                "filename": filename,
                "size": len(data),
                "kind": kind,  # 'p2p' | 'server_push'
                "status": "pending",  # pending|approved|rejected|delivered|cancelled
                "created_at": _now(),
                "_spool": spool_path,
            }
            self.transfers[tid] = rec
            self.push_event(target_id, {
                "type": "offer",
                "transfer_id": tid,
                "sender_name": sender_name,
                "filename": filename,
                "size": len(data),
                "kind": kind,
            })
            return rec

    def get_transfer(self, tid: str) -> dict | None:
        with self._lock:
            return self.transfers.get(tid)

    def set_status(self, tid: str, status: str) -> dict | None:
        with self._lock:
            rec = self.transfers.get(tid)
            if not rec:
                return None
            rec["status"] = status
            if status in ("rejected", "cancelled", "delivered"):
                self._discard_spool(rec)
            # notify the sender of the outcome
            if rec["sender_id"] and rec["sender_id"] != "SERVER":
                self.push_event(rec["sender_id"], {
                    "type": "transfer_update",
                    "transfer_id": tid,
                    "filename": rec["filename"],
                    "status": status,
                })
            return rec

    def _discard_spool(self, rec: dict) -> None:
        p = rec.get("_spool")
        if p and os.path.exists(p):
            try:
                os.remove(p)
            except OSError:  # pragma: no cover
                pass

    def inbox(self, client_id: str) -> list[dict]:
        with self._lock:
            return [self._public_transfer(r) for r in self.transfers.values()
                    if r["target_id"] == client_id and r["status"] in ("pending", "approved")]

    def outbox(self, client_id: str) -> list[dict]:
        with self._lock:
            return [self._public_transfer(r) for r in self.transfers.values()
                    if r["sender_id"] == client_id]

    def all_transfers(self) -> list[dict]:
        with self._lock:
            return [self._public_transfer(r) for r in self.transfers.values()]

    def _public_transfer(self, r: dict) -> dict:
        target = self.clients.get(r["target_id"])
        return {
            "id": r["id"],
            "sender_name": r["sender_name"],
            "target_id": r["target_id"],
            "target_name": target["name"] if target else r["target_id"],
            "filename": r["filename"],
            "size": r["size"],
            "kind": r["kind"],
            "status": r["status"],
            "created_at": _iso(r["created_at"]),
        }

    # -- storage -----------------------------------------------------------
    def storage(self) -> dict:
        total = used = free = 0.0
        percent = 0.0
        if psutil is not None:
            du = psutil.disk_usage(self.root)
            total, used, free, percent = du.total, du.used, du.free, du.percent
        else:  # pragma: no cover
            st = shutil.disk_usage(self.root)
            total, used, free = st.total, st.used, st.free
            percent = round(used / total * 100, 1) if total else 0.0
        shared_files = shared_bytes = 0
        for base, _dirs, files in os.walk(self.root):
            for f in files:
                shared_files += 1
                try:
                    shared_bytes += os.path.getsize(os.path.join(base, f))
                except OSError:  # pragma: no cover
                    pass
        return {
            "root": self.root,
            "disk_total": total,
            "disk_used": used,
            "disk_free": free,
            "disk_percent": percent,
            "shared_files": shared_files,
            "shared_bytes": shared_bytes,
        }


# --------------------------------------------------------------------------
# Path safety
# --------------------------------------------------------------------------
def safe_resolve(root: str, rel: str) -> str:
    """Resolve ``rel`` under ``root`` or raise ValueError on traversal."""
    rel = (rel or "").strip().lstrip("/\\")
    target = os.path.realpath(os.path.join(root, rel))
    root_real = os.path.realpath(root)
    if target != root_real and not target.startswith(root_real + os.sep):
        raise ValueError("path escapes shared root")
    return target


# --------------------------------------------------------------------------
# Flask application factory
# --------------------------------------------------------------------------
def create_app(root: str | None = None, admin_key: str | None = None,
               spool: str | None = None) -> Flask:
    root = os.path.abspath(root or os.environ.get("FILESHARE_ROOT")
                           or os.path.join(PROJECT_DIR, "shared_root"))
    spool = spool or tempfile.mkdtemp(prefix="fileshare_spool_")
    admin_key = admin_key or os.environ.get("FILESHARE_ADMIN_KEY") or secrets.token_urlsafe(12)

    app = Flask(__name__, template_folder=os.path.join(PROJECT_DIR, "templates"),
                static_folder=os.path.join(PROJECT_DIR, "static"))
    app.config["MAX_CONTENT_LENGTH"] = 512 * 1024 * 1024  # 512 MB cap
    state = ShareState(root, spool, admin_key)
    app.state = state  # type: ignore[attr-defined]

    # -- auth helpers ------------------------------------------------------
    def _token() -> str:
        return (request.headers.get("X-Client-Token")
                or request.form.get("token")
                or request.args.get("token") or "")

    def require_client(fn):
        @wraps(fn)
        def wrapper(*a, **k):
            rec = state.client_by_token(_token())
            if rec is None:
                abort(401, description="unknown or missing client token")
            state.touch(rec["id"])
            return fn(rec, *a, **k)
        return wrapper

    def require_admin(fn):
        @wraps(fn)
        def wrapper(*a, **k):
            key = request.headers.get("X-Admin-Key") or request.args.get("admin_key") \
                or request.form.get("admin_key") or ""
            if not secrets.compare_digest(key, state.admin_key):
                abort(403, description="invalid admin key")
            return fn(*a, **k)
        return wrapper

    def perm(name: str) -> None:
        if not state.permissions.get(name, True):
            abort(403, description=f"{name} is disabled by the administrator")

    # -- pages -------------------------------------------------------------
    @app.get("/")
    def client_page():
        try:
            return render_template("client.html")
        except Exception:
            return Response("client web app template missing", mimetype="text/plain")

    @app.get("/admin")
    def admin_page():
        try:
            return render_template("admin.html")
        except Exception:
            return Response("admin dashboard template missing", mimetype="text/plain")

    @app.get("/api/health")
    def health():
        return jsonify(ok=True, server_time=_iso(_now()), clients=len(state.clients))

    # -- presence ----------------------------------------------------------
    @app.post("/api/register")
    def register():
        data = request.get_json(silent=True) or request.form
        name = (data.get("name") or "").strip()
        rec = state.register(name, request.remote_addr or "?")
        return jsonify(client_id=rec["id"], token=rec["token"], name=rec["name"])

    @app.post("/api/heartbeat")
    @require_client
    def heartbeat(me):
        state.prune()
        return jsonify(ok=True, server_time=_iso(_now()))

    @app.post("/api/logout")
    @require_client
    def logout(me):
        state.remove(me["id"])
        return jsonify(ok=True)

    @app.get("/api/peers")
    @require_client
    def peers(me):
        state.prune()
        return jsonify(peers=state.peer_view(me["id"]), self_id=me["id"])

    # -- server file management -------------------------------------------
    @app.get("/api/files")
    @require_client
    def files(me):
        perm("allow_browse")
        rel = request.args.get("path", "")
        try:
            target = safe_resolve(state.root, rel)
        except ValueError:
            abort(400, description="invalid path")
        if not os.path.isdir(target):
            abort(404, description="not a directory")
        entries = []
        for name in sorted(os.listdir(target)):
            full = os.path.join(target, name)
            is_dir = os.path.isdir(full)
            try:
                size = 0 if is_dir else os.path.getsize(full)
                mtime = _iso(os.path.getmtime(full))
            except OSError:  # pragma: no cover
                size, mtime = 0, ""
            entries.append({"name": name, "is_dir": is_dir, "size": size, "mtime": mtime})
        entries.sort(key=lambda e: (not e["is_dir"], e["name"].lower()))
        rel_norm = os.path.relpath(target, state.root)
        rel_norm = "" if rel_norm == "." else rel_norm
        parent = "" if not rel_norm else os.path.dirname(rel_norm)
        return jsonify(path=rel_norm, parent=parent, entries=entries)

    @app.get("/api/download")
    @require_client
    def download(me):
        perm("allow_download")
        rel = request.args.get("path", "")
        try:
            target = safe_resolve(state.root, rel)
        except ValueError:
            abort(400, description="invalid path")
        if not os.path.isfile(target):
            abort(404, description="file not found")
        return send_file(target, as_attachment=True,
                         download_name=os.path.basename(target))

    @app.post("/api/upload")
    @require_client
    def upload(me):
        perm("allow_upload")
        f = request.files.get("file")
        if not f or not f.filename:
            abort(400, description="no file provided")
        subdir = request.form.get("path", "")
        try:
            dest_dir = safe_resolve(state.root, subdir)
        except ValueError:
            abort(400, description="invalid path")
        os.makedirs(dest_dir, exist_ok=True)
        name = os.path.basename(f.filename)
        dest = safe_resolve(state.root, os.path.join(subdir, name))
        f.save(dest)
        return jsonify(ok=True, name=name, size=os.path.getsize(dest))

    # -- transfers (P2P + server push) ------------------------------------
    def _make_offer(sender_id, sender_name, target_id, kind):
        if not state.clients.get(target_id):
            abort(404, description="target client not connected")
        f = request.files.get("file")
        if not f or not f.filename:
            abort(400, description="no file provided")
        data = f.read()
        rec = state.create_transfer(sender_id, sender_name, target_id,
                                    os.path.basename(f.filename), data, kind)
        return jsonify(transfer_id=rec["id"], status=rec["status"], size=rec["size"])

    @app.post("/api/transfer/offer")
    @require_client
    def transfer_offer(me):
        perm("allow_p2p")
        target_id = request.form.get("target_id", "")
        if target_id == me["id"]:
            abort(400, description="cannot send a file to yourself")
        return _make_offer(me["id"], me["name"], target_id, "p2p")

    @app.get("/api/transfer/inbox")
    @require_client
    def transfer_inbox(me):
        return jsonify(offers=state.inbox(me["id"]))

    @app.get("/api/transfer/outbox")
    @require_client
    def transfer_outbox(me):
        return jsonify(offers=state.outbox(me["id"]))

    def _require_target(me, tid):
        rec = state.get_transfer(tid)
        if not rec:
            abort(404, description="transfer not found")
        if rec["target_id"] != me["id"]:
            abort(403, description="not the recipient of this transfer")
        return rec

    @app.post("/api/transfer/<tid>/approve")
    @require_client
    def transfer_approve(me, tid):
        rec = _require_target(me, tid)
        if rec["status"] != "pending":
            abort(409, description=f"transfer is {rec['status']}")
        state.set_status(tid, "approved")
        return jsonify(ok=True, status="approved")

    @app.post("/api/transfer/<tid>/reject")
    @require_client
    def transfer_reject(me, tid):
        rec = _require_target(me, tid)
        if rec["status"] != "pending":
            abort(409, description=f"transfer is {rec['status']}")
        state.set_status(tid, "rejected")
        return jsonify(ok=True, status="rejected")

    @app.post("/api/transfer/<tid>/cancel")
    @require_client
    def transfer_cancel(me, tid):
        rec = state.get_transfer(tid)
        if not rec:
            abort(404, description="transfer not found")
        if rec["sender_id"] != me["id"]:
            abort(403, description="only the sender can cancel")
        if rec["status"] not in ("pending", "approved"):
            abort(409, description=f"transfer is {rec['status']}")
        state.set_status(tid, "cancelled")
        return jsonify(ok=True, status="cancelled")

    @app.get("/api/transfer/<tid>/download")
    @require_client
    def transfer_download(me, tid):
        rec = _require_target(me, tid)
        if rec["status"] != "approved":
            abort(409, description="transfer not approved")
        spool = rec.get("_spool")
        if not spool or not os.path.exists(spool):
            abort(410, description="transfer payload no longer available")
        data = open(spool, "rb").read()
        state.set_status(tid, "delivered")
        return send_file(io.BytesIO(data), as_attachment=True,
                         download_name=rec["filename"],
                         mimetype="application/octet-stream")

    # -- live events (SSE) -------------------------------------------------
    @app.get("/api/events")
    @require_client
    def events(me):
        q = state.event_queue(me["id"])

        @stream_with_context
        def gen():
            yield "retry: 3000\n\n"
            while True:
                try:
                    ev = q.get(timeout=15) if q else None
                except queue.Empty:
                    yield ": keep-alive\n\n"
                    continue
                if ev is None:  # pragma: no cover
                    break
                yield f"data: {json.dumps(ev)}\n\n"

        return Response(gen(), mimetype="text/event-stream",
                        headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"})

    # -- admin -------------------------------------------------------------
    @app.get("/api/admin/clients")
    @require_admin
    def admin_clients():
        state.prune()
        return jsonify(clients=state.peer_view(None))

    @app.get("/api/admin/transfers")
    @require_admin
    def admin_transfers():
        return jsonify(transfers=state.all_transfers())

    @app.get("/api/admin/storage")
    @require_admin
    def admin_storage():
        return jsonify(state.storage())

    @app.get("/api/admin/permissions")
    @require_admin
    def admin_get_perms():
        return jsonify(permissions=state.permissions)

    @app.post("/api/admin/permissions")
    @require_admin
    def admin_set_perms():
        data = request.get_json(silent=True) or {}
        for k in list(state.permissions.keys()):
            if k in data:
                state.permissions[k] = bool(data[k])
        return jsonify(permissions=state.permissions)

    @app.post("/api/admin/push")
    @require_admin
    def admin_push():
        target_id = request.form.get("target_id", "")
        return _make_offer("SERVER", "SERVER", target_id, "server_push")

    @app.post("/api/admin/kick")
    @require_admin
    def admin_kick():
        cid = request.form.get("client_id") or (request.get_json(silent=True) or {}).get("client_id")
        if not cid or cid not in state.clients:
            abort(404, description="client not found")
        state.push_event(cid, {"type": "kicked"})
        state.remove(cid)
        return jsonify(ok=True)

    @app.errorhandler(400)
    @app.errorhandler(401)
    @app.errorhandler(403)
    @app.errorhandler(404)
    @app.errorhandler(409)
    @app.errorhandler(410)
    def _json_error(err):
        return jsonify(error=getattr(err, "description", str(err)),
                       code=getattr(err, "code", 500)), getattr(err, "code", 500)

    return app


# --------------------------------------------------------------------------
# UDP discovery beacon
# --------------------------------------------------------------------------
def start_discovery_beacon(http_host: str, http_port: int, name: str = "fileshare",
                           interval: float = 2.0) -> threading.Thread:
    """Broadcast the server's HTTP endpoint over UDP so clients can find it."""
    def run():
        sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_BROADCAST, 1)
        payload = f"{DISCOVERY_MAGIC}|{name}|{http_host}|{http_port}".encode()
        while True:
            try:
                sock.sendto(payload, ("255.255.255.255", DISCOVERY_PORT))
            except OSError:  # pragma: no cover
                pass
            time.sleep(interval)

    t = threading.Thread(target=run, name="discovery-beacon", daemon=True)
    t.start()
    return t


def run_server(host="0.0.0.0", port=8080, root=None, admin_key=None,
               beacon=True, debug=False):
    app = create_app(root=root, admin_key=admin_key)
    if beacon:
        adv_host = host if host not in ("0.0.0.0", "") else _lan_ip()
        start_discovery_beacon(adv_host, port)
    key = app.state.admin_key  # type: ignore[attr-defined]
    print("=" * 66)
    print(f" File Sharing server  ->  http://{host}:{port}")
    print(f" Client web app:   http://{_lan_ip()}:{port}/")
    print(f" Admin dashboard:  http://{_lan_ip()}:{port}/admin   (key: {key})")
    print(f" Shared root:      {app.state.root}")  # type: ignore[attr-defined]
    print("=" * 66)
    app.run(host=host, port=port, debug=debug, threaded=True)


def _lan_ip() -> str:
    try:
        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as s:
            s.connect(("8.8.8.8", 80))
            return s.getsockname()[0]
    except OSError:  # pragma: no cover
        return "127.0.0.1"


def main(argv=None):
    ap = argparse.ArgumentParser(description="File Sharing platform HTTP server")
    ap.add_argument("--host", default="0.0.0.0", help="bind address (default 0.0.0.0)")
    ap.add_argument("--port", type=int, default=8080, help="HTTP port (default 8080)")
    ap.add_argument("--root", default=None, help="shared root directory")
    ap.add_argument("--admin-key", default=None, help="admin dashboard key (default: random)")
    ap.add_argument("--no-beacon", action="store_true", help="disable UDP discovery beacon")
    ap.add_argument("--debug", action="store_true", help="Flask debug mode")
    args = ap.parse_args(argv)
    run_server(host=args.host, port=args.port, root=args.root,
               admin_key=args.admin_key, beacon=not args.no_beacon, debug=args.debug)


if __name__ == "__main__":
    main()
