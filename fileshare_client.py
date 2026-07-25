#!/usr/bin/env python3
"""File Sharing platform -- client library and CLI.

``FileShareClient`` is a thin, well-typed wrapper over the server REST API
(see ``server_app.py``). It handles registration, heartbeats, browsing the
server's shared root, uploading/downloading, listing peers, offering files to
a peer, and approving/rejecting/downloading incoming transfers.

``discover_servers()`` listens for the server's UDP beacon so a client can
find the coordinator on the LAN without being told its address.

CLI examples::

    python3 fileshare_client.py discover
    python3 fileshare_client.py --server http://127.0.0.1:8080 --name alice ls
    python3 fileshare_client.py --server http://127.0.0.1:8080 --name alice upload ./notes.txt
    python3 fileshare_client.py --server http://127.0.0.1:8080 --name alice peers
    python3 fileshare_client.py --server http://127.0.0.1:8080 --name alice send <peer_id> ./notes.txt
    python3 fileshare_client.py --server http://127.0.0.1:8080 --name bob inbox
    python3 fileshare_client.py --server http://127.0.0.1:8080 --name bob accept <transfer_id> ./got.txt
"""
from __future__ import annotations

import argparse
import os
import socket
import sys
import time

import requests

DISCOVERY_PORT = 50505
DISCOVERY_MAGIC = "FILESHARE_V1"


class FileShareError(RuntimeError):
    pass


class FileShareClient:
    """Client-side handle for one identity against a File Sharing server."""

    def __init__(self, server: str, name: str = "client", timeout: float = 10.0):
        self.server = server.rstrip("/")
        self.name = name
        self.timeout = timeout
        self.client_id: str | None = None
        self.token: str | None = None

    # -- low level ---------------------------------------------------------
    def _url(self, path: str) -> str:
        return f"{self.server}{path}"

    def _headers(self) -> dict:
        return {"X-Client-Token": self.token} if self.token else {}

    def _check(self, r: requests.Response) -> requests.Response:
        if r.status_code >= 400:
            try:
                msg = r.json().get("error", r.text)
            except Exception:
                msg = r.text
            raise FileShareError(f"HTTP {r.status_code}: {msg}")
        return r

    # -- presence ----------------------------------------------------------
    def register(self) -> dict:
        r = self._check(requests.post(self._url("/api/register"),
                                      json={"name": self.name}, timeout=self.timeout))
        data = r.json()
        self.client_id = data["client_id"]
        self.token = data["token"]
        self.name = data["name"]
        return data

    def heartbeat(self) -> dict:
        return self._check(requests.post(self._url("/api/heartbeat"),
                                         headers=self._headers(), timeout=self.timeout)).json()

    def logout(self) -> dict:
        return self._check(requests.post(self._url("/api/logout"),
                                         headers=self._headers(), timeout=self.timeout)).json()

    def peers(self) -> list[dict]:
        r = self._check(requests.get(self._url("/api/peers"),
                                     headers=self._headers(), timeout=self.timeout))
        return r.json()["peers"]

    # -- server files ------------------------------------------------------
    def browse(self, path: str = "") -> dict:
        r = self._check(requests.get(self._url("/api/files"), params={"path": path},
                                     headers=self._headers(), timeout=self.timeout))
        return r.json()

    def upload(self, local_path: str, remote_subdir: str = "") -> dict:
        with open(local_path, "rb") as fh:
            files = {"file": (os.path.basename(local_path), fh)}
            r = self._check(requests.post(self._url("/api/upload"),
                                          files=files, data={"path": remote_subdir},
                                          headers=self._headers(), timeout=self.timeout))
        return r.json()

    def download(self, remote_path: str, local_path: str) -> int:
        r = self._check(requests.get(self._url("/api/download"), params={"path": remote_path},
                                     headers=self._headers(), timeout=self.timeout, stream=True))
        n = 0
        with open(local_path, "wb") as fh:
            for chunk in r.iter_content(chunk_size=65536):
                fh.write(chunk)
                n += len(chunk)
        return n

    # -- transfers ---------------------------------------------------------
    def send_to_peer(self, target_id: str, local_path: str) -> dict:
        with open(local_path, "rb") as fh:
            files = {"file": (os.path.basename(local_path), fh)}
            r = self._check(requests.post(self._url("/api/transfer/offer"),
                                          files=files, data={"target_id": target_id},
                                          headers=self._headers(), timeout=self.timeout))
        return r.json()

    def inbox(self) -> list[dict]:
        r = self._check(requests.get(self._url("/api/transfer/inbox"),
                                     headers=self._headers(), timeout=self.timeout))
        return r.json()["offers"]

    def outbox(self) -> list[dict]:
        r = self._check(requests.get(self._url("/api/transfer/outbox"),
                                     headers=self._headers(), timeout=self.timeout))
        return r.json()["offers"]

    def approve(self, transfer_id: str) -> dict:
        return self._check(requests.post(self._url(f"/api/transfer/{transfer_id}/approve"),
                                         headers=self._headers(), timeout=self.timeout)).json()

    def reject(self, transfer_id: str) -> dict:
        return self._check(requests.post(self._url(f"/api/transfer/{transfer_id}/reject"),
                                         headers=self._headers(), timeout=self.timeout)).json()

    def cancel(self, transfer_id: str) -> dict:
        return self._check(requests.post(self._url(f"/api/transfer/{transfer_id}/cancel"),
                                         headers=self._headers(), timeout=self.timeout)).json()

    def download_transfer(self, transfer_id: str, local_path: str) -> int:
        r = self._check(requests.get(self._url(f"/api/transfer/{transfer_id}/download"),
                                     headers=self._headers(), timeout=self.timeout, stream=True))
        n = 0
        with open(local_path, "wb") as fh:
            for chunk in r.iter_content(chunk_size=65536):
                fh.write(chunk)
                n += len(chunk)
        return n

    def accept(self, transfer_id: str, local_path: str) -> int:
        """Approve an offer and download it in one step."""
        self.approve(transfer_id)
        return self.download_transfer(transfer_id, local_path)


# --------------------------------------------------------------------------
# LAN discovery (listens for the server's UDP beacon)
# --------------------------------------------------------------------------
def discover_servers(timeout: float = 3.0) -> list[dict]:
    """Listen for File Sharing server beacons; return unique {name,host,port,url}."""
    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    try:
        sock.bind(("", DISCOVERY_PORT))
    except OSError:
        return []
    sock.settimeout(0.5)
    found: dict[str, dict] = {}
    deadline = time.time() + timeout
    while time.time() < deadline:
        try:
            data, addr = sock.recvfrom(1024)
        except socket.timeout:
            continue
        except OSError:  # pragma: no cover
            break
        parts = data.decode(errors="ignore").split("|")
        if len(parts) == 4 and parts[0] == DISCOVERY_MAGIC:
            _magic, name, host, port = parts
            host = host or addr[0]
            url = f"http://{host}:{port}"
            found[url] = {"name": name, "host": host, "port": int(port), "url": url}
    sock.close()
    return list(found.values())


# --------------------------------------------------------------------------
# CLI
# --------------------------------------------------------------------------
def _print_entries(listing: dict) -> None:
    print(f"[server:/{listing['path']}]")
    for e in listing["entries"]:
        tag = "DIR " if e["is_dir"] else "FILE"
        size = "" if e["is_dir"] else f"{e['size']:>10} B"
        print(f"  {tag}  {e['name']:<40} {size}")


def main(argv=None):
    ap = argparse.ArgumentParser(description="File Sharing platform client")
    ap.add_argument("--server", default=os.environ.get("FILESHARE_SERVER", "http://127.0.0.1:8080"))
    ap.add_argument("--name", default="cli-client")
    sub = ap.add_subparsers(dest="cmd", required=True)

    sub.add_parser("discover", help="find servers on the LAN via UDP beacon")
    sub.add_parser("peers", help="list connected clients")
    sub.add_parser("inbox", help="list pending incoming transfers")
    sub.add_parser("outbox", help="list your sent transfers")
    p_ls = sub.add_parser("ls", help="browse the server shared root")
    p_ls.add_argument("path", nargs="?", default="")
    p_up = sub.add_parser("upload", help="upload a file to the server")
    p_up.add_argument("local"); p_up.add_argument("--to", default="")
    p_dl = sub.add_parser("download", help="download a file from the server")
    p_dl.add_argument("remote"); p_dl.add_argument("local")
    p_send = sub.add_parser("send", help="offer a file to a peer")
    p_send.add_argument("peer_id"); p_send.add_argument("local")
    p_acc = sub.add_parser("accept", help="approve + download an incoming transfer")
    p_acc.add_argument("transfer_id"); p_acc.add_argument("local")
    p_rej = sub.add_parser("reject", help="reject an incoming transfer")
    p_rej.add_argument("transfer_id")

    args = ap.parse_args(argv)

    if args.cmd == "discover":
        servers = discover_servers()
        if not servers:
            print("No servers found on the LAN.")
        for s in servers:
            print(f"  {s['name']:<16} {s['url']}")
        return 0

    client = FileShareClient(args.server, name=args.name)
    client.register()
    try:
        if args.cmd == "peers":
            for p in client.peers():
                me = " (you)" if p["is_self"] else ""
                dot = "online" if p["online"] else "offline"
                print(f"  {p['id']}  {p['name']:<20} {p['ip']:<16} {dot}{me}")
        elif args.cmd == "ls":
            _print_entries(client.browse(args.path))
        elif args.cmd == "upload":
            print(client.upload(args.local, args.to))
        elif args.cmd == "download":
            n = client.download(args.remote, args.local)
            print(f"downloaded {n} bytes -> {args.local}")
        elif args.cmd == "send":
            print(client.send_to_peer(args.peer_id, args.local))
        elif args.cmd == "inbox":
            offers = client.inbox()
            if not offers:
                print("inbox empty")
            for o in offers:
                print(f"  {o['id']}  from {o['sender_name']:<16} {o['filename']} "
                      f"({o['size']} B) [{o['status']}] {o['kind']}")
        elif args.cmd == "outbox":
            for o in client.outbox():
                print(f"  {o['id']}  -> {o['target_name']:<16} {o['filename']} [{o['status']}]")
        elif args.cmd == "accept":
            n = client.accept(args.transfer_id, args.local)
            print(f"accepted; downloaded {n} bytes -> {args.local}")
        elif args.cmd == "reject":
            print(client.reject(args.transfer_id))
    finally:
        try:
            client.logout()
        except Exception:
            pass
    return 0


if __name__ == "__main__":
    sys.exit(main())
