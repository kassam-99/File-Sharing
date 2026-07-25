# File Sharing

> A coordinator server + web platform for approval-gated file sharing on a LAN:
> browse/upload/download the server's shared root, discover peers, and move
> files peer-to-peer only after the recipient approves them.

## The idea

A single **coordinator server** (`server_app.py`, Flask) is the hub. Every
client registers, gets a token, and appears in a shared **peer roster**. From
there a client can browse the server's shared root, upload/download files, and
**offer** a file to another peer. The offered bytes are held on the server and
delivered **only after the recipient approves** — nothing lands on anyone's
disk without consent. The admin can push files the same way and manage the
system from a dashboard. Clients find the server automatically via a **UDP
discovery beacon**, and a live **SSE event stream** pushes offers/updates to the
web UIs in real time.

```
      Client web app (/)                 Admin dashboard (/admin)
      browse · upload · offer            clients · transfers · push · kick
             |  ^                                   |  ^
        REST |  | SSE events                   REST |  | SSE
             v  |                                   v  |
   +--------------------------------------------------------------+
   |            Coordinator server  (server_app.py, Flask)        |
   |   peer roster · shared root · transfer spool · permissions   |
   +--------------------------------------------------------------+
        ^   ^                    |                      ^
   REST |   | UDP beacon         | REST/SSE             | REST
        |   | (auto-discovery)   |                      |
     alice  bob  ...          carol                 CLI / FileShareClient

   Approval-gated P2P flow (alice -> bob):
     1. alice  --offer file-->  server            (status: pending, spooled)
     2. server --"offer" SSE-->  bob               (shows up in bob's inbox)
     3. bob    --approve------>  server            (status: approved)
     4. bob    --download----->  server            (exact bytes; status: delivered)
        (bob may reject instead; alice may cancel; nothing is delivered unapproved)
```

## Architecture

The coordinator server is the trust boundary: every byte that moves between
clients passes through the **approval gate**, so nothing is delivered until the
recipient explicitly approves it. The admin can push files through the same
gate, the CLI/library client (`FileShareClient`) speaks the same REST contract,
and session activity can be exported as CSV/JSON reports.

```mermaid
flowchart TB
    subgraph clients["Clients (web app / CLI / FileShareClient)"]
        UP["Uploader / sender<br/>offers a file"]
        RCV["Approver → downloader<br/>(recipient)"]
        P2P["Peer client<br/>browse · upload · discover"]
    end

    ADMIN["Admin dashboard<br/>/admin · X-Admin-Key"]

    subgraph coord["Coordinator server — server_app.py (Flask)"]
        GATE{{"Approval gate<br/>spool: pending → approved → delivered"}}
        ROSTER["Peer roster + shared root<br/>+ permission flags"]
        SSE["SSE event stream<br/>/api/events"]
        BEACON["UDP discovery beacon<br/>FILESHARE_V1 · :50505"]
    end

    REPORT["Report generator<br/>CSV / JSON session reports"]

    UP -->|"1 · offer file<br/>POST /api/transfer/offer"| GATE
    GATE -->|"2 · spool bytes<br/>status = pending"| ROSTER
    SSE -.->|"3 · offer event"| RCV
    RCV -->|"4 · approve<br/>POST /transfer/&lt;id&gt;/approve"| GATE
    GATE -->|"5 · release exact bytes<br/>status = delivered"| RCV
    ADMIN -->|"server push<br/>POST /api/admin/push"| GATE
    P2P <-->|"register · browse<br/>upload / download"| ROSTER
    BEACON -.->|"auto-discovery"| P2P
    ROSTER -->|"session data"| REPORT
```

## Features

- **Server file management** — clients browse the server's shared root
  (`GET /api/files`), download files from it (`GET /api/download`), and upload
  into it (`POST /api/upload`). All paths are traversal-safe (`safe_resolve`).
- **Server push** — the admin sends a file to any connected client
  (`POST /api/admin/push`); it is delivered only after that client approves it.
- **Peer discovery** — every registered client is visible to the others
  (`GET /api/peers`), and the server broadcasts a **UDP beacon** (magic
  `FILESHARE_V1` on port `50505`) so clients auto-find the coordinator on the
  LAN (`fileshare_client.discover_servers()`).
- **Approval-gated P2P transfers** — a client offers a file to a peer; the
  payload is spooled on the server and released only on **approve** (or dropped
  on **reject**/**cancel**). Byte-for-byte integrity is verified end-to-end.
- **Client web app** (`/`) — register, see peers, browse/upload/download, and
  send/receive approval-gated offers, driven by the REST API + live SSE stream.
- **Admin dashboard** (`/admin`) — connected clients, all transfers, storage
  usage, permission toggles (`allow_browse/download/upload/p2p`), server push,
  and kick, all behind an `X-Admin-Key`.
- **Legacy TCP protocol still ships** — the original 3-byte binary handshake +
  length-prefixed transfer (`ServerDashboard.py`, `Client.py`,
  `file_transfer.py`) remains available and is exercised by `dashboard.py`.

## Quickstart

```bash
pip install -r requirements.txt          # flask + requests (rich/psutil optional)

# 1) Start the coordinator server (prints URLs + a random admin key on startup)
python3 server_app.py
#    Client web app:   http://<lan-ip>:8080/
#    Admin dashboard:  http://<lan-ip>:8080/admin   (key printed on startup)

# 2) Or drive the whole platform end-to-end, non-interactively, in a few seconds
python3 dashboard.py --demo
```

Open `/` in a browser to use the client app and `/admin` (with the printed key)
for the admin dashboard. Pin a known admin key with
`FILESHARE_ADMIN_KEY=<key> python3 server_app.py`.

Real, trimmed output of `dashboard.py --demo` (spins up the real server on an
ephemeral port via `werkzeug.make_server` in a daemon thread, beacon off, and
shuts it down in a `finally`):

```
• PLATFORM SHOWCASE - real coordinator server on an ephemeral port
• Platform server up on http://127.0.0.1:37505 [daemon thread, beacon off]
[1/7] Register two clients (alice, bob)
✓ alice id=095cab4057d3  bob id=ae2b3202b2bf
[2/7] Peer roster
✓ alice sees peers: ['alice', 'bob']
[3/7] Browse the server shared root
✓ shared root entries: ['welcome.txt']
[4/7] Upload to server, then download it back
✓ uploaded 35 B, downloaded 35 B, bytes match
[5/7] Approval-gated P2P transfer (alice -> bob)
✓ offer 5a5df6a1 pending in bob's inbox, approved, 4096 B received, bytes match
[6/7] Admin server push (SERVER -> bob)
✓ admin push f2d1f608 arrived (kind=server_push), 1024 B received, bytes match
[7/7] Logout
✓ both clients logged out

✓ PLATFORM SELF-TEST PASSED (7/7 checks)
...
✓ DEMO COMPLETE - platform + legacy features exercised end-to-end.
```

The dashboard is EOF/pipe-safe: `dashboard.py < /dev/null` prints the menu once
and exits 0 instead of looping. Its interactive menu leads with **Launch web
platform** (prints the exact run command + client/admin URLs + an admin key,
without blocking) and **Run platform self-test**, and still offers the legacy
TCP handshake demo, run commands, protocol reference, reports, and system stats.

## Running with Docker

The coordinator server ships with a production container image (`python:3.12-slim`
+ **gunicorn**, non-root user). The application factory `create_app()` is served by
a **single** gunicorn worker with threads — the server keeps all coordination state
in-process, so it must not be scaled to multiple workers; threads handle concurrent
requests and the long-lived SSE streams.

```bash
# Build
docker build -t file-sharing .

# Run with docker compose (recommended) — publishes the app on :8080
FILESHARE_ADMIN_KEY=my-secret-key docker compose up -d

#   Client web app:   http://localhost:8080/
#   Admin dashboard:  http://localhost:8080/admin   (key = FILESHARE_ADMIN_KEY)
```

Compose publishes port **8080**, persists the server's shared file root in the
named `shared_root` volume (mounted at `/data/shared_root`), and bind-mounts
`./reports` for generated session reports. Set `FILESHARE_ADMIN_KEY` to pin the
admin key; if unset, the server generates a random key and prints it to the
container logs (`docker compose logs fileshare`).

To run the image directly without compose:

```bash
docker run --rm -p 8080:8080 \
    -e FILESHARE_ADMIN_KEY=my-secret-key \
    -v fileshare_shared_root:/data/shared_root \
    -v "$(pwd)/reports:/app/reports" \
    file-sharing
```

> **Note:** the UDP LAN discovery beacon does not cross a bridged Docker network;
> point clients at the published `http://<host>:8080` explicitly (e.g.
> `fileshare_client.py --server http://<host>:8080`). Docker here provides
> reproducible runtime dependencies and a non-root, isolated process — not a
> substitute for network-level access control on an untrusted LAN.

## REST API

JSON over HTTP. Client auth via the `X-Client-Token` header (or `?token=` /
form field); admin auth via `X-Admin-Key` (or `?admin_key=`).

| Method & path | Auth | Purpose |
|---|---|---|
| `GET  /` · `GET /admin` | — | Client web app / admin dashboard pages |
| `GET  /api/health` | — | Liveness: `{ok, server_time, clients}` |
| `POST /api/register` | — | Register `{name}` → `{client_id, token, name}` |
| `POST /api/heartbeat` | client | Keep-alive; prunes stale clients |
| `POST /api/logout` | client | Deregister |
| `GET  /api/peers` | client | `{peers:[{id,name,ip,online,is_self,...}], self_id}` |
| `GET  /api/files?path=` | client | Browse shared root: `{path,parent,entries}` |
| `GET  /api/download?path=` | client | Download a shared file (attachment) |
| `POST /api/upload` | client | Upload (multipart `file`, form `path=`) |
| `POST /api/transfer/offer` | client | Offer a file to a peer (multipart `file`, `target_id`) |
| `GET  /api/transfer/inbox` | client | Pending/approved incoming offers |
| `GET  /api/transfer/outbox` | client | Offers you have sent |
| `POST /api/transfer/<id>/approve` | client | Approve (recipient only) |
| `POST /api/transfer/<id>/reject` | client | Reject (recipient only) |
| `POST /api/transfer/<id>/cancel` | client | Cancel (sender only) |
| `GET  /api/transfer/<id>/download` | client | Download an approved transfer → `delivered` |
| `GET  /api/events` | client | SSE stream: `offer`, `transfer_update`, `peers_changed`, `kicked` |
| `GET  /api/admin/clients` | admin | Connected clients |
| `GET  /api/admin/transfers` | admin | All transfers |
| `GET  /api/admin/storage` | admin | Disk + shared-root usage |
| `GET  /api/admin/permissions` | admin | Current permission flags |
| `POST /api/admin/permissions` | admin | Toggle `allow_browse/download/upload/p2p` |
| `POST /api/admin/push` | admin | Push a file to a client (multipart `file`, `target_id`) |
| `POST /api/admin/kick` | admin | Disconnect a client (form `client_id`) |

## CLI

`fileshare_client.py` wraps the REST API (`FileShareClient`) and exposes a CLI:

```bash
# Find coordinator servers advertised on the LAN (UDP beacon)
python3 fileshare_client.py discover

# Browse the server shared root as "alice"
python3 fileshare_client.py \
    --server http://127.0.0.1:8080 --name alice ls

# Upload / download against the shared root
python3 fileshare_client.py --name alice upload ./notes.txt
python3 fileshare_client.py --name alice download report.csv ./report.csv

# List peers, then offer a file to one of them
python3 fileshare_client.py --name alice peers
python3 fileshare_client.py --name alice send <peer_id> ./notes.txt

# On the recipient: see the offer, then approve + download it in one step
python3 fileshare_client.py --name bob inbox
python3 fileshare_client.py --name bob accept <transfer_id> ./got.txt
```

Library use:

```python
from fileshare_client import FileShareClient

alice = FileShareClient("http://127.0.0.1:8080", name="alice"); alice.register()
alice.upload("./notes.txt")                 # into the server shared root
offer = alice.send_to_peer(bob_id, "./photo.png")   # approval-gated P2P
# ...on bob's side:
bob.accept(offer["transfer_id"], "./photo.png")     # approve + download exact bytes
```

## Web UIs

Both pages are served by the coordinator and rendered from `templates/`, wired
to the REST API and the `/api/events` SSE stream:

- **Client web app** (`GET /`, `templates/client.html`) — register a name,
  watch the live peer roster, browse/upload/download the shared root, send
  approval-gated offers, and approve/reject incoming ones as they stream in.
- **Admin dashboard** (`GET /admin`, `templates/admin.html`) — connected
  clients, all transfers, storage usage, permission toggles, server push, and
  kick, gated by the admin key.

The shipped templates are minimal placeholders that render against the full,
documented REST + SSE contract, ready to be built out; the API surface they
consume is exercised and verified by the test suite below.

### Screenshots

Drop screenshots into `docs/screenshots/` and uncomment the slots below.

<!-- Client web app ( GET / , templates/client.html )
![Client web app](docs/screenshots/client.png)
-->

<!-- Admin dashboard ( GET /admin , templates/admin.html )
![Admin dashboard](docs/screenshots/admin.png)
-->

<!-- Approval-gated offer arriving in the recipient's inbox
![Incoming offer](docs/screenshots/inbox.png)
-->

## Testing

```bash
cd "File Sharing"
python3 -m pytest -q
```

Current status: **41 passed** across two suites.

- `test_platform.py` — **17 passed**: the HTTP platform via Flask's test client
  plus one live end-to-end run through `FileShareClient` (health, register/auth,
  peer visibility, browse, path-traversal rejection, upload→browse,
  exact-byte download, the full P2P offer→approve→download flow, recipient-only
  approval, reject, admin push + approve, wrong-key rejection, storage panel,
  permission toggles, and admin kick invalidating a token).
- `test_file_sharing.py` — **24 passed**: the legacy TCP stack (module imports,
  handshake validation, CSV/TXT/JSON reports, a socketpair transfer round-trip,
  a full loopback handshake+transfer through the real server code, and the
  `dashboard.py --demo` / EOF-safety checks).

## Project layout

```
File Sharing/
├── server_app.py          # PLATFORM coordinator server (Flask): REST + SSE  ← start here
├── fileshare_client.py    # platform client library (FileShareClient) + CLI + LAN discovery
├── dashboard.py           # launcher: interactive menu + --demo platform showcase
├── templates/
│   ├── client.html        # client web app  (served at /)
│   └── admin.html         # admin dashboard  (served at /admin)
├── static/                # static assets for the web UIs
├── docs/screenshots/      # web-UI screenshots (see README "Screenshots")
├── test_platform.py       # pytest: platform (HTTP) suite
├── test_file_sharing.py   # pytest: legacy TCP suite
├── requirements.txt
│
│   # --- legacy TCP binary-protocol stack (still ships) ---
├── ServerDashboard.py     # threaded TCP server entry point (Server_Dashboard)
├── ServerHandler.py       # 3-byte handshake validation (verify_connection)
├── ServerFunctions.py     # port scan, send/disconnect helpers
├── ServerSettings.py      # status-code tables + server state
├── Client.py              # legacy CLI client (FileClient)
├── file_transfer.py       # length-prefixed send_file / recv_file
├── ReportGenerator.py     # CSV / TXT / JSON session reports
└── server_logs.py         # per-component file logging
```

## Requirements

- **Runtime:** Python 3.10+, `flask` (pulls in werkzeug) and `requests` for the
  platform. The legacy TCP stack uses only the standard library.
- **Optional:** [`rich`](https://pypi.org/project/rich/) for the polished
  `dashboard.py` UI (plain-ANSI fallback otherwise);
  [`psutil`](https://pypi.org/project/psutil/) for richer storage/system stats
  (stdlib fallback otherwise).
- **Testing:** `pytest`.
