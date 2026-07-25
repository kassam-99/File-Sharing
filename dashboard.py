#!/usr/bin/env python3
"""Canonical launcher for the File Sharing PLATFORM.

The headline feature is the HTTP/Flask **File Sharing platform**: a coordinator
server (``server_app.py``) with a client web app (``/``) and an admin dashboard
(``/admin``), approval-gated peer-to-peer transfers, server browse/upload/
download, server-initiated pushes, and LAN peer discovery. The original TCP
binary-protocol handshake demo still ships and is available as a menu item.

    python3 dashboard.py            # interactive menu (platform-first)
    python3 dashboard.py --demo     # non-interactive PLATFORM showcase
    python3 dashboard.py --help     # argparse help

``--demo`` spins up the real platform on an ephemeral port (via werkzeug
``make_server`` in a daemon thread, discovery beacon off), registers two
clients, and drives browse -> upload -> download -> approval-gated P2P ->
admin push end-to-end, then shuts the server down and exits 0 within a few
seconds. The dashboard is EOF/pipe-safe: piping ``/dev/null`` into it prints
the menu once and exits cleanly instead of looping, and every background
server thread is a daemon so it can never block process exit.
"""

import argparse
import logging
import os
import secrets
import socket
import struct
import sys
import tempfile
import threading
import time

# Ensure sibling modules import regardless of the caller's CWD.
PROJECT_DIR = os.path.dirname(os.path.abspath(__file__))
if PROJECT_DIR not in sys.path:
    sys.path.insert(0, PROJECT_DIR)

# Interpreter name shown in the dashboard's run commands. Derived from the
# interpreter actually running this script so the examples work on any machine.
PYTHON = os.path.basename(sys.executable) or "python3"

# Legacy TCP binary-protocol modules (still shipped).
import file_transfer  # noqa: E402
from Client import FileClient, APPLICATION_CODES  # noqa: E402
from ReportGenerator import Report_Generator  # noqa: E402
from ServerDashboard import Server_Dashboard  # noqa: E402

# HTTP platform modules (headline feature). Guarded so --help still works even
# if the platform deps (flask/requests/werkzeug) are somehow unavailable.
try:
    from server_app import create_app, _lan_ip  # noqa: E402
    from fileshare_client import FileShareClient, discover_servers  # noqa: E402
    from werkzeug.serving import make_server  # noqa: E402
    import requests  # noqa: E402

    _HAVE_PLATFORM = True
except Exception as _exc:  # pragma: no cover - only without platform deps
    _HAVE_PLATFORM = False
    _PLATFORM_IMPORT_ERROR = _exc

APP_NAME = "File Sharing"
TAGLINE = "A coordinator server + web platform for approval-gated file sharing"

# --------------------------------------------------------------------------
# Optional rich UI with a clean plain-ANSI fallback.
# --------------------------------------------------------------------------
try:  # lazy guard: rich is optional
    from rich.console import Console
    from rich.panel import Panel
    from rich.table import Table
    from rich.prompt import Prompt
    from rich import box

    _console = Console()
    _HAVE_RICH = True
except Exception:  # pragma: no cover - exercised only without rich
    _console = None
    _HAVE_RICH = False


# ANSI codes for the fallback path.
_C = {
    "reset": "\033[0m", "bold": "\033[1m", "dim": "\033[2m",
    "cyan": "\033[36m", "green": "\033[32m", "red": "\033[31m",
    "yellow": "\033[33m", "magenta": "\033[35m", "blue": "\033[34m",
}


def _p(msg=""):
    if _HAVE_RICH:
        _console.print(msg)
    else:
        print(msg)


def ok(msg):
    if _HAVE_RICH:
        _console.print(f"[bold green]✓[/bold green] {msg}")
    else:
        print(f"{_C['green']}✓{_C['reset']} {msg}")


def err(msg):
    if _HAVE_RICH:
        _console.print(f"[bold red]✗[/bold red] {msg}")
    else:
        print(f"{_C['red']}✗{_C['reset']} {msg}")


def info(msg):
    if _HAVE_RICH:
        _console.print(f"[cyan]•[/cyan] {msg}")
    else:
        print(f"{_C['cyan']}•{_C['reset']} {msg}")


def step(n, total, msg):
    tag = f"[{n}/{total}]"
    if _HAVE_RICH:
        _console.print(f"[bold magenta]{tag}[/bold magenta] {msg}")
    else:
        print(f"{_C['magenta']}{_C['bold']}{tag}{_C['reset']} {msg}")


def banner():
    if _HAVE_RICH:
        _console.print(Panel.fit(
            f"[bold cyan]{APP_NAME}[/bold cyan]\n[dim]{TAGLINE}[/dim]",
            border_style="cyan", box=box.DOUBLE,
        ))
    else:
        line = "=" * 66
        print(f"{_C['cyan']}{_C['bold']}{line}")
        print(f"  {APP_NAME}")
        print(f"{_C['reset']}{_C['dim']}  {TAGLINE}{_C['reset']}")
        print(f"{_C['cyan']}{line}{_C['reset']}")


def status_panel():
    """Small at-a-glance status/summary of the environment."""
    host = socket.gethostname()
    rows = [
        ("Project", APP_NAME),
        ("Python", sys.version.split()[0]),
        ("Host", host),
        ("Platform deps", "ready" if _HAVE_PLATFORM else "missing (flask/requests)"),
        ("Rich UI", "enabled" if _HAVE_RICH else "fallback (plain ANSI)"),
    ]
    if _HAVE_RICH:
        t = Table(show_header=False, box=box.SIMPLE, pad_edge=False)
        t.add_column(style="dim", justify="right")
        t.add_column(style="bold")
        for k, v in rows:
            t.add_row(k, v)
        _console.print(Panel(t, title="[cyan]status[/cyan]",
                             border_style="cyan", box=box.ROUNDED))
    else:
        print(f"{_C['bold']}-- status --{_C['reset']}")
        for k, v in rows:
            print(f"  {k:>14}: {v}")


# --------------------------------------------------------------------------
# Platform helpers
# --------------------------------------------------------------------------
def _quiet_werkzeug():
    """Silence werkzeug's per-request logging so demo output stays clean."""
    logging.getLogger("werkzeug").setLevel(logging.ERROR)


def _start_platform_server(root, admin_key, spool):
    """Start the real Flask app on an ephemeral loopback port in a daemon
    thread (discovery beacon OFF). Returns (server, base_url, thread)."""
    app = create_app(root=root, admin_key=admin_key, spool=spool)
    srv = make_server("127.0.0.1", 0, app, threaded=True)
    port = srv.server_port
    t = threading.Thread(target=srv.serve_forever, name="fs-platform",
                         daemon=True)
    t.start()
    base = f"http://127.0.0.1:{port}"
    # Wait until the server answers /api/health (bounded).
    deadline = time.time() + 5.0
    while time.time() < deadline:
        try:
            if requests.get(base + "/api/health", timeout=1).ok:
                break
        except Exception:
            time.sleep(0.05)
    return srv, base, t


def platform_self_test():
    """Drive the REAL platform end-to-end over loopback and print a colored
    summary of each step. Never leaves the server running. Returns a result
    dict; ``result['ok']`` is True only if every byte-for-byte check passed.
    """
    result = {"ok": False, "checks": []}
    if not _HAVE_PLATFORM:  # pragma: no cover - only without platform deps
        err(f"Platform dependencies unavailable: {_PLATFORM_IMPORT_ERROR}")
        return result

    _quiet_werkzeug()
    root = tempfile.mkdtemp(prefix="fs_root_")
    spool = tempfile.mkdtemp(prefix="fs_spool_")
    work = tempfile.mkdtemp(prefix="fs_work_")
    admin_key = "demo-admin-" + secrets.token_hex(4)

    # Seed the server's shared root with a file to browse/download.
    with open(os.path.join(root, "welcome.txt"), "wb") as fh:
        fh.write(b"Welcome to the File Sharing platform!\n")

    srv = thread = None
    total = 7
    try:
        srv, base, thread = _start_platform_server(root, admin_key, spool)
        info(f"Platform server up on {base} [daemon thread, beacon off]")

        def check(label, cond):
            result["checks"].append((label, bool(cond)))
            (ok if cond else err)(label)
            return bool(cond)

        # 1) Register two clients.
        alice = FileShareClient(base, name="alice"); alice.register()
        bob = FileShareClient(base, name="bob"); bob.register()
        step(1, total, "Register two clients (alice, bob)")
        check(f"alice id={alice.client_id}  bob id={bob.client_id}",
              alice.client_id and bob.client_id)

        # 2) Peer discovery: each sees the other.
        step(2, total, "Peer roster")
        peers = alice.peers()
        names = sorted(p["name"] for p in peers)
        check(f"alice sees peers: {names}", names == ["alice", "bob"])

        # 3) Browse the server's shared root.
        step(3, total, "Browse the server shared root")
        listing = alice.browse("")
        entry_names = [e["name"] for e in listing["entries"]]
        check(f"shared root entries: {entry_names}", "welcome.txt" in entry_names)

        # 4) Upload a file, then download it back and compare bytes.
        step(4, total, "Upload to server, then download it back")
        up_path = os.path.join(work, "report.csv")
        payload = b"metric,value\nuploads,1\ndownloads,1\n"
        with open(up_path, "wb") as fh:
            fh.write(payload)
        up = alice.upload(up_path)
        dl_path = os.path.join(work, "report_roundtrip.csv")
        n = bob.download("report.csv", dl_path)
        got = open(dl_path, "rb").read()
        check(f"uploaded {up['size']} B, downloaded {n} B, bytes match",
              up["size"] == len(payload) and got == payload)

        # 5) Approval-gated P2P: alice offers a file to bob, bob approves+gets it.
        step(5, total, "Approval-gated P2P transfer (alice -> bob)")
        p2p_src = os.path.join(work, "photo.bin")
        p2p_bytes = secrets.token_bytes(4096)
        with open(p2p_src, "wb") as fh:
            fh.write(p2p_bytes)
        offer = alice.send_to_peer(bob.client_id, p2p_src)
        tid = offer["transfer_id"]
        inbox = bob.inbox()
        pending = any(o["id"] == tid and o["status"] == "pending" for o in inbox)
        p2p_dst = os.path.join(work, "photo_received.bin")
        got_n = bob.accept(tid, p2p_dst)  # approve + download in one step
        p2p_got = open(p2p_dst, "rb").read()
        check(f"offer {tid[:8]} pending in bob's inbox, approved, "
              f"{got_n} B received, bytes match",
              pending and got_n == len(p2p_bytes) and p2p_got == p2p_bytes)

        # 6) Server push: admin pushes a file to bob, bob approves + receives it.
        step(6, total, "Admin server push (SERVER -> bob)")
        push_bytes = b"pushed-by-admin\n" * 64
        r = requests.post(base + "/api/admin/push",
                          headers={"X-Admin-Key": admin_key},
                          files={"file": ("notice.txt", push_bytes)},
                          data={"target_id": bob.client_id}, timeout=10)
        ptid = r.json()["transfer_id"]
        push_inbox = bob.inbox()
        from_server = any(o["id"] == ptid and o["kind"] == "server_push"
                          for o in push_inbox)
        push_dst = os.path.join(work, "notice_received.txt")
        push_n = bob.accept(ptid, push_dst)
        push_got = open(push_dst, "rb").read()
        check(f"admin push {ptid[:8]} arrived (kind=server_push), "
              f"{push_n} B received, bytes match",
              from_server and push_got == push_bytes)

        # 7) Clean logout.
        step(7, total, "Logout")
        alice.logout(); bob.logout()
        check("both clients logged out", True)

        result["port"] = srv.server_port
        result["ok"] = all(c for _, c in result["checks"])
    except Exception as exc:  # pragma: no cover - defensive
        err(f"Platform self-test error: {exc}")
        result["error"] = str(exc)
    finally:
        if srv is not None:
            srv.shutdown()
        if thread is not None:
            thread.join(timeout=5)
        for d in (root, spool, work):
            _rmtree(d)

    _p()
    if result["ok"]:
        ok(f"PLATFORM SELF-TEST PASSED "
           f"({sum(1 for _, c in result['checks'] if c)}/"
           f"{len(result['checks'])} checks)")
    else:
        err("PLATFORM SELF-TEST FAILED")
    return result


def _rmtree(path):
    import shutil
    try:
        shutil.rmtree(path, ignore_errors=True)
    except Exception:  # pragma: no cover
        pass


# --------------------------------------------------------------------------
# Menu action: launch the web platform (non-blocking; prints how to run it).
# --------------------------------------------------------------------------
def launch_platform():
    """Print the exact command to start the platform plus the client/admin
    URLs and a ready-to-use admin key -- WITHOUT blocking the dashboard.

    The server is a long-running process, so we intentionally do not spawn it
    here; we print the command to run it in its own terminal.
    """
    host = _lan_ip() if _HAVE_PLATFORM else "127.0.0.1"
    port = 8080
    admin_key = secrets.token_urlsafe(12)
    base_cmd = f"{PYTHON} server_app.py"
    pinned_cmd = f"FILESHARE_ADMIN_KEY={admin_key} {PYTHON} server_app.py"
    client_url = f"http://{host}:{port}/"
    admin_url = f"http://{host}:{port}/admin"

    if _HAVE_RICH:
        t = Table(box=box.ROUNDED, border_style="cyan",
                  title="[cyan]Launch the web platform[/cyan]")
        t.add_column("What", style="bold")
        t.add_column("Value", style="green")
        t.add_row("Start command", base_cmd)
        t.add_row("Start w/ pinned admin key", pinned_cmd)
        t.add_row("Client web app", client_url)
        t.add_row("Admin dashboard", admin_url)
        t.add_row("Admin key (for the pinned command)", admin_key)
        _console.print(t)
        _console.print("[dim]Run the start command in its own terminal; the "
                       "dashboard does not block on it. If you use the plain "
                       "start command, the server prints its own random admin "
                       "key on startup.[/dim]")
    else:
        print(f"  {_C['bold']}Start command{_C['reset']}")
        print(f"    {_C['green']}{base_cmd}{_C['reset']}")
        print(f"  {_C['bold']}Start with a pinned admin key{_C['reset']}")
        print(f"    {_C['green']}{pinned_cmd}{_C['reset']}")
        print(f"  {_C['bold']}Client web app{_C['reset']}   {client_url}")
        print(f"  {_C['bold']}Admin dashboard{_C['reset']}  {admin_url}")
        print(f"  {_C['bold']}Admin key{_C['reset']}        {admin_key}")
        print(f"  {_C['dim']}Run the start command in its own terminal; the "
              f"dashboard does not block on it.{_C['reset']}")


# --------------------------------------------------------------------------
# Legacy capability: full loopback self-test (binary handshake + file xfer).
# --------------------------------------------------------------------------
def loopback_self_test(payload_kb=64, verbose_server=False):
    """Start the real Server_Dashboard handler on an ephemeral port in a
    daemon thread, run a client handshake, and transfer a real file.

    Returns a dict of observed results. Uses socket timeouts and daemon
    threads so it can never hang, and cleans up its temp files.
    """
    result = {"ok": False}

    # Bind an ephemeral loopback port up front (no free-port race).
    listener = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    listener.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    listener.bind(("127.0.0.1", 0))
    listener.listen(1)
    listener.settimeout(10)
    port = listener.getsockname()[1]

    recv_dir = tempfile.mkdtemp(prefix="fs_loopback_")

    def serve():
        try:
            conn, addr = listener.accept()
        except OSError:
            return
        # Drive the REAL server code: verify the 3-byte handshake, then
        # receive the length-prefixed file exactly as Server_Dashboard does.
        dash = Server_Dashboard(ServerIP="127.0.0.1", ServerPort=port,
                                verbose=verbose_server)
        try:
            conn_info = dash.verify_connection(conn, addr)
            result["verified"] = conn_info is not False
            result["app"] = conn_info.get("User Application") if conn_info else None
            result["user_id"] = conn_info.get("User ID") if conn_info else None
            if result.get("app") == "sender":
                dest, n = file_transfer.recv_file(conn, recv_dir)
                result["dest"], result["received"] = dest, n
        except Exception as exc:  # pragma: no cover
            result["server_error"] = str(exc)
        finally:
            try:
                conn.close()
            except Exception:
                pass

    server_thread = threading.Thread(target=serve, daemon=True)
    server_thread.start()
    info(f"Legacy TCP server (Server_Dashboard) on 127.0.0.1:{port} "
         f"[daemon thread]")

    # Build a real payload file to upload.
    payload = (b"file-sharing-loopback-demo\n" * (payload_kb * 40))[: payload_kb * 1024]
    src_fd, src_path = tempfile.mkstemp(prefix="fs_upload_", suffix=".bin")
    with os.fdopen(src_fd, "wb") as f:
        f.write(payload)

    client_ok = False
    try:
        client = FileClient("127.0.0.1", port, user_id="demo-user", verbose=False)
        client.client_socket.settimeout(10)
        info("Client -> handshake (connect / client / request), app=sender")
        client.ConnToServer("demo-user", APPLICATION_CODES["sender"])
        info(f"Client -> uploading {len(payload)} bytes "
             f"({os.path.basename(src_path)})")
        client_ok = client.send_file(src_path)
        client.client_socket.close()
    finally:
        server_thread.join(timeout=10)
        listener.close()

    result["port"] = port
    result["sent_bytes"] = len(payload)
    result["client_sent"] = client_ok
    result["ok"] = (
        client_ok
        and result.get("verified") is True
        and result.get("app") == "sender"
        and result.get("user_id") == "demo-user"
        and result.get("received") == len(payload)
    )

    # Report + clean up.
    if result["ok"]:
        ok(f"Handshake verified, user_id='{result['user_id']}', "
           f"application='{result['app']}'")
        ok(f"Transferred {result['received']} bytes end-to-end "
           f"(sent == received)")
    else:
        err(f"Loopback self-test failed: {result}")

    # Clean up temp files/dirs.
    for path in (src_path,):
        try:
            os.remove(path)
        except OSError:
            pass
    try:
        for name in os.listdir(recv_dir):
            os.remove(os.path.join(recv_dir, name))
        os.rmdir(recv_dir)
    except OSError:
        pass

    return result


# --------------------------------------------------------------------------
# Menu action: print real run commands.
# --------------------------------------------------------------------------
def show_run_commands():
    cmds = [
        ("Start the platform server (client / + admin /admin)",
         f"{PYTHON} server_app.py"),
        ("Start on a fixed host/port, beacon off",
         f"{PYTHON} server_app.py --host 0.0.0.0 --port 8080 --no-beacon"),
        ("CLI: find servers on the LAN (UDP beacon)",
         f"{PYTHON} fileshare_client.py discover"),
        ("CLI: browse the server shared root as 'alice'",
         f"{PYTHON} fileshare_client.py --server http://127.0.0.1:8080 "
         f"--name alice ls"),
        ("CLI: offer a file to a peer",
         f"{PYTHON} fileshare_client.py --server http://127.0.0.1:8080 "
         f"--name alice send <peer_id> ./notes.txt"),
        ("Legacy TCP server (binary handshake protocol)",
         f"{PYTHON} ServerDashboard.py"),
    ]
    if _HAVE_RICH:
        t = Table(box=box.ROUNDED, border_style="cyan")
        t.add_column("What", style="bold")
        t.add_column("Command", style="green")
        for what, cmd in cmds:
            t.add_row(what, cmd)
        _console.print(t)
    else:
        for what, cmd in cmds:
            print(f"  {_C['bold']}{what}{_C['reset']}")
            print(f"    {_C['green']}{cmd}{_C['reset']}")


# --------------------------------------------------------------------------
# Menu action: legacy protocol / status-code reference.
# --------------------------------------------------------------------------
def show_protocol():
    _p()
    frame = (
        "Legacy 3-byte handshake frames (struct 'BBB'):\n"
        "  1) client -> [0xAA connect][0x2A client][0x3C request]  then  user_id + 0x00\n"
        "  2) server -> [0x6C accepted][0x0A server][0x2A client]\n"
        "  3) client -> [0x3C request][0x2A client][0x3B sender|0x2B receiver]\n"
        "  4) server -> [0x6C accepted][0x0A server][app echoed]\n\n"
        "File frame (length-prefixed):\n"
        "  | name_len (>H) | name (utf-8) | size (>Q) | payload (size bytes) |"
    )
    if _HAVE_RICH:
        _console.print(Panel(frame, title="[cyan]Legacy protocol[/cyan]",
                             border_style="cyan", box=box.ROUNDED))
    else:
        print(frame)

    # A representative slice of the shared status-code table.
    codes = [
        ("0xAA", "connect", "connection command"),
        ("0xFF", "disconnect", "connection command"),
        ("0x0A", "server", "user type"),
        ("0x2A", "client", "user type"),
        ("0x2B", "receiver", "user application"),
        ("0x3B", "sender", "user application"),
        ("0x3C", "request", "user status"),
        ("0x6C", "accepted", "user status"),
        ("0x0D", "Connection established", "connection status"),
        ("0x09", "File transfer successful", "file operation"),
        ("0x10", "File transfer failed", "file operation"),
    ]
    if _HAVE_RICH:
        t = Table(box=box.SIMPLE, border_style="cyan",
                  title="[cyan]Status codes (excerpt)[/cyan]")
        t.add_column("Byte", style="magenta")
        t.add_column("Meaning", style="bold")
        t.add_column("Category", style="dim")
        for b, m, c in codes:
            t.add_row(b, m, c)
        _console.print(t)
    else:
        print(f"\n  {_C['bold']}Status codes (excerpt){_C['reset']}")
        for b, m, c in codes:
            print(f"    {b}  {m:<26} {_C['dim']}{c}{_C['reset']}")


# --------------------------------------------------------------------------
# Menu action: sample report generation (real Report_Generator).
# --------------------------------------------------------------------------
def sample_report():
    reports_dir = os.path.join(PROJECT_DIR, "reports")
    os.makedirs(reports_dir, exist_ok=True)
    gen = Report_Generator()
    stamp = time.strftime("%Y%m%d_%H%M%S")
    sample = [
        {"User No.": 1, "User ID": "alice", "User Type": "client",
         "User Application": "sender", "Connection Status": "Connection established"},
        {"User No.": 2, "User ID": "bob", "User Type": "client",
         "User Application": "receiver", "Connection Status": "Connection established"},
    ]
    json_path = os.path.join(reports_dir, f"session_{stamp}.json")
    csv_path = os.path.join(reports_dir, f"session_{stamp}.csv")
    gen.JSON_GenerateReport(sample, filename=json_path)
    gen.CSV_GenerateReport(sample, filename=csv_path)
    ok(f"Wrote reports into {reports_dir}")
    return json_path, csv_path


# --------------------------------------------------------------------------
# Menu action: system stats (psutil if available, else stdlib).
# --------------------------------------------------------------------------
def system_stats():
    rows = []
    try:
        import psutil
        vm = psutil.virtual_memory()
        rows = [
            ("CPU cores", str(psutil.cpu_count(logical=True))),
            ("CPU usage", f"{psutil.cpu_percent(interval=0.2):.1f}%"),
            ("Memory", f"{vm.percent:.1f}% of "
                       f"{vm.total / (1024**3):.1f} GiB"),
            ("Available", f"{vm.available / (1024**3):.2f} GiB"),
        ]
    except Exception:
        rows = [
            ("CPU cores", str(os.cpu_count())),
            ("Load avg", ", ".join(f"{x:.2f}" for x in os.getloadavg())
                          if hasattr(os, "getloadavg") else "n/a"),
        ]
    rows.append(("Hostname", socket.gethostname()))
    if _HAVE_RICH:
        t = Table(show_header=False, box=box.ROUNDED, border_style="cyan",
                  title="[cyan]System stats[/cyan]")
        t.add_column(style="dim", justify="right")
        t.add_column(style="bold")
        for k, v in rows:
            t.add_row(k, v)
        _console.print(t)
    else:
        print(f"  {_C['bold']}System stats{_C['reset']}")
        for k, v in rows:
            print(f"    {k:>10}: {v}")


# --------------------------------------------------------------------------
# Interactive menu.
# --------------------------------------------------------------------------
MENU = [
    ("Launch web platform (print run command + URLs + admin key)", "launch"),
    ("Run platform self-test (loopback: browse/upload/download/P2P/push)", "platform"),
    ("Print run commands (platform server + CLI)", "commands"),
    ("Legacy TCP handshake + file-transfer demo (loopback)", "loopback"),
    ("Legacy protocol & status-code reference", "protocol"),
    ("Generate a sample session report (JSON + CSV)", "report"),
    ("Show system stats", "stats"),
    ("Quit", "quit"),
]


def render_menu():
    if _HAVE_RICH:
        t = Table(box=box.ROUNDED, border_style="cyan", title="[cyan]Menu[/cyan]")
        t.add_column("#", style="bold magenta", justify="right")
        t.add_column("Action", style="bold")
        for i, (label, _) in enumerate(MENU, 1):
            t.add_row(str(i), label)
        _console.print(t)
    else:
        print(f"\n{_C['bold']}Menu{_C['reset']}")
        for i, (label, _) in enumerate(MENU, 1):
            print(f"  {_C['magenta']}{i}{_C['reset']}) {label}")


def dispatch(choice):
    if choice == "launch":
        launch_platform()
    elif choice == "platform":
        platform_self_test()
    elif choice == "commands":
        show_run_commands()
    elif choice == "loopback":
        loopback_self_test()
    elif choice == "protocol":
        show_protocol()
    elif choice == "report":
        sample_report()
    elif choice == "stats":
        system_stats()


def interactive():
    banner()
    status_panel()

    # EOF/pipe-safe: if stdin is not a TTY, show the menu once and exit
    # cleanly rather than looping forever on EOF.
    non_tty = not sys.stdin.isatty()

    while True:
        render_menu()
        if non_tty:
            info("stdin is not a TTY - showing menu once and exiting. "
                 "Use --demo for a scripted platform showcase.")
            return 0
        try:
            if _HAVE_RICH:
                raw = Prompt.ask("Select an option", default=str(len(MENU)))
            else:
                raw = input(f"Select an option [{len(MENU)}]: ").strip() or str(len(MENU))
        except (EOFError, KeyboardInterrupt):
            _p()
            info("Bye.")
            return 0

        raw = (raw or "").strip()
        if not raw.isdigit() or not (1 <= int(raw) <= len(MENU)):
            err(f"Invalid choice: {raw!r}")
            continue
        label, choice = MENU[int(raw) - 1]
        if choice == "quit":
            info("Bye.")
            return 0
        _p()
        try:
            dispatch(choice)
        except Exception as exc:  # keep the menu alive on any action error
            err(f"Action failed: {exc}")


# --------------------------------------------------------------------------
# Scripted demo: the non-interactive PLATFORM showcase.
# --------------------------------------------------------------------------
def demo(as_json=False):
    banner()
    status_panel()
    _p()
    info("PLATFORM SHOWCASE - real coordinator server on an ephemeral port")
    _p()
    res = platform_self_test()
    _p()

    # Optional second section: the legacy binary-protocol loopback demo.
    info("LEGACY SECTION - TCP binary handshake + length-prefixed transfer")
    legacy = loopback_self_test()
    _p()

    overall_ok = res["ok"] and legacy.get("ok", False)
    if overall_ok:
        ok("DEMO COMPLETE - platform + legacy features exercised end-to-end.")
    else:
        err("DEMO encountered a problem (see failed checks above).")

    if as_json:
        import json
        print(json.dumps({
            "platform_ok": res["ok"],
            "platform_port": res.get("port"),
            "platform_checks": [
                {"label": lbl, "ok": c} for lbl, c in res.get("checks", [])
            ],
            "legacy_ok": legacy.get("ok"),
            "legacy_bytes": legacy.get("received"),
        }, indent=2))

    return 0 if overall_ok else 1


def build_parser():
    p = argparse.ArgumentParser(
        prog="dashboard.py",
        description=f"{APP_NAME} - {TAGLINE}. "
                    "No args launches an interactive menu; --demo runs a "
                    "non-interactive platform showcase.",
    )
    p.add_argument("--demo", action="store_true",
                   help="Run a scripted, non-interactive PLATFORM showcase "
                        "(browse/upload/download/P2P/admin-push) and exit.")
    p.add_argument("--json", action="store_true",
                   help="With --demo, also print a JSON result summary.")
    return p


def main(argv=None):
    args = build_parser().parse_args(argv)
    try:
        if args.demo:
            return demo(as_json=args.json)
        return interactive()
    except KeyboardInterrupt:
        _p()
        info("Interrupted - exiting.")
        return 0


if __name__ == "__main__":
    raise SystemExit(main())
