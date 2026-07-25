"""Test suite for the File Sharing TCP server/client project.

Run with:  pytest -q
All socket tests use ephemeral ports / socketpairs and hard timeouts so the
suite can never hang.
"""

import importlib
import json
import os
import socket
import struct
import subprocess
import sys
import threading

import pytest

PROJECT_DIR = os.path.dirname(os.path.abspath(__file__))
DASHBOARD = os.path.join(PROJECT_DIR, "dashboard.py")

import Client
import file_transfer
import ReportGenerator
import ServerFunctions
import ServerHandler
import ServerSettings

MODULES = [
    "Client",
    "file_transfer",
    "ReportGenerator",
    "ServerDashboard",
    "ServerFunctions",
    "ServerHandler",
    "ServerSettings",
    "server_logs",
]


# --------------------------------------------------------------------------
# Smoke / import
# --------------------------------------------------------------------------
@pytest.mark.parametrize("name", MODULES)
def test_module_imports(name):
    assert importlib.import_module(name) is not None


# --------------------------------------------------------------------------
# Pure logic
# --------------------------------------------------------------------------
def test_find_key_by_value_client():
    c = Client.FileClient("127.0.0.1", 8000, verbose=False)
    assert c.find_key_by_value(c.client_control_codes, "connect") == 0xAA
    assert c.find_key_by_value(c.client_control_codes, "nope") is None


def test_find_key_by_value_server():
    fn = ServerFunctions.Server_Functions(verbose=False)
    assert fn.find_key_by_value(fn.user_status_code, "connect") == 0xAA
    assert fn.find_key_by_value(fn.user_status_code, "sender") == 0x3B
    assert fn.find_key_by_value(fn.user_status_code, "missing") is None


@pytest.fixture(scope="module")
def handler():
    return ServerHandler.UserHandler(verbose=False)


def test_validate_initial_request_ok(handler):
    # connect (0xAA), client (0x2A), request (0x3C)
    assert handler.validate_initial_request(0xAA, 0x2A, 0x3C, ("ip", 1)) is True


def test_validate_initial_request_bad_command(handler):
    # disconnect instead of connect
    assert handler.validate_initial_request(0xFF, 0x2A, 0x3C, ("ip", 1)) is False


def test_validate_initial_request_unknown_byte(handler):
    assert handler.validate_initial_request(0x99, 0x2A, 0x3C, ("ip", 1)) is False


def test_validate_user_type(handler):
    assert handler.validate_user_type(0x2A, ("ip", 1)) is True   # client
    assert handler.validate_user_type(0x1A, ("ip", 1)) is True   # admin
    assert handler.validate_user_type(0x0A, ("ip", 1)) is False  # server -> invalid


def test_validate_user_application(handler):
    # status matches, client using receiver -> allowed
    assert handler.validate_user_application(0x3C, 0x3C, 0x2A, 0x2B, ("ip", 1)) is True
    # client trying to use admin-only "browser" -> denied
    assert handler.validate_user_application(0x3C, 0x3C, 0x2A, 0x1B, ("ip", 1)) is False
    # mismatched status -> denied
    assert handler.validate_user_application(0x4C, 0x3C, 0x2A, 0x2B, ("ip", 1)) is False
    # unknown application byte -> denied (guarded, no KeyError)
    assert handler.validate_user_application(0x3C, 0x3C, 0x2A, 0x99, ("ip", 1)) is False


# --------------------------------------------------------------------------
# Report generation
# --------------------------------------------------------------------------
SAMPLE = [{"Name": "John", "Age": 30}, {"Name": "Jane", "Age": 25}]


def test_csv_report(tmp_path):
    gen = ReportGenerator.Report_Generator()
    out = tmp_path / "r.csv"
    gen.CSV_GenerateReport(SAMPLE, filename=str(out))
    assert out.exists()
    text = out.read_text()
    assert "Name" in text and "John" in text


def test_txt_report(tmp_path):
    gen = ReportGenerator.Report_Generator()
    out = tmp_path / "r.txt"
    gen.TXT_GenerateReport(SAMPLE, filename=str(out))
    assert out.exists()
    assert "Record 1" in out.read_text()


def test_json_report_is_valid(tmp_path):
    gen = ReportGenerator.Report_Generator()
    out = tmp_path / "r.json"
    gen.JSON_GenerateReport(SAMPLE, filename=str(out))
    data = json.loads(out.read_text())  # would raise if invalid JSON
    assert data["records"] == SAMPLE
    assert set(data["metadata"]) >= {"generated_on", "generated_by", "host"}


# --------------------------------------------------------------------------
# Length-prefixed file transfer over a socketpair
# --------------------------------------------------------------------------
def test_file_transfer_roundtrip(tmp_path):
    payload = b"the quick brown fox\n" * 10000  # ~200 KB
    src = tmp_path / "src.bin"
    src.write_bytes(payload)

    a, b = socket.socketpair()
    a.settimeout(10)
    b.settimeout(10)

    result = {}

    def sender():
        result["sent"] = file_transfer.send_file(a, str(src))

    t = threading.Thread(target=sender, daemon=True)
    t.start()
    dest_path, received = file_transfer.recv_file(b, str(tmp_path / "out"))
    t.join(timeout=10)
    a.close()
    b.close()

    assert received == len(payload)
    assert open(dest_path, "rb").read() == payload


def test_recv_exactly_raises_on_close():
    a, b = socket.socketpair()
    a.close()  # peer closed immediately
    b.settimeout(5)
    with pytest.raises(ConnectionError):
        file_transfer.recv_exactly(b, 4)
    b.close()


# --------------------------------------------------------------------------
# Loopback: full handshake + file transfer through the real server code
# --------------------------------------------------------------------------
def test_handshake_and_transfer_loopback(tmp_path):
    from ServerDashboard import Server_Dashboard

    listener = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    listener.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    listener.bind(("127.0.0.1", 0))
    listener.listen(1)
    listener.settimeout(10)
    port = listener.getsockname()[1]

    result = {}

    def serve():
        conn, addr = listener.accept()
        dash = Server_Dashboard(ServerIP="127.0.0.1", ServerPort=port, verbose=False)
        conn_info = dash.verify_connection(conn, addr)
        result["verified"] = conn_info is not False
        result["app"] = conn_info.get("User Application") if conn_info else None
        result["user_id"] = conn_info.get("User ID") if conn_info else None
        if result["app"] == "sender":
            dest, n = file_transfer.recv_file(conn, str(tmp_path / "srv"))
            result["dest"], result["n"] = dest, n
        conn.close()

    t = threading.Thread(target=serve, daemon=True)
    t.start()

    payload = b"loopback-payload-" * 2000
    src = tmp_path / "up.bin"
    src.write_bytes(payload)

    client = Client.FileClient("127.0.0.1", port, user_id="tester", verbose=False)
    client.client_socket.settimeout(10)
    client.ConnToServer("tester", 0x3B)  # sender application
    assert client.send_file(str(src)) is True
    client.client_socket.close()

    t.join(timeout=10)
    listener.close()

    assert result.get("verified") is True
    assert result.get("app") == "sender"
    assert result.get("user_id") == "tester"
    assert result.get("n") == len(payload)


def test_handshake_short_request_rejected():
    """A client that sends fewer than 3 bytes is rejected, not hung."""
    a, b = socket.socketpair()
    a.settimeout(10)
    b.settimeout(10)
    handler = ServerHandler.UserHandler(verbose=False)

    a.sendall(struct.pack("BB", 0xAA, 0x2A))  # only 2 bytes then close
    a.close()

    assert handler.verify_connection(b, ("127.0.0.1", 1234), timeout=5) is False
    b.close()


# --------------------------------------------------------------------------
# Dashboard launcher: scripted demo + EOF/pipe safety
# --------------------------------------------------------------------------
def test_dashboard_demo_runs_and_exits_zero():
    """`dashboard.py --demo` drives the real features end-to-end and exits 0."""
    proc = subprocess.run(
        [sys.executable, DASHBOARD, "--demo"],
        cwd=PROJECT_DIR, capture_output=True, text=True, timeout=30,
    )
    assert proc.returncode == 0, proc.stderr
    assert "DEMO COMPLETE" in proc.stdout
    assert "Traceback" not in proc.stderr


def test_dashboard_eof_safe():
    """`dashboard.py < /dev/null` must exit promptly with bounded output."""
    with open(os.devnull, "rb") as devnull:
        proc = subprocess.run(
            [sys.executable, DASHBOARD],
            cwd=PROJECT_DIR, stdin=devnull,
            capture_output=True, text=True, timeout=12,
        )
    assert proc.returncode == 0, proc.stderr
    assert len(proc.stdout) < 1_000_000
