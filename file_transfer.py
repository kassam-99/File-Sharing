"""Length-prefixed file-transfer helpers.

Every transfer is framed on the wire as:

    | name_len (2 bytes, >H) | name (name_len bytes, utf-8) | size (8 bytes, >Q) | payload (size bytes) |

Both the client and the server use these helpers so that the file name and
the file bytes are never accidentally read together (the original code read
the name with a bare ``recv(1024)`` which also swallowed file data).
"""

import os
import struct

CHUNK_SIZE = 65536
NAME_HEADER = ">H"   # unsigned short: length of the file-name field
SIZE_HEADER = ">Q"   # unsigned long long: length of the payload field
MAX_NAME_LEN = 4096


def recv_exactly(sock, n):
    """Read exactly ``n`` bytes from ``sock`` or raise ConnectionError."""
    buf = bytearray()
    while len(buf) < n:
        chunk = sock.recv(min(CHUNK_SIZE, n - len(buf)))
        if not chunk:
            raise ConnectionError("connection closed during transfer")
        buf.extend(chunk)
    return bytes(buf)


def send_file(sock, file_path):
    """Send a file over ``sock`` using the length-prefixed protocol.

    Returns a ``(file_name, bytes_sent)`` tuple.
    """
    file_name = os.path.basename(file_path)
    name_bytes = file_name.encode("utf-8")
    if len(name_bytes) > MAX_NAME_LEN:
        raise ValueError("file name too long")
    file_size = os.path.getsize(file_path)

    header = struct.pack(NAME_HEADER, len(name_bytes)) + name_bytes + \
        struct.pack(SIZE_HEADER, file_size)
    sock.sendall(header)

    sent = 0
    with open(file_path, "rb") as f:
        while sent < file_size:
            data = f.read(min(CHUNK_SIZE, file_size - sent))
            if not data:
                break
            sock.sendall(data)
            sent += len(data)
    return file_name, sent


def recv_file(sock, dest_dir="."):
    """Receive a length-prefixed file from ``sock`` into ``dest_dir``.

    Returns a ``(dest_path, bytes_received)`` tuple.
    """
    (name_len,) = struct.unpack(NAME_HEADER, recv_exactly(sock, 2))
    if name_len > MAX_NAME_LEN:
        raise ValueError("advertised file name too long")
    file_name = recv_exactly(sock, name_len).decode("utf-8", errors="replace")
    (file_size,) = struct.unpack(SIZE_HEADER, recv_exactly(sock, 8))

    os.makedirs(dest_dir, exist_ok=True)
    # Strip any path components the peer may have supplied.
    dest_path = os.path.join(dest_dir, os.path.basename(file_name))

    received = 0
    with open(dest_path, "wb") as f:
        while received < file_size:
            chunk = sock.recv(min(CHUNK_SIZE, file_size - received))
            if not chunk:
                raise ConnectionError("connection closed during transfer")
            f.write(chunk)
            received += len(chunk)
    return dest_path, received
