import json
import struct

HEADER = struct.Struct("!I")  # unsigned 32-bit int, network byte order
MAX_MESSAGE_BYTES = 5 * 1024 * 1024


def send_message(sock, obj):
    body = json.dumps(obj).encode("utf-8")
    sock.sendall(HEADER.pack(len(body)) + body)


def _recv_exactly(sock, n):
    chunks = []
    remaining = n
    while remaining > 0:
        chunk = sock.recv(min(remaining, 65536))
        if not chunk:
            return None
        chunks.append(chunk)
        remaining -= len(chunk)
    return b"".join(chunks)


def recv_message(sock):
    header = _recv_exactly(sock, HEADER.size)
    if header is None:
        return None
    (length,) = HEADER.unpack(header)
    if length > MAX_MESSAGE_BYTES:
        raise ValueError(f"Message too large ({length} bytes)")
    body = _recv_exactly(sock, length)
    if body is None:
        return None
    return json.loads(body.decode("utf-8"))
