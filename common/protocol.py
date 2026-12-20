"""Length-prefixed TCP framing shared by tracker and peers.

Wire format (PROTOCOL.md section 2):
  [4B BE total_len][4B BE header_len][UTF-8 JSON header][raw binary payload]
where total_len = 4 + header_len + len(payload).
"""

from __future__ import annotations

import json
import socket
import struct
import time
from typing import Any

# Hard safety cap (64 MiB) to reject corrupted length prefixes.
MAX_MESSAGE_SIZE = 64 * 1024 * 1024
# Maximum time allowed to finish reading a frame once its first byte arrives.
MID_FRAME_TIMEOUT_SEC = 60.0


def recv_exact(
    sock: socket.socket,
    n: int,
    allow_initial_timeout: bool = False,
    mid_frame_timeout: float = MID_FRAME_TIMEOUT_SEC,
) -> bytes | None:
    """Read exactly n bytes from sock, handling TCP partial reads.

    When `allow_initial_timeout=True` and zero bytes have been read so far,
    `socket.timeout` propagates immediately so idle reader loops can wake up
    and check stop flags. Once at least one byte arrives (or when
    `allow_initial_timeout=False`), partial bytes are NEVER discarded on
    `socket.timeout`; reads are retried until `mid_frame_timeout` expires,
    after which `ConnectionError` is raised to prevent stream desync.

    Returns None on clean EOF before any bytes are read for the frame.
    Raises ConnectionError if the peer drops or stalls mid-frame.
    """
    if n == 0:
        return b""
    buf = bytearray()
    deadline: float | None = None
    while len(buf) < n:
        try:
            chunk = sock.recv(n - len(buf))
        except socket.timeout:
            if not buf and allow_initial_timeout:
                raise
            now = time.monotonic()
            if deadline is None:
                deadline = now + mid_frame_timeout
            if now >= deadline:
                raise ConnectionError(f"Timed out mid-read ({len(buf)}/{n} bytes)")
            continue
        if not chunk:
            if not buf:
                return None
            raise ConnectionError(f"Connection closed mid-read ({len(buf)}/{n} bytes)")
        buf.extend(chunk)
        deadline = None
    return bytes(buf)


def send_msg(sock: socket.socket, msg_dict: dict[str, Any], payload: bytes = b"") -> None:
    """Serialize msg_dict as UTF-8 JSON with optional binary payload and send frame."""
    header_bytes = json.dumps(msg_dict, separators=(",", ":")).encode("utf-8")
    header_len = len(header_bytes)
    total_len = 4 + header_len + len(payload)
    if total_len > MAX_MESSAGE_SIZE:
        raise ValueError(f"Message too large: {total_len} bytes")

    frame_prefix = struct.pack("!II", total_len, header_len)
    sock.sendall(frame_prefix)
    sock.sendall(header_bytes)
    if payload:
        sock.sendall(payload)


def recv_msg(sock: socket.socket) -> tuple[dict[str, Any], bytes] | None:
    """Receive one framed message and return (header_dict, payload_bytes), or None on EOF."""
    prefix = recv_exact(sock, 4, allow_initial_timeout=True)
    if prefix is None:
        return None
    (total_len,) = struct.unpack("!I", prefix)
    if total_len < 4 or total_len > MAX_MESSAGE_SIZE:
        raise ValueError(f"Invalid total_len in frame: {total_len}")

    body = recv_exact(sock, total_len, allow_initial_timeout=False)
    if body is None:
        raise ConnectionError("Connection closed before frame body arrived")

    (header_len,) = struct.unpack("!I", body[:4])
    if header_len > total_len - 4:
        raise ValueError(f"Invalid header_len in frame: {header_len} > {total_len - 4}")

    header_bytes = body[4 : 4 + header_len]
    payload = body[4 + header_len :]
    header_dict = json.loads(header_bytes.decode("utf-8"))
    if not isinstance(header_dict, dict):
        raise ValueError("Decoded JSON frame header must be an object")
    return header_dict, payload
