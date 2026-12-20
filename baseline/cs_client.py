#!/usr/bin/env python3
"""Baseline Client-Server file downloader.

Connects to cs_server.py, reads 8-byte file size (!Q), streams payload to
--output, and reports elapsed wall-clock time plus SHA-1 digest.
"""

from __future__ import annotations

import argparse
import hashlib
import logging
import os
import socket
import struct
import time

BUFFER_SIZE = 65536


def setup_logging() -> None:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s [%(levelname)s] %(message)s",
        datefmt="%H:%M:%S",
    )


def recv_exact(sock: socket.socket, n: int) -> bytes:
    """Read exactly n bytes from a TCP socket or raise ConnectionError on EOF."""
    buf = bytearray()
    while len(buf) < n:
        chunk = sock.recv(n - len(buf))
        if not chunk:
            raise ConnectionError(f"Unexpected EOF after {len(buf)}/{n} bytes")
        buf.extend(chunk)
    return bytes(buf)


def download_file(host: str, port: int, output_path: str) -> tuple[float, str, int]:
    """Download file from cs_server and return (elapsed_sec, sha1_hex, file_size)."""
    out_dir = os.path.dirname(os.path.abspath(output_path))
    if out_dir:
        os.makedirs(out_dir, exist_ok=True)

    sha1 = hashlib.sha1()
    start = time.monotonic()

    with socket.create_connection((host, port), timeout=60.0) as sock:
        header = recv_exact(sock, 8)
        (file_size,) = struct.unpack("!Q", header)
        received = 0
        with open(output_path, "wb") as f:
            while received < file_size:
                to_read = min(BUFFER_SIZE, file_size - received)
                chunk = sock.recv(to_read)
                if not chunk:
                    raise ConnectionError(f"Unexpected EOF at {received}/{file_size} bytes")
                f.write(chunk)
                sha1.update(chunk)
                received += len(chunk)

    elapsed = time.monotonic() - start
    digest = sha1.hexdigest()
    logging.info("Downloaded %d bytes in %.3fs | SHA-1: %s", received, elapsed, digest)
    print(f"elapsed={elapsed:.3f}s sha1={digest} size={received}")
    return elapsed, digest, received


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Baseline Client-Server file client")
    parser.add_argument("--host", required=True, help="CS server IP address")
    parser.add_argument("--port", type=int, default=5001, help="CS server TCP port")
    parser.add_argument("--output", required=True, help="Output file path")
    return parser.parse_args()


def main() -> None:
    setup_logging()
    args = parse_args()
    download_file(args.host, args.port, args.output)


if __name__ == "__main__":
    main()
