#!/usr/bin/env python3
"""Multi-threaded Client-Server baseline file server.

Protocol (PROTOCOL.md section 5):
  1. Send 8-byte unsigned big-endian file size (!Q).
  2. Stream raw file bytes in 64 KB blocks.
"""

from __future__ import annotations

import argparse
import logging
import os
import signal
import socket
import struct
import threading

BUFFER_SIZE = 65536


def setup_logging() -> None:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s [%(levelname)s] %(message)s",
        datefmt="%H:%M:%S",
    )


def handle_client(conn: socket.socket, addr: tuple[str, int], file_path: str, file_size: int) -> None:
    """Serve the complete file to a single connected client."""
    logging.info("Client connected: %s:%d", addr[0], addr[1])
    sent = 0
    try:
        conn.sendall(struct.pack("!Q", file_size))
        with open(file_path, "rb") as f:
            while True:
                chunk = f.read(BUFFER_SIZE)
                if not chunk:
                    break
                conn.sendall(chunk)
                sent += len(chunk)
        logging.info("Finished sending %d bytes to %s:%d", sent, addr[0], addr[1])
    except OSError as exc:
        logging.warning("Connection error with %s:%d: %s", addr[0], addr[1], exc)
    finally:
        try:
            conn.close()
        except OSError:
            pass


def run_server(host: str, port: int, file_path: str) -> None:
    if not os.path.isfile(file_path):
        raise FileNotFoundError(f"File not found: {file_path}")
    file_size = os.path.getsize(file_path)

    stop_event = threading.Event()

    def _on_signal(signum: int, _frame: object) -> None:
        logging.info("Received signal %d, shutting down CS server.", signum)
        stop_event.set()

    signal.signal(signal.SIGINT, _on_signal)
    if hasattr(signal, "SIGTERM"):
        signal.signal(signal.SIGTERM, _on_signal)

    server_sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    server_sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    server_sock.bind((host, port))
    server_sock.listen(64)
    server_sock.settimeout(0.5)

    logging.info("CS server listening on %s:%d serving %s (%d bytes)", host, port, file_path, file_size)

    workers: list[threading.Thread] = []
    try:
        while not stop_event.is_set():
            try:
                conn, addr = server_sock.accept()
            except socket.timeout:
                continue
            except OSError:
                break
            t = threading.Thread(target=handle_client, args=(conn, addr, file_path, file_size), daemon=True)
            t.start()
            workers.append(t)
    finally:
        try:
            server_sock.close()
        except OSError:
            pass
        for t in workers:
            t.join(timeout=1.0)
        logging.info("CS server stopped.")


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Baseline Client-Server file server")
    parser.add_argument("--host", default="10.0.0.1", help="Bind IP address")
    parser.add_argument("--port", type=int, default=5001, help="Bind TCP port")
    parser.add_argument("--file", required=True, help="Path to file to serve")
    return parser.parse_args()


def main() -> None:
    setup_logging()
    args = parse_args()
    run_server(args.host, args.port, args.file)


if __name__ == "__main__":
    main()
