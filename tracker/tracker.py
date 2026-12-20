#!/usr/bin/env python3
"""Multi-threaded P2P Tracker server.

Maintains an in-memory dictionary of active peers:
  peers[peer_id] = (ip, port, last_seen)

Handles JSON/length-prefixed requests defined in PROTOCOL.md section 3:
  REGISTER, GET_PEERS, HEARTBEAT, LEAVE
"""

from __future__ import annotations

import argparse
import logging
import os
import signal
import socket
import sys
import threading
import time
from typing import Any

# Allow running both `python3 tracker/tracker.py` and `python3 -m tracker.tracker`.
_ROOT_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if _ROOT_DIR not in sys.path:
    sys.path.insert(0, _ROOT_DIR)

from common.protocol import recv_msg, send_msg

PEER_TTL_SEC = 60.0


def setup_logging() -> None:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s [%(levelname)s] [tracker] %(message)s",
        datefmt="%H:%M:%S",
    )


class Tracker:
    """Thread-safe peer registry with TCP request handler."""

    def __init__(self, host: str, port: int, peer_ttl: float = PEER_TTL_SEC) -> None:
        self.host = host
        self.port = port
        self.peer_ttl = peer_ttl
        self._peers: dict[str, tuple[str, int, float]] = {}
        self._lock = threading.Lock()
        self._stop_event = threading.Event()

    def _prune_stale_locked(self, now: float) -> None:
        stale = [pid for pid, (_, _, last_seen) in self._peers.items() if now - last_seen > self.peer_ttl]
        for pid in stale:
            del self._peers[pid]
            logging.info("Pruned stale peer: %s", pid)

    def _peer_list_locked(self, exclude_id: str) -> list[dict[str, Any]]:
        result: list[dict[str, Any]] = []
        for pid, (ip, port, _) in self._peers.items():
            if pid != exclude_id:
                result.append({"peer_id": pid, "ip": ip, "port": port})
        return result

    def handle_request(self, msg: dict[str, Any]) -> dict[str, Any]:
        req_type = msg.get("type")
        peer_id = msg.get("peer_id")
        now = time.time()

        if not peer_id or not isinstance(peer_id, str):
            return {"type": "ERROR", "message": "Missing or invalid peer_id"}

        with self._lock:
            self._prune_stale_locked(now)

            if req_type == "REGISTER":
                ip = msg.get("ip")
                port = msg.get("port")
                if not ip or isinstance(port, bool) or not isinstance(port, int) or not (1 <= port <= 65535):
                    return {"type": "ERROR", "message": "REGISTER requires ip and valid integer port (1-65535)"}
                self._peers[peer_id] = (str(ip), port, now)
                others = self._peer_list_locked(peer_id)
                logging.info(
                    "REGISTER %s (%s:%d) | active=%d | returned=%d peers",
                    peer_id,
                    ip,
                    port,
                    len(self._peers),
                    len(others),
                )
                return {"type": "PEERS", "peers": others}

            if req_type == "GET_PEERS":
                if peer_id in self._peers:
                    ip, port, _ = self._peers[peer_id]
                    self._peers[peer_id] = (ip, port, now)
                others = self._peer_list_locked(peer_id)
                logging.info("GET_PEERS from %s | returned=%d peers", peer_id, len(others))
                return {"type": "PEERS", "peers": others}

            if req_type == "HEARTBEAT":
                if peer_id in self._peers:
                    ip, port, _ = self._peers[peer_id]
                    self._peers[peer_id] = (ip, port, now)
                    logging.debug("HEARTBEAT from %s", peer_id)
                return {"type": "OK", "status": "ok"}

            if req_type == "LEAVE":
                removed = self._peers.pop(peer_id, None)
                logging.info("LEAVE %s (was_present=%s) | active=%d", peer_id, removed is not None, len(self._peers))
                return {"type": "OK", "status": "ok"}

            return {"type": "ERROR", "message": f"Unknown request type: {req_type}"}

    def _handle_client(self, conn: socket.socket, addr: tuple[str, int]) -> None:
        try:
            conn.settimeout(5.0)
            received = recv_msg(conn)
            if received is None:
                return
            msg, _ = received
            response = self.handle_request(msg)
            send_msg(conn, response)
        except (OSError, ValueError, ConnectionError) as exc:
            logging.warning("Client error from %s:%d: %s", addr[0], addr[1], exc)
        finally:
            try:
                conn.close()
            except OSError:
                pass

    def stop(self) -> None:
        self._stop_event.set()

    def serve_forever(self) -> None:
        def _on_signal(signum: int, _frame: object) -> None:
            logging.info("Received signal %d, shutting down tracker.", signum)
            self._stop_event.set()

        signal.signal(signal.SIGINT, _on_signal)
        if hasattr(signal, "SIGTERM"):
            signal.signal(signal.SIGTERM, _on_signal)

        server_sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        server_sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        server_sock.bind((self.host, self.port))
        server_sock.listen(64)
        server_sock.settimeout(0.5)

        logging.info("Tracker listening on %s:%d", self.host, self.port)
        try:
            while not self._stop_event.is_set():
                try:
                    conn, addr = server_sock.accept()
                except socket.timeout:
                    continue
                except OSError:
                    break
                t = threading.Thread(target=self._handle_client, args=(conn, addr), daemon=True)
                t.start()
        finally:
            try:
                server_sock.close()
            except OSError:
                pass
            logging.info("Tracker stopped.")


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Simple P2P Tracker server")
    parser.add_argument("--host", default="10.0.0.10", help="Bind IP address")
    parser.add_argument("--port", type=int, default=5000, help="Bind TCP port")
    return parser.parse_args()


def main() -> None:
    setup_logging()
    args = parse_args()
    tracker = Tracker(args.host, args.port)
    tracker.serve_forever()


if __name__ == "__main__":
    main()
