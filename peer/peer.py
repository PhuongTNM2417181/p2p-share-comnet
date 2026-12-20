#!/usr/bin/env python3
"""BitTorrent-inspired P2P peer (PR 5 + PR 6 + PR 7).

Features:
  - Tracker discovery (REGISTER on start, GET_PEERS every 2s, LEAVE on exit)
  - Parallel chunk downloads across all connected peers with SHA-1 verification
  - Rarest First piece selection (with random tie-break)
  - HAVE broadcast on every verified chunk
  - Real Tit-for-Tat choking/unchoking:
      * Regular unchoke top 3 interested peers every 10s (configurable via --tft-interval)
      * Optimistic unchoke 1 random choked interested peer every 30s (3 TFT cycles)
      * Can be disabled via --no-tft for debugging
  - Clear progress bar logging for live demo and analysis
"""

from __future__ import annotations

import argparse
import logging
import os
import queue
import random
import signal
import socket
import sys
import threading
import time
from typing import Any

# Allow running both `python3 peer/peer.py` and `python3 -m peer.peer`.
_ROOT_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if _ROOT_DIR not in sys.path:
    sys.path.insert(0, _ROOT_DIR)

from common.chunker import FileStorage, compute_file_sha1, load_metadata
from common.protocol import recv_msg, send_msg

TRACKER_POLL_INTERVAL = 2.0
IN_FLIGHT_TIMEOUT_SEC = 30.0
MAX_REGULAR_UNCHOKE = 3
PROGRESS_LOG_INTERVAL = 2.0
DEFAULT_TFT_INTERVAL = 10.0  # BEP 3: regular unchoke every 10s; optimistic every 30s (3 cycles)


def setup_logging(peer_id: str) -> None:
    logging.basicConfig(
        level=logging.INFO,
        format=f"%(asctime)s [%(levelname)s] [{peer_id}] %(message)s",
        datefmt="%H:%M:%S",
    )


def select_rarest_chunk(
    missing_chunks: list[int],
    in_flight_chunks: set[int] | dict[int, Any],
    peer_bitfields: dict[str, list[int]],
    target_peer_id: str,
) -> tuple[int | None, int]:
    """Select the rarest missing chunk that `target_peer_id` currently possesses.

    Rarest First (BEP 3 / Kurose & Ross Section 2.5):
      - Count how many connected peers own each candidate chunk (its `rarity`).
      - Skip chunks that we already have, chunks currently being downloaded
        (`in_flight_chunks`), and chunks `target_peer_id` does not advertise.
      - Pick the chunk with the smallest availability count (`rarity`).
      - Break ties uniformly at random so multiple leechers do not all request
        the exact same rare chunk simultaneously.

    Returns:
      (chosen_chunk_index, rarity_count) or (None, 0) if no chunk qualifies.
    """
    target_bf = peer_bitfields.get(target_peer_id)
    if not target_bf or not missing_chunks:
        return None, 0

    best_rarity: int | None = None
    candidates: list[int] = []

    for idx in missing_chunks:
        if idx in in_flight_chunks:
            continue
        if idx >= len(target_bf) or target_bf[idx] == 0:
            continue

        # Availability count across all peers we know about.
        rarity = 0
        for bf in peer_bitfields.values():
            if idx < len(bf) and bf[idx] == 1:
                rarity += 1

        if best_rarity is None or rarity < best_rarity:
            best_rarity = rarity
            candidates = [idx]
        elif rarity == best_rarity:
            candidates.append(idx)

    if not candidates or best_rarity is None:
        return None, 0

    return random.choice(candidates), best_rarity


class PeerConnection:
    """Represents one active bidirectional TCP connection to a remote peer."""

    def __init__(
        self,
        remote_id: str,
        sock: socket.socket,
        initial_choking: bool = True,
        is_canonical: bool = False,
    ) -> None:
        self.remote_id = remote_id
        self.sock = sock
        self.is_canonical = is_canonical
        self.closed = threading.Event()

        # Non-blocking outbound queues serviced by a single dedicated writer thread.
        # Control messages (HAVE, REQUEST, CHOKE, UNCHOKE, ...) always have priority
        # over queued PIECE uploads so reader/TFT/requester threads NEVER block on
        # socket writes even under tight tc bandwidth shaping.
        self.control_queue: queue.Queue[dict[str, Any]] = queue.Queue()
        self.upload_queue: queue.Queue[int] = queue.Queue()
        self.write_event = threading.Event()

        # Choking state from OUR perspective toward the remote peer.
        self.am_choking: bool = initial_choking
        self.peer_interested: bool = False

        # Choking state from the REMOTE peer's perspective toward US.
        self.peer_choking: bool = True
        self.am_interested: bool = False

        # Byte counters used by Tit-for-Tat to rank peers during each cycle.
        self.bytes_downloaded_window: int = 0
        self.bytes_uploaded_window: int = 0

        # Current in-flight chunk requested from this peer (at most 1 pipelined request).
        self.pending_chunk: int | None = None
        self.pending_rarity: int = 0
        self.pending_since: float = 0.0
        self.request_event = threading.Event()

    def enqueue_control(self, msg_dict: dict[str, Any]) -> bool:
        """Enqueue a control message without blocking the caller."""
        if self.closed.is_set():
            return False
        self.control_queue.put(msg_dict)
        self.write_event.set()
        return True

    def enqueue_upload(self, chunk_index: int) -> bool:
        """Enqueue a chunk index for PIECE upload without blocking the caller."""
        if self.closed.is_set():
            return False
        self.upload_queue.put(chunk_index)
        self.write_event.set()
        return True

    def close(self) -> None:
        if not self.closed.is_set():
            self.closed.set()
            self.write_event.set()
            self.request_event.set()
            try:
                self.sock.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass
            try:
                self.sock.close()
            except OSError:
                pass


class Peer:
    """Full P2P peer supporting parallel downloads, Rarest First, and Tit-for-Tat."""

    def __init__(
        self,
        peer_id: str,
        ip: str,
        port: int,
        tracker_ip: str,
        tracker_port: int,
        meta_path: str,
        output_path: str,
        is_seeder: bool = False,
        exit_on_done: bool = False,
        done_file: str | None = None,
        enable_tft: bool = True,
        tft_interval: float = DEFAULT_TFT_INTERVAL,
    ) -> None:
        self.peer_id = peer_id
        self.ip = ip
        self.port = port
        self.tracker_ip = tracker_ip
        self.tracker_port = tracker_port
        self.is_seeder = is_seeder
        self.exit_on_done = exit_on_done
        self.done_file = done_file
        self.enable_tft = enable_tft
        self.tft_interval = max(0.5, float(tft_interval))

        self.meta = load_metadata(meta_path)
        self.storage = FileStorage(output_path, self.meta, is_seeder=is_seeder)
        self.num_chunks = self.storage.num_chunks
        self.output_path = output_path

        self._lock = threading.Lock()
        self.connections: dict[str, PeerConnection] = {}
        self.peer_bitfields: dict[str, list[int]] = {}
        # Map chunk_index -> (remote_peer_id, request_timestamp)
        self.in_flight: dict[int, tuple[str, float]] = {}
        self.optimistic_peer_id: str | None = None

        self._stop_event = threading.Event()
        self._done_event = threading.Event()
        self.start_time = time.monotonic()
        self.total_downloaded_bytes = 0
        self.last_progress_bytes = 0
        self.last_progress_time = self.start_time
        self.download_elapsed: float | None = None

        if is_seeder or self.storage.is_complete():
            self._done_event.set()
            self.download_elapsed = 0.0

    # ------------------------------------------------------------------
    # Tracker communication
    # ------------------------------------------------------------------
    def _tracker_rpc(self, payload: dict[str, Any]) -> dict[str, Any] | None:
        try:
            with socket.create_connection((self.tracker_ip, self.tracker_port), timeout=5.0) as sock:
                send_msg(sock, payload)
                resp = recv_msg(sock)
                if resp is None:
                    return None
                return resp[0]
        except OSError as exc:
            logging.warning("Tracker request %s failed: %s", payload.get("type"), exc)
            return None

    def register_with_tracker(self) -> list[dict[str, Any]]:
        resp = self._tracker_rpc(
            {"type": "REGISTER", "peer_id": self.peer_id, "ip": self.ip, "port": self.port}
        )
        if resp and resp.get("type") == "PEERS":
            return list(resp.get("peers", []))
        return []

    def leave_tracker(self) -> None:
        self._tracker_rpc({"type": "LEAVE", "peer_id": self.peer_id})

    def _tracker_poll_loop(self) -> None:
        while not self._stop_event.wait(TRACKER_POLL_INTERVAL):
            resp = self._tracker_rpc({"type": "GET_PEERS", "peer_id": self.peer_id})
            if not resp or resp.get("type") != "PEERS":
                continue
            for peer_info in resp.get("peers", []):
                rid = peer_info.get("peer_id")
                rip = peer_info.get("ip")
                rport = peer_info.get("port")
                if not rid or rid == self.peer_id or not rip or not isinstance(rport, int):
                    continue
                with self._lock:
                    already_connected = rid in self.connections
                if not already_connected:
                    # Initiate outbound connection from the lexicographically smaller ID
                    # when possible, but allow connecting if the other side isn't connected.
                    threading.Thread(
                        target=self._connect_to_peer, args=(rid, rip, rport), daemon=True
                    ).start()

    # ------------------------------------------------------------------
    # Connection setup & handshake
    # ------------------------------------------------------------------
    def _server_loop(self) -> None:
        srv = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        srv.bind((self.ip, self.port))
        srv.listen(64)
        srv.settimeout(0.5)
        logging.info(
            "Peer server listening on %s:%d (seeder=%s, tft=%s, chunks=%d)",
            self.ip,
            self.port,
            self.is_seeder,
            self.enable_tft,
            self.num_chunks,
        )
        try:
            while not self._stop_event.is_set():
                try:
                    sock, addr = srv.accept()
                except socket.timeout:
                    continue
                except OSError:
                    break
                threading.Thread(
                    target=self._setup_connection, args=(sock, None, addr, False), daemon=True
                ).start()
        finally:
            try:
                srv.close()
            except OSError:
                pass

    def _connect_to_peer(self, remote_id: str, remote_ip: str, remote_port: int) -> None:
        if self._stop_event.is_set():
            return
        with self._lock:
            if remote_id in self.connections:
                return
        try:
            sock = socket.create_connection((remote_ip, remote_port), timeout=5.0)
        except OSError as exc:
            logging.debug("Could not connect to %s (%s:%d): %s", remote_id, remote_ip, remote_port, exc)
            return
        self._setup_connection(sock, remote_id, (remote_ip, remote_port), True)

    def _setup_connection(
        self,
        sock: socket.socket,
        expected_remote_id: str | None,
        addr: tuple[str, int],
        is_outbound: bool,
    ) -> None:
        try:
            sock.settimeout(10.0)
            # Exchange HANDSHAKE first.
            send_msg(sock, {"type": "HANDSHAKE", "peer_id": self.peer_id, "num_chunks": self.num_chunks})
            hs_frame = recv_msg(sock)
            if hs_frame is None:
                sock.close()
                return
            hs_msg, _ = hs_frame
            if hs_msg.get("type") != "HANDSHAKE":
                sock.close()
                return
            remote_id = str(hs_msg.get("peer_id", ""))
            if not remote_id or remote_id == self.peer_id:
                sock.close()
                return
            if expected_remote_id and remote_id != expected_remote_id:
                logging.warning("Expected peer %s but got %s from %s", expected_remote_id, remote_id, addr)
                sock.close()
                return
            remote_chunks = hs_msg.get("num_chunks")
            if remote_chunks != self.num_chunks:
                logging.warning(
                    "Peer %s chunk count mismatch (got %s, expected %d); closing.",
                    remote_id,
                    remote_chunks,
                    self.num_chunks,
                )
                sock.close()
                return

            # Deterministic tie-breaking for simultaneous connects:
            # keep the single socket initiated by the lexicographically smaller peer_id.
            is_canonical = (is_outbound and self.peer_id < remote_id) or (
                not is_outbound and self.peer_id > remote_id
            )
            initial_choking = self.enable_tft
            conn = PeerConnection(
                remote_id,
                sock,
                initial_choking=initial_choking,
                is_canonical=is_canonical,
            )
            replaced_conn: PeerConnection | None = None
            with self._lock:
                existing = self.connections.get(remote_id)
                if existing is not None:
                    if existing.is_canonical or not conn.is_canonical:
                        sock.close()
                        return
                    replaced_conn = existing
                self.connections[remote_id] = conn
                self.peer_bitfields.setdefault(remote_id, [0] * self.num_chunks)

            if replaced_conn is not None:
                logging.debug("Replacing non-canonical connection to %s with canonical one.", remote_id)
                replaced_conn.close()

            # Short read timeout allows clean shutdown checks; common.protocol
            # safely retries timeouts once a frame has started arriving.
            sock.settimeout(1.0)
            logging.info("Connected to peer %s (%s:%d)", remote_id, addr[0], addr[1])

            # Immediately announce our BITFIELD.
            conn.enqueue_control({"type": "BITFIELD", "bitfield": self.storage.get_bitfield()})
            if not self.enable_tft:
                conn.am_choking = False
                conn.enqueue_control({"type": "UNCHOKE"})

            # Start single dedicated writer, download requester, and reader loops for this peer.
            writer = threading.Thread(target=self._writer_loop, args=(conn,), daemon=True)
            requester = threading.Thread(target=self._download_worker_loop, args=(conn,), daemon=True)
            writer.start()
            requester.start()
            self._read_loop(conn)
        except (OSError, ValueError, ConnectionError) as exc:
            logging.debug("Connection setup failed with %s: %s", addr, exc)
            try:
                sock.close()
            except OSError:
                pass

    def _cleanup_connection(self, conn: PeerConnection) -> None:
        conn.close()
        with self._lock:
            current = self.connections.get(conn.remote_id)
            if current is conn:
                del self.connections[conn.remote_id]
                self.peer_bitfields.pop(conn.remote_id, None)
                if self.optimistic_peer_id == conn.remote_id:
                    self.optimistic_peer_id = None
            # Release any chunk that was in-flight on this dropped connection.
            if conn.pending_chunk is not None:
                entry = self.in_flight.get(conn.pending_chunk)
                if entry and entry[0] == conn.remote_id:
                    del self.in_flight[conn.pending_chunk]
                conn.pending_chunk = None
        logging.debug("Disconnected from %s", conn.remote_id)

    # ------------------------------------------------------------------
    # Per-peer reader, writer, and downloader loops
    # ------------------------------------------------------------------
    def _update_interest(self, conn: PeerConnection) -> None:
        if self.storage.is_complete():
            if conn.am_interested:
                conn.am_interested = False
                conn.enqueue_control({"type": "NOT_INTERESTED"})
            return

        with self._lock:
            remote_bf = self.peer_bitfields.get(conn.remote_id, [])
        missing = self.storage.missing_chunks()
        want = any(idx < len(remote_bf) and remote_bf[idx] == 1 for idx in missing)
        if want and not conn.am_interested:
            conn.am_interested = True
            conn.enqueue_control({"type": "INTERESTED"})
        elif not want and conn.am_interested:
            conn.am_interested = False
            conn.enqueue_control({"type": "NOT_INTERESTED"})

    def _read_loop(self, conn: PeerConnection) -> None:
        try:
            while not self._stop_event.is_set() and not conn.closed.is_set():
                try:
                    frame = recv_msg(conn.sock)
                except socket.timeout:
                    continue
                if frame is None:
                    break
                msg, payload = frame
                mtype = msg.get("type")

                if mtype == "BITFIELD":
                    bf = msg.get("bitfield", [])
                    with self._lock:
                        self.peer_bitfields[conn.remote_id] = [1 if x else 0 for x in bf]
                    self._update_interest(conn)
                    conn.request_event.set()

                elif mtype == "HAVE":
                    idx = msg.get("index")
                    if isinstance(idx, int) and 0 <= idx < self.num_chunks:
                        with self._lock:
                            bf = self.peer_bitfields.setdefault(conn.remote_id, [0] * self.num_chunks)
                            if idx < len(bf):
                                bf[idx] = 1
                        self._update_interest(conn)
                        conn.request_event.set()

                elif mtype == "INTERESTED":
                    immediate_unchoke = False
                    with self._lock:
                        conn.peer_interested = True
                        if self.enable_tft and conn.am_choking:
                            unchoked_count = sum(
                                1
                                for c in self.connections.values()
                                if not c.am_choking and not c.closed.is_set()
                            )
                            if unchoked_count < MAX_REGULAR_UNCHOKE:
                                conn.am_choking = False
                                immediate_unchoke = True
                    if immediate_unchoke:
                        # Fill free upload slots immediately (BEP 3 compliant) instead
                        # of stalling newly joined peers until the next 10s TFT tick.
                        conn.enqueue_control({"type": "UNCHOKE"})

                elif mtype == "NOT_INTERESTED":
                    immediate_choke = False
                    with self._lock:
                        conn.peer_interested = False
                        if self.enable_tft and not conn.am_choking:
                            conn.am_choking = True
                            immediate_choke = True
                            if self.optimistic_peer_id == conn.remote_id:
                                self.optimistic_peer_id = None
                    if immediate_choke:
                        conn.enqueue_control({"type": "CHOKE"})

                elif mtype == "UNCHOKE":
                    with self._lock:
                        conn.peer_choking = False
                    conn.request_event.set()

                elif mtype == "CHOKE":
                    with self._lock:
                        conn.peer_choking = True
                        if conn.pending_chunk is not None:
                            entry = self.in_flight.get(conn.pending_chunk)
                            if entry and entry[0] == conn.remote_id:
                                del self.in_flight[conn.pending_chunk]
                            conn.pending_chunk = None

                elif mtype == "REQUEST":
                    idx = msg.get("index")
                    if not isinstance(idx, int):
                        continue
                    with self._lock:
                        allowed = (not self.enable_tft) or (not conn.am_choking)
                    if not allowed:
                        # Enforce choking strictly under Tit-for-Tat.
                        conn.enqueue_control({"type": "CHOKE"})
                    else:
                        conn.enqueue_upload(idx)

                elif mtype == "PIECE":
                    idx = msg.get("index")
                    if isinstance(idx, int):
                        self._handle_piece(conn, idx, payload)
        except (OSError, ValueError, ConnectionError) as exc:
            logging.debug("Read loop ended for %s: %s", conn.remote_id, exc)
        finally:
            self._cleanup_connection(conn)

    def _writer_loop(self, conn: PeerConnection) -> None:
        """Single outbound writer thread per peer (control priority over PIECE data)."""
        while not self._stop_event.is_set() and not conn.closed.is_set():
            did_work = False

            # Always drain control messages first so HAVE/REQUEST/CHOKE/UNCHOKE
            # are never delayed behind large chunk uploads.
            while not conn.closed.is_set():
                try:
                    msg = conn.control_queue.get_nowait()
                except queue.Empty:
                    break
                did_work = True
                try:
                    send_msg(conn.sock, msg)
                except OSError:
                    conn.close()
                    return

            if conn.closed.is_set():
                break

            # Send at most one queued PIECE before re-checking control_queue priority.
            try:
                idx = conn.upload_queue.get_nowait()
            except queue.Empty:
                idx = None

            if idx is not None:
                did_work = True
                with self._lock:
                    still_allowed = (not self.enable_tft) or (not conn.am_choking)
                if still_allowed:
                    data = self.storage.read_chunk(idx)
                    if data is not None:
                        try:
                            send_msg(conn.sock, {"type": "PIECE", "index": idx}, payload=data)
                        except OSError:
                            conn.close()
                            return
                        with self._lock:
                            conn.bytes_uploaded_window += len(data)

            if not did_work:
                conn.write_event.wait(timeout=0.2)
                conn.write_event.clear()

    def _handle_piece(self, conn: PeerConnection, idx: int, payload: bytes) -> None:
        rarity = 0
        with self._lock:
            if conn.pending_chunk == idx:
                rarity = conn.pending_rarity
                conn.pending_chunk = None
            conn.bytes_downloaded_window += len(payload)

        already_have = self.storage.has_chunk(idx)
        verified = False
        if not already_have:
            verified = self.storage.write_chunk(idx, payload)
            if not verified:
                logging.warning("SHA-1 verification failed for chunk #%d from %s", idx, conn.remote_id)

        with self._lock:
            entry = self.in_flight.get(idx)
            if entry and entry[0] == conn.remote_id:
                del self.in_flight[idx]
            if verified:
                self.total_downloaded_bytes += len(payload)

        if verified:
            done_count = self.storage.completed_count()
            logging.info(
                "Got chunk #%d (rarity=%d) from %s [%d/%d]",
                idx,
                rarity,
                conn.remote_id,
                done_count,
                self.num_chunks,
            )
            self._broadcast_have(idx)
            if self.storage.is_complete():
                self._on_download_complete()
            else:
                self._update_interest_all()

        # Immediately wake the worker thread to pick the next rarest chunk.
        conn.request_event.set()

    def _broadcast_have(self, idx: int) -> None:
        with self._lock:
            conns = list(self.connections.values())
        msg = {"type": "HAVE", "index": idx}
        for c in conns:
            c.enqueue_control(msg)

    def _update_interest_all(self) -> None:
        with self._lock:
            conns = list(self.connections.values())
        for c in conns:
            self._update_interest(c)

    def _release_timed_out_in_flight(self, now: float) -> None:
        with self._lock:
            expired = [idx for idx, (_, ts) in self.in_flight.items() if now - ts > IN_FLIGHT_TIMEOUT_SEC]
            for idx in expired:
                owner_id, _ = self.in_flight.pop(idx)
                owner = self.connections.get(owner_id)
                if owner and owner.pending_chunk == idx:
                    owner.pending_chunk = None
                    owner.request_event.set()

    def _download_worker_loop(self, conn: PeerConnection) -> None:
        while not self._stop_event.is_set() and not conn.closed.is_set():
            if self.storage.is_complete():
                break

            now = time.monotonic()
            self._release_timed_out_in_flight(now)

            with self._lock:
                can_request = (
                    not conn.peer_choking
                    and conn.pending_chunk is None
                )
            if not can_request:
                conn.request_event.wait(timeout=0.3)
                conn.request_event.clear()
                continue

            missing = self.storage.missing_chunks()
            if not missing:
                break

            with self._lock:
                chosen, rarity = select_rarest_chunk(
                    missing,
                    self.in_flight,
                    self.peer_bitfields,
                    conn.remote_id,
                )
                if chosen is not None:
                    self.in_flight[chosen] = (conn.remote_id, now)
                    conn.pending_chunk = chosen
                    conn.pending_rarity = rarity
                    conn.pending_since = now

            if chosen is None:
                conn.request_event.wait(timeout=0.25)
                conn.request_event.clear()
                continue

            if not conn.enqueue_control({"type": "REQUEST", "index": chosen}):
                break

            # Wait until PIECE arrives, CHOKE occurs, or timeout expires.
            conn.request_event.wait(timeout=1.0)
            conn.request_event.clear()

    # ------------------------------------------------------------------
    # Tit-for-Tat choking / unchoking loop (BEP 3)
    # ------------------------------------------------------------------
    def _tft_loop(self) -> None:
        """Run regular unchoke every `tft_interval` (10s) and optimistic every 3 cycles (30s).

        Rules:
          - Regular unchoke: pick up to 3 INTERESTED peers.
            * As a leecher, rank by bytes downloaded from each peer during the last
              window (tit-for-tat reciprocity).
            * As a seeder (nothing left to download), rank fairly by recent upload
              contribution or random shuffle so every leecher gets seeded.
          - Optimistic unchoke: every 3rd cycle (30s), randomly pick 1 choked
            INTERESTED peer so newly joined peers can bootstrap and discover faster paths.
        """
        if not self.enable_tft:
            logging.info("[TFT] Disabled via --no-tft (all peers stay unchoked).")
            return

        # Perform one quick initial unchoke so newly connected peers do not wait 10s
        # before the first chunk can start flowing.
        self._stop_event.wait(0.8)
        cycle = 0
        while not self._stop_event.is_set():
            cycle += 1
            do_optimistic = (cycle == 1) or ((cycle - 1) % 3 == 0)
            self._run_tft_cycle(do_optimistic=do_optimistic)
            self._stop_event.wait(self.tft_interval)

    def _run_tft_cycle(self, do_optimistic: bool) -> None:
        with self._lock:
            conns = list(self.connections.values())
            interested = [c for c in conns if c.peer_interested and not c.closed.is_set()]

            if self.storage.is_complete():
                # Seeder: shuffle so all leechers receive fair upload opportunities.
                random.shuffle(interested)
                ranked = interested
            else:
                # Leecher: reward peers that uploaded the most bytes to us last window.
                ranked = sorted(
                    interested,
                    key=lambda c: (c.bytes_downloaded_window, random.random()),
                    reverse=True,
                )

            regular_set = {c.remote_id for c in ranked[:MAX_REGULAR_UNCHOKE]}

            # Reset per-window counters after ranking.
            for c in conns:
                c.bytes_downloaded_window = 0
                c.bytes_uploaded_window = 0

            # Optimistic unchoke every 3rd cycle (30s with default 10s interval).
            if do_optimistic:
                choked_interested = [c.remote_id for c in interested if c.remote_id not in regular_set]
                self.optimistic_peer_id = random.choice(choked_interested) if choked_interested else None
            elif self.optimistic_peer_id in regular_set:
                self.optimistic_peer_id = None
            elif self.optimistic_peer_id not in {c.remote_id for c in interested}:
                self.optimistic_peer_id = None

            unchoked_ids = set(regular_set)
            if self.optimistic_peer_id:
                unchoked_ids.add(self.optimistic_peer_id)

            to_unchoke: list[PeerConnection] = []
            to_choke: list[PeerConnection] = []
            for c in conns:
                should_choke = c.remote_id not in unchoked_ids
                if c.am_choking and not should_choke:
                    c.am_choking = False
                    to_unchoke.append(c)
                elif not c.am_choking and should_choke:
                    c.am_choking = True
                    to_choke.append(c)

            opt_display = [self.optimistic_peer_id] if self.optimistic_peer_id else []
            reg_display = sorted(regular_set)

        for c in to_unchoke:
            c.enqueue_control({"type": "UNCHOKE"})
        for c in to_choke:
            c.enqueue_control({"type": "CHOKE"})

        if conns:
            logging.info("[TFT] Regular unchoked: %s, Optimistic: %s", reg_display, opt_display)

    # ------------------------------------------------------------------
    # Progress logging & completion
    # ------------------------------------------------------------------
    def _progress_loop(self) -> None:
        if self.is_seeder:
            return
        while not self._stop_event.wait(PROGRESS_LOG_INTERVAL):
            if self._done_event.is_set():
                break
            now = time.monotonic()
            done = self.storage.completed_count()
            pct = (done / self.num_chunks * 100.0) if self.num_chunks else 100.0
            bar_len = 20
            filled = int(round(bar_len * done / self.num_chunks)) if self.num_chunks else bar_len
            bar = "#" * filled + "-" * (bar_len - filled)
            with self._lock:
                total_bytes = self.total_downloaded_bytes
                active_peers = len(self.connections)
            dt = max(1e-6, now - self.last_progress_time)
            rate_mbps = (total_bytes - self.last_progress_bytes) * 8.0 / (dt * 1_000_000.0)
            self.last_progress_bytes = total_bytes
            self.last_progress_time = now
            logging.info(
                "[%s] %d/%d chunks (%.1f%%) | rate: %.2f Mbps | peers: %d",
                bar,
                done,
                self.num_chunks,
                pct,
                rate_mbps,
                active_peers,
            )

    def _on_download_complete(self) -> None:
        if self._done_event.is_set():
            return
        self._done_event.set()
        elapsed = time.monotonic() - self.start_time
        self.download_elapsed = elapsed
        digest = compute_file_sha1(self.output_path)
        bar = "#" * 20
        logging.info(
            "[%s] %d/%d chunks (100.0%%) | COMPLETED in %.3fs | SHA-1: %s",
            bar,
            self.num_chunks,
            self.num_chunks,
            elapsed,
            digest,
        )
        print(f"DONE peer={self.peer_id} elapsed={elapsed:.3f}s sha1={digest}", flush=True)

        if self.done_file:
            done_dir = os.path.dirname(os.path.abspath(self.done_file))
            if done_dir:
                os.makedirs(done_dir, exist_ok=True)
            with open(self.done_file, "w", encoding="utf-8") as f:
                f.write(f"peer={self.peer_id} elapsed={elapsed:.3f} sha1={digest}\n")

        self._update_interest_all()
        if self.exit_on_done:
            self._stop_event.set()

    # ------------------------------------------------------------------
    # Main lifecycle
    # ------------------------------------------------------------------
    def run(self) -> None:
        def _on_signal(signum: int, _frame: object) -> None:
            logging.info("Received signal %d, stopping peer.", signum)
            self._stop_event.set()

        signal.signal(signal.SIGINT, _on_signal)
        if hasattr(signal, "SIGTERM"):
            signal.signal(signal.SIGTERM, _on_signal)

        server_thread = threading.Thread(target=self._server_loop, daemon=True)
        server_thread.start()

        # Brief wait so listening socket is bound before peers connect.
        time.sleep(0.15)

        initial_peers = self.register_with_tracker()
        for peer_info in initial_peers:
            rid = peer_info.get("peer_id")
            rip = peer_info.get("ip")
            rport = peer_info.get("port")
            if rid and rid != self.peer_id and rip and isinstance(rport, int):
                threading.Thread(
                    target=self._connect_to_peer, args=(rid, rip, rport), daemon=True
                ).start()

        poll_thread = threading.Thread(target=self._tracker_poll_loop, daemon=True)
        tft_thread = threading.Thread(target=self._tft_loop, daemon=True)
        progress_thread = threading.Thread(target=self._progress_loop, daemon=True)
        poll_thread.start()
        tft_thread.start()
        progress_thread.start()

        try:
            while not self._stop_event.is_set():
                time.sleep(0.25)
        finally:
            self._stop_event.set()
            with self._lock:
                conns = list(self.connections.values())
            for c in conns:
                c.close()
            self.leave_tracker()
            server_thread.join(timeout=1.0)
            logging.info("Peer %s exited cleanly.", self.peer_id)


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="BitTorrent-inspired P2P peer")
    parser.add_argument("--id", required=True, help="Unique peer ID (e.g. seed, p1)")
    parser.add_argument("--ip", required=True, help="Local IP to bind")
    parser.add_argument("--port", type=int, required=True, help="Local TCP port to listen on")
    parser.add_argument("--tracker-ip", required=True, help="Tracker IP address")
    parser.add_argument("--tracker-port", type=int, default=5000, help="Tracker TCP port")
    parser.add_argument("--meta", required=True, help="Path to .meta JSON file")
    parser.add_argument("--output", required=True, help="File path (existing file for --seeder, destination for leecher)")
    parser.add_argument("--seeder", action="store_true", help="Run as initial seeder with complete file")
    parser.add_argument("--exit-on-done", action="store_true", help="Exit immediately after finishing download")
    parser.add_argument("--done-file", default=None, help="Write completion marker file while continuing to seed")
    parser.add_argument("--no-tft", action="store_true", help="Disable Tit-for-Tat (keep all peers unchoked)")
    parser.add_argument(
        "--tft-interval",
        type=float,
        default=DEFAULT_TFT_INTERVAL,
        help="Seconds between regular Tit-for-Tat unchoke cycles (default: 10.0)",
    )
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    setup_logging(args.id)
    peer = Peer(
        peer_id=args.id,
        ip=args.ip,
        port=args.port,
        tracker_ip=args.tracker_ip,
        tracker_port=args.tracker_port,
        meta_path=args.meta,
        output_path=args.output,
        is_seeder=args.seeder,
        exit_on_done=args.exit_on_done,
        done_file=args.done_file,
        enable_tft=not args.no_tft,
        tft_interval=args.tft_interval,
    )
    peer.run()


if __name__ == "__main__":
    main()
