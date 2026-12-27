#!/usr/bin/env python3
"""Live Web Visualizer & Trace Recorder for p2p-share.

Zero-invasive: runs the real tracker.py and peer.py processes (either inside
Linux network namespaces with tc bandwidth shaping, or on local loopback for
quick testing) and parses their existing log streams into real-time Server-Sent
Events (SSE) for visualizer/index.html.

Also records every event with millisecond timestamps so sessions can be
exported as JSON and replayed offline in visualizer/index.html without a server.

Uses Python 3.10+ standard library only.
"""

from __future__ import annotations

import argparse
import ast
import json
import logging
import os
import queue
import re
import shutil
import signal
import socket
import subprocess
import sys
import tempfile
import threading
import time
from datetime import datetime, timezone
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any
from urllib.parse import urlparse

_VIZ_DIR = os.path.dirname(os.path.abspath(__file__))
_REPO_DIR = os.path.dirname(_VIZ_DIR)
if _REPO_DIR not in sys.path:
    sys.path.insert(0, _REPO_DIR)

from common.chunker import create_metadata

# ---------------------------------------------------------------------------
# Log line regex patterns matching tracker/tracker.py and peer/peer.py
# ---------------------------------------------------------------------------

RE_REGISTER = re.compile(
    r"REGISTER\s+(\S+)\s+\(([^:]+):(\d+)\)\s+\|\s+active=(\d+)\s+\|\s+returned=(\d+)\s+peers"
)
RE_LEAVE = re.compile(r"LEAVE\s+(\S+)\s+\(was_present=(True|False)\)\s+\|\s+active=(\d+)")
RE_CONNECTED = re.compile(r"Connected to peer\s+(\S+)\s+\(([^:]+):(\d+)\)")
RE_GOT_CHUNK = re.compile(
    r"Got chunk #(\d+)\s+\(rarity=(\d+)\)\s+from\s+(\S+)\s+\[(\d+)/(\d+)\]"
)
RE_TFT_CYCLE = re.compile(r"\[TFT\]\s+Regular unchoked:\s+(\[.*?\]),\s+Optimistic:\s+(\[.*?\])")
RE_TFT_DISABLED = re.compile(r"\[TFT\]\s+Disabled via --no-tft")
RE_PROGRESS = re.compile(
    r"\[[#.\-]+\]\s+(\d+)/(\d+)\s+chunks\s+\(([0-9.]+)%\)\s+\|\s+rate:\s+([0-9.]+)\s+Mbps\s+\|\s+peers:\s+(\d+)"
)
RE_COMPLETED = re.compile(
    r"\[[#.\-]+\]\s+(\d+)/(\d+)\s+chunks\s+\(100\.0%\)\s+\|\s+COMPLETED in\s+([0-9.]+)s\s+\|\s+SHA-1:\s+([0-9a-fA-F]+)"
)


def parse_log_line(source_id: str, line: str) -> dict[str, Any] | None:
    """Parse one stdout/stderr line from tracker.py or peer.py into a structured event."""
    text = line.strip()
    if not text:
        return None

    m = RE_GOT_CHUNK.search(text)
    if m:
        return {
            "type": "chunk_received",
            "peer_id": source_id,
            "chunk_index": int(m.group(1)),
            "rarity": int(m.group(2)),
            "from_peer": m.group(3),
            "done": int(m.group(4)),
            "total": int(m.group(5)),
        }

    m = RE_TFT_CYCLE.search(text)
    if m:
        try:
            regular = list(ast.literal_eval(m.group(1)))
            optimistic = list(ast.literal_eval(m.group(2)))
        except (ValueError, SyntaxError):
            regular, optimistic = [], []
        return {
            "type": "tft_cycle",
            "peer_id": source_id,
            "regular": regular,
            "optimistic": optimistic,
        }

    if RE_TFT_DISABLED.search(text):
        return {
            "type": "tft_disabled",
            "peer_id": source_id,
        }

    m = RE_COMPLETED.search(text)
    if m:
        return {
            "type": "peer_completed",
            "peer_id": source_id,
            "done": int(m.group(1)),
            "total": int(m.group(2)),
            "elapsed_sec": float(m.group(3)),
            "sha1": m.group(4).lower(),
        }

    m = RE_PROGRESS.search(text)
    if m:
        return {
            "type": "progress",
            "peer_id": source_id,
            "done": int(m.group(1)),
            "total": int(m.group(2)),
            "percent": float(m.group(3)),
            "rate_mbps": float(m.group(4)),
            "connected_peers": int(m.group(5)),
        }

    m = RE_CONNECTED.search(text)
    if m:
        return {
            "type": "peer_connected",
            "peer_id": source_id,
            "remote_id": m.group(1),
            "remote_ip": m.group(2),
            "remote_port": int(m.group(3)),
        }

    m = RE_REGISTER.search(text)
    if m:
        return {
            "type": "tracker_register",
            "peer_id": m.group(1),
            "ip": m.group(2),
            "port": int(m.group(3)),
            "active": int(m.group(4)),
            "returned": int(m.group(5)),
        }

    m = RE_LEAVE.search(text)
    if m:
        return {
            "type": "tracker_leave",
            "peer_id": m.group(1),
            "active": int(m.group(3)),
        }

    return None


def _can_use_netns() -> bool:
    """Return True if running as root on Linux with `ip` available."""
    if sys.platform != "linux":
        return False
    geteuid = getattr(os, "geteuid", None)
    if geteuid is None or geteuid() != 0:
        return False
    return shutil.which("ip") is not None


def _find_free_ports(count: int) -> list[int]:
    """Allocate `count` available local TCP ports for --mode local."""
    sockets: list[socket.socket] = []
    ports: list[int] = []
    try:
        for _ in range(count):
            s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            s.bind(("127.0.0.1", 0))
            ports.append(s.getsockname()[1])
            sockets.append(s)
    finally:
        for s in sockets:
            s.close()
    return ports


# ---------------------------------------------------------------------------
# Demo Orchestrator + SSE Broadcaster + Trace Recorder
# ---------------------------------------------------------------------------


class DemoManager:
    """Manages lifecycle of a single live P2P demo run and broadcasts events."""

    def __init__(self, mode: str) -> None:
        self.default_mode = mode
        self._lock = threading.Lock()
        self._subscribers: set[queue.Queue[str]] = set()
        self._procs: list[subprocess.Popen[str]] = []
        self._reader_threads: list[threading.Thread] = []
        self._demo_dir: str | None = None
        self._active_mode: str = mode
        self._run_id: int = 0

        self.status: str = "idle"
        self.error_message: str | None = None
        self.config: dict[str, Any] = {}
        self.metadata: dict[str, Any] = {}
        self.nodes: list[dict[str, Any]] = []
        self.events: list[dict[str, Any]] = []
        self._start_mono: float = 0.0
        self._completed_leechers: set[str] = set()
        self._expected_leechers: set[str] = set()

    # -- SSE pub/sub --------------------------------------------------------

    def subscribe(self) -> queue.Queue[str]:
        q: queue.Queue[str] = queue.Queue(maxsize=2048)
        with self._lock:
            self._subscribers.add(q)
        return q

    def unsubscribe(self, q: queue.Queue[str]) -> None:
        with self._lock:
            self._subscribers.discard(q)

    def _emit(self, event: dict[str, Any], record: bool = True) -> None:
        with self._lock:
            t_ms = int((time.monotonic() - self._start_mono) * 1000) if self._start_mono else 0
            enriched = dict(event)
            enriched.setdefault("t_ms", max(0, t_ms))
            if record:
                enriched["seq"] = len(self.events)
                self.events.append(enriched)
            payload = f"data: {json.dumps(enriched, separators=(',', ':'))}\n\n"
            dead: list[queue.Queue[str]] = []
            for q in self._subscribers:
                try:
                    q.put_nowait(payload)
                except queue.Full:
                    dead.append(q)
            for q in dead:
                self._subscribers.discard(q)

    # -- State & Export -----------------------------------------------------

    def get_state(self) -> dict[str, Any]:
        with self._lock:
            return {
                "status": self.status,
                "error": self.error_message,
                "mode": self._active_mode,
                "config": dict(self.config),
                "metadata": dict(self.metadata),
                "nodes": list(self.nodes),
                "events": list(self.events),
            }

    def export_trace(self) -> dict[str, Any]:
        with self._lock:
            return {
                "version": 1,
                "app": "p2p-share-visualizer",
                "exported_at": datetime.now(timezone.utc).isoformat(),
                "mode": self._active_mode,
                "config": dict(self.config),
                "metadata": dict(self.metadata),
                "nodes": list(self.nodes),
                "events": list(self.events),
            }

    # -- Lifecycle ----------------------------------------------------------

    def start(self, user_cfg: dict[str, Any]) -> tuple[bool, str]:
        """Validate config and launch the demo in a background thread."""
        file_size_mb = max(1, min(100, int(user_cfg.get("file_size_mb", 15))))
        num_leechers = max(1, min(5, int(user_cfg.get("num_leechers", 4))))
        seed_bw = str(user_cfg.get("seed_bw", "2mbit")).strip() or "2mbit"
        peer_bw = str(user_cfg.get("peer_bw", "2mbit")).strip() or "2mbit"
        dl_bw = str(user_cfg.get("dl_bw", "10mbit")).strip() or "10mbit"
        tft_enabled = bool(user_cfg.get("tft_enabled", True))
        tft_interval = max(2.0, min(60.0, float(user_cfg.get("tft_interval", 10.0))))
        requested_mode = str(user_cfg.get("mode", self.default_mode))

        if requested_mode not in ("netns", "local"):
            requested_mode = self.default_mode
        if requested_mode == "netns" and not _can_use_netns():
            return False, "netns mode requires Linux root privileges (run with sudo)."

        cfg = {
            "file_size_mb": file_size_mb,
            "num_leechers": num_leechers,
            "seed_bw": seed_bw,
            "peer_bw": peer_bw,
            "dl_bw": dl_bw,
            "tft_enabled": tft_enabled,
            "tft_interval": tft_interval,
            "mode": requested_mode,
        }

        self.stop(emit_event=False)

        with self._lock:
            self._run_id += 1
            run_id = self._run_id
            self.status = "starting"
            self.error_message = None
            self.config = cfg
            self._active_mode = requested_mode
            self.metadata = {}
            self.nodes = []
            self.events = []
            self._completed_leechers = set()
            self._expected_leechers = {f"p{i}" for i in range(1, num_leechers + 1)}
            self._start_mono = time.monotonic()

        self._emit({"type": "status", "status": "starting", "config": cfg}, record=False)
        t = threading.Thread(target=self._run_demo_worker, args=(run_id, cfg), daemon=True)
        t.start()
        return True, "Demo starting"

    def _run_demo_worker(self, run_id: int, cfg: dict[str, Any]) -> None:
        try:
            mode = cfg["mode"]
            num_leechers = cfg["num_leechers"]
            file_size_mb = cfg["file_size_mb"]

            # 1. Prepare temp file and metadata using common.chunker
            demo_dir = tempfile.mkdtemp(prefix="p2p_viz_")
            with self._lock:
                if run_id != self._run_id:
                    shutil.rmtree(demo_dir, ignore_errors=True)
                    return
                self._demo_dir = demo_dir

            src_file = os.path.join(demo_dir, f"demo_{file_size_mb}mb.bin")
            meta_file = os.path.join(demo_dir, f"demo_{file_size_mb}mb.meta")

            logging.info("Generating %d MB test file in %s...", file_size_mb, demo_dir)
            with open(src_file, "wb") as f:
                for _ in range(file_size_mb):
                    f.write(os.urandom(1024 * 1024))

            meta = create_metadata(src_file, meta_file)
            metadata_summary = {
                "file_name": meta.get("filename") or meta.get("file_name") or os.path.basename(src_file),
                "file_size": meta["file_size"],
                "chunk_size": meta["chunk_size"],
                "num_chunks": meta["num_chunks"],
                "source_sha1": meta["file_sha1"].lower(),
            }

            # 2. Setup network namespaces & tc bandwidth limits (netns mode only)
            if mode == "netns":
                scripts_dir = os.path.join(_REPO_DIR, "scripts")
                subprocess.run(
                    ["bash", os.path.join(scripts_dir, "setup_netns.sh")],
                    check=True,
                    capture_output=True,
                    text=True,
                )
                subprocess.run(
                    ["bash", os.path.join(scripts_dir, "set_bw.sh"), "ns_seed", cfg["seed_bw"], cfg["dl_bw"]],
                    check=True,
                    capture_output=True,
                    text=True,
                )
                for i in range(1, num_leechers + 1):
                    subprocess.run(
                        [
                            "bash",
                            os.path.join(scripts_dir, "set_bw.sh"),
                            f"ns_p{i}",
                            cfg["peer_bw"],
                            cfg["dl_bw"],
                        ],
                        check=True,
                        capture_output=True,
                        text=True,
                    )

                tracker_ip, tracker_port = "10.0.0.10", 5000
                seed_ip, seed_port = "10.0.0.1", 6000
                leecher_endpoints = [(f"p{i}", f"10.0.0.{10 + i}", 6000 + i) for i in range(1, num_leechers + 1)]
            else:
                ports = _find_free_ports(2 + num_leechers)
                tracker_ip, tracker_port = "127.0.0.1", ports[0]
                seed_ip, seed_port = "127.0.0.1", ports[1]
                leecher_endpoints = [
                    (f"p{i}", "127.0.0.1", ports[1 + i]) for i in range(1, num_leechers + 1)
                ]

            nodes = [
                {"id": "tracker", "role": "tracker", "ip": tracker_ip, "port": tracker_port},
                {"id": "seed", "role": "seeder", "ip": seed_ip, "port": seed_port},
            ] + [
                {"id": pid, "role": "leecher", "ip": ip, "port": port}
                for pid, ip, port in leecher_endpoints
            ]

            with self._lock:
                if run_id != self._run_id:
                    return
                self.metadata = metadata_summary
                self.nodes = nodes
                self.status = "running"
                self._start_mono = time.monotonic()

            self._emit(
                {
                    "type": "demo_started",
                    "t_ms": 0,
                    "config": cfg,
                    "metadata": metadata_summary,
                    "nodes": nodes,
                },
                record=True,
            )

            # 3. Launch tracker, seeder, and leechers
            py = sys.executable
            tracker_script = os.path.join(_REPO_DIR, "tracker", "tracker.py")
            peer_script = os.path.join(_REPO_DIR, "peer", "peer.py")

            def _wrap(ns: str, cmd: list[str]) -> list[str]:
                if mode == "netns":
                    return ["ip", "netns", "exec", ns] + cmd
                return cmd

            self._spawn(
                run_id,
                "tracker",
                _wrap("ns_tracker", [py, "-u", tracker_script, "--host", tracker_ip, "--port", str(tracker_port)]),
            )
            time.sleep(0.5)
            if not self._is_current(run_id):
                return

            seed_cmd = [
                py,
                "-u",
                peer_script,
                "--id",
                "seed",
                "--ip",
                seed_ip,
                "--port",
                str(seed_port),
                "--tracker-ip",
                tracker_ip,
                "--tracker-port",
                str(tracker_port),
                "--meta",
                meta_file,
                "--output",
                src_file,
                "--seeder",
                "--tft-interval",
                str(cfg["tft_interval"]),
            ]
            if not cfg["tft_enabled"]:
                seed_cmd.append("--no-tft")
            self._spawn(run_id, "seed", _wrap("ns_seed", seed_cmd))
            time.sleep(0.6)
            if not self._is_current(run_id):
                return

            for pid, ip, port in leecher_endpoints:
                out_file = os.path.join(demo_dir, f"{pid}_out.bin")
                peer_cmd = [
                    py,
                    "-u",
                    peer_script,
                    "--id",
                    pid,
                    "--ip",
                    ip,
                    "--port",
                    str(port),
                    "--tracker-ip",
                    tracker_ip,
                    "--tracker-port",
                    str(tracker_port),
                    "--meta",
                    meta_file,
                    "--output",
                    out_file,
                    "--tft-interval",
                    str(cfg["tft_interval"]),
                ]
                if not cfg["tft_enabled"]:
                    peer_cmd.append("--no-tft")
                self._spawn(run_id, pid, _wrap(f"ns_{pid}", peer_cmd))

        except subprocess.CalledProcessError as exc:
            err = f"Command failed ({exc.returncode}): {exc.stderr or exc.stdout or exc}"
            logging.error(err)
            with self._lock:
                if run_id == self._run_id:
                    self.status = "error"
                    self.error_message = err
            self._emit({"type": "error", "message": err}, record=False)
        except Exception as exc:
            err = f"Failed to start demo: {exc}"
            logging.exception(err)
            with self._lock:
                if run_id == self._run_id:
                    self.status = "error"
                    self.error_message = err
            self._emit({"type": "error", "message": err}, record=False)

    def _is_current(self, run_id: int) -> bool:
        with self._lock:
            return run_id == self._run_id and self.status in ("starting", "running")

    def _spawn(self, run_id: int, source_id: str, cmd: list[str]) -> None:
        env = os.environ.copy()
        env["PYTHONUNBUFFERED"] = "1"
        proc = subprocess.Popen(
            cmd,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
            encoding="utf-8",
            errors="replace",
            bufsize=1,
            env=env,
        )
        with self._lock:
            if run_id != self._run_id:
                proc.terminate()
                return
            self._procs.append(proc)

        t = threading.Thread(
            target=self._read_process_output,
            args=(run_id, source_id, proc),
            daemon=True,
        )
        with self._lock:
            self._reader_threads.append(t)
        t.start()

    def _read_process_output(self, run_id: int, source_id: str, proc: subprocess.Popen[str]) -> None:
        assert proc.stdout is not None
        try:
            for line in proc.stdout:
                with self._lock:
                    if run_id != self._run_id:
                        break
                event = parse_log_line(source_id, line)
                if event is None:
                    continue
                self._emit(event, record=True)

                if event["type"] == "peer_completed":
                    all_done = False
                    with self._lock:
                        if run_id == self._run_id:
                            self._completed_leechers.add(event["peer_id"])
                            if self._expected_leechers and self._expected_leechers.issubset(
                                self._completed_leechers
                            ):
                                if self.status == "running":
                                    self.status = "completed"
                                    all_done = True
                    if all_done:
                        total_elapsed = round(time.monotonic() - self._start_mono, 3)
                        self._emit(
                            {
                                "type": "demo_completed",
                                "total_elapsed_sec": total_elapsed,
                            },
                            record=True,
                        )
                        # Let peers finish any final log flushes, then stop background procs cleanly.
                        threading.Thread(
                            target=self._delayed_cleanup,
                            args=(run_id,),
                            daemon=True,
                        ).start()
        except Exception as exc:
            logging.debug("Reader for %s ended: %s", source_id, exc)

    def _delayed_cleanup(self, run_id: int) -> None:
        time.sleep(1.5)
        with self._lock:
            if run_id != self._run_id:
                return
        self._terminate_procs_and_cleanup(keep_status=True)

    def _terminate_procs_and_cleanup(self, keep_status: bool = False) -> None:
        with self._lock:
            procs = list(self._procs)
            self._procs.clear()
            demo_dir = self._demo_dir
            self._demo_dir = None
            active_mode = self._active_mode
            if not keep_status:
                self.status = "idle"

        for p in procs:
            try:
                if p.poll() is None:
                    p.terminate()
            except OSError:
                pass
        deadline = time.monotonic() + 2.0
        for p in procs:
            remaining = max(0.0, deadline - time.monotonic())
            try:
                p.wait(timeout=remaining)
            except subprocess.TimeoutExpired:
                try:
                    p.kill()
                except OSError:
                    pass

        if active_mode == "netns" and _can_use_netns():
            cleanup_script = os.path.join(_REPO_DIR, "scripts", "cleanup.sh")
            if os.path.isfile(cleanup_script):
                subprocess.run(
                    ["bash", cleanup_script],
                    check=False,
                    capture_output=True,
                    text=True,
                )

        if demo_dir and os.path.isdir(demo_dir):
            shutil.rmtree(demo_dir, ignore_errors=True)

    def stop(self, emit_event: bool = True) -> None:
        with self._lock:
            self._run_id += 1
        self._terminate_procs_and_cleanup(keep_status=False)
        if emit_event:
            self._emit({"type": "demo_stopped"}, record=False)


# ---------------------------------------------------------------------------
# HTTP Server (Static UI + REST API + SSE Stream)
# ---------------------------------------------------------------------------


def make_handler(manager: DemoManager) -> type[BaseHTTPRequestHandler]:
    index_path = os.path.join(_VIZ_DIR, "index.html")

    class VisualizerHandler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def log_message(self, fmt: str, *args: Any) -> None:
            logging.debug("HTTP %s - " + fmt, self.address_string(), *args)

        def _send_json(self, data: Any, status: int = HTTPStatus.OK, extra_headers: dict[str, str] | None = None) -> None:
            body = json.dumps(data).encode("utf-8")
            self.send_response(status)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(body)))
            self.send_header("Cache-Control", "no-store")
            if extra_headers:
                for k, v in extra_headers.items():
                    self.send_header(k, v)
            self.end_headers()
            self.wfile.write(body)

        def do_GET(self) -> None:
            parsed = urlparse(self.path)
            path = parsed.path

            if path in ("/", "/index.html"):
                try:
                    with open(index_path, "rb") as f:
                        body = f.read()
                except OSError:
                    self.send_error(HTTPStatus.NOT_FOUND, "index.html not found")
                    return
                self.send_response(HTTPStatus.OK)
                self.send_header("Content-Type", "text/html; charset=utf-8")
                self.send_header("Content-Length", str(len(body)))
                self.send_header("Cache-Control", "no-store")
                self.end_headers()
                self.wfile.write(body)
                return

            if path == "/api/info":
                self._send_json(
                    {
                        "mode": manager.default_mode,
                        "can_netns": _can_use_netns(),
                        "status": manager.status,
                    }
                )
                return

            if path == "/api/state":
                self._send_json(manager.get_state())
                return

            if path == "/api/export":
                trace = manager.export_trace()
                cfg = trace.get("config") or {}
                size_mb = cfg.get("file_size_mb", "demo")
                n_peers = cfg.get("num_leechers", 4)
                stamp = datetime.now().strftime("%Y%m%d_%H%M%S")
                filename = f"p2p_trace_{size_mb}mb_{n_peers}peers_{stamp}.json"
                self._send_json(
                    trace,
                    extra_headers={
                        "Content-Disposition": f'attachment; filename="{filename}"',
                    },
                )
                return

            if path == "/events":
                self.send_response(HTTPStatus.OK)
                self.send_header("Content-Type", "text/event-stream; charset=utf-8")
                self.send_header("Cache-Control", "no-cache")
                self.send_header("Connection", "keep-alive")
                self.end_headers()

                q = manager.subscribe()
                try:
                    # Send initial comment to flush headers immediately.
                    self.wfile.write(b": connected\n\n")
                    self.wfile.flush()
                    while True:
                        try:
                            msg = q.get(timeout=15.0)
                            self.wfile.write(msg.encode("utf-8"))
                            self.wfile.flush()
                        except queue.Empty:
                            self.wfile.write(b": keepalive\n\n")
                            self.wfile.flush()
                except (BrokenPipeError, ConnectionResetError, ConnectionAbortedError, OSError):
                    pass
                finally:
                    manager.unsubscribe(q)
                return

            self.send_error(HTTPStatus.NOT_FOUND, "Not found")

        def do_POST(self) -> None:
            parsed = urlparse(self.path)
            path = parsed.path

            if path == "/api/start":
                length = int(self.headers.get("Content-Length", "0"))
                raw = self.rfile.read(length) if length > 0 else b"{}"
                try:
                    body = json.loads(raw.decode("utf-8")) if raw else {}
                except json.JSONDecodeError:
                    self._send_json({"ok": False, "error": "Invalid JSON"}, status=HTTPStatus.BAD_REQUEST)
                    return

                ok, msg = manager.start(body)
                status = HTTPStatus.OK if ok else HTTPStatus.BAD_REQUEST
                self._send_json({"ok": ok, "message": msg}, status=status)
                return

            if path == "/api/stop":
                manager.stop(emit_event=True)
                self._send_json({"ok": True, "message": "Stopped"})
                return

            self.send_error(HTTPStatus.NOT_FOUND, "Not found")

    return VisualizerHandler


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Live Web Visualizer for p2p-share")
    parser.add_argument("--host", default="0.0.0.0", help="Bind address (default: 0.0.0.0)")
    parser.add_argument("--port", type=int, default=8080, help="HTTP port (default: 8080)")
    parser.add_argument(
        "--mode",
        choices=("auto", "netns", "local"),
        default="auto",
        help="Execution mode: netns (Linux root + tc), local (127.0.0.1 loopback), or auto",
    )
    return parser.parse_args()


def main() -> None:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s [%(levelname)s] [visualizer] %(message)s",
        datefmt="%H:%M:%S",
    )
    args = parse_args()

    if args.mode == "auto":
        mode = "netns" if _can_use_netns() else "local"
    else:
        mode = args.mode
        if mode == "netns" and not _can_use_netns():
            logging.error("--mode netns requires Linux root privileges (run with sudo).")
            sys.exit(1)

    manager = DemoManager(mode=mode)
    server = ThreadingHTTPServer((args.host, args.port), make_handler(manager))
    server.daemon_threads = True

    def _shutdown(signum: int, _frame: object) -> None:
        logging.info("Received signal %d, shutting down visualizer...", signum)
        manager.stop(emit_event=False)
        threading.Thread(target=server.shutdown, daemon=True).start()

    signal.signal(signal.SIGINT, _shutdown)
    if hasattr(signal, "SIGTERM"):
        signal.signal(signal.SIGTERM, _shutdown)

    display_host = "localhost" if args.host in ("0.0.0.0", "::") else args.host
    logging.info("P2P Visualizer ready (%s mode): http://%s:%d", mode, display_host, args.port)
    try:
        server.serve_forever()
    finally:
        manager.stop(emit_event=False)
        server.server_close()
        logging.info("Visualizer exited cleanly.")


if __name__ == "__main__":
    main()
