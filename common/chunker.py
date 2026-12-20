#!/usr/bin/env python3
"""File chunking, SHA-1 metadata generation, and thread-safe piece storage.

Run directly for either metadata creation or automated self-test:
  python3 -m common.chunker --create-meta <file> --meta <out.meta> [--chunk-size 262144]
  python3 -m common.chunker   # runs built-in split/verify/reassemble self-test
"""

from __future__ import annotations

import argparse
import hashlib
import json
import math
import os
import tempfile
import threading
from typing import Any

DEFAULT_CHUNK_SIZE = 262144  # 256 KB per PROTOCOL.md


def compute_sha1(data: bytes) -> str:
    """Return lowercase 40-char SHA-1 hex digest for raw bytes."""
    return hashlib.sha1(data).hexdigest()


def compute_file_sha1(file_path: str, buf_size: int = 1048576) -> str:
    """Stream-hash an entire file with SHA-1."""
    h = hashlib.sha1()
    with open(file_path, "rb") as f:
        while True:
            block = f.read(buf_size)
            if not block:
                break
            h.update(block)
    return h.hexdigest()


def create_metadata(file_path: str, meta_path: str, chunk_size: int = DEFAULT_CHUNK_SIZE) -> dict[str, Any]:
    """Split file logically into chunk_size blocks, compute SHA-1 per chunk, and save JSON .meta."""
    if chunk_size <= 0:
        raise ValueError("chunk_size must be positive")
    if not os.path.isfile(file_path):
        raise FileNotFoundError(f"Source file not found: {file_path}")

    file_size = os.path.getsize(file_path)
    hashes: list[str] = []
    whole_sha1 = hashlib.sha1()

    with open(file_path, "rb") as f:
        while True:
            chunk = f.read(chunk_size)
            if not chunk:
                break
            whole_sha1.update(chunk)
            hashes.append(compute_sha1(chunk))

    meta: dict[str, Any] = {
        "filename": os.path.basename(file_path),
        "file_size": file_size,
        "chunk_size": chunk_size,
        "num_chunks": len(hashes),
        "file_sha1": whole_sha1.hexdigest(),
        "hashes": hashes,
    }

    meta_dir = os.path.dirname(os.path.abspath(meta_path))
    if meta_dir:
        os.makedirs(meta_dir, exist_ok=True)
    with open(meta_path, "w", encoding="utf-8") as mf:
        json.dump(meta, mf, indent=2)
    return meta


def load_metadata(meta_path: str) -> dict[str, Any]:
    """Load and validate a .meta JSON file."""
    with open(meta_path, "r", encoding="utf-8") as f:
        meta = json.load(f)
    for key in ("filename", "file_size", "chunk_size", "hashes"):
        if key not in meta:
            raise ValueError(f"Metadata missing required key: {key}")
    meta.setdefault("num_chunks", len(meta["hashes"]))
    return meta


class FileStorage:
    """Thread-safe random-access chunk storage backed by a pre-allocated file."""

    def __init__(self, file_path: str, meta: dict[str, Any], is_seeder: bool = False) -> None:
        self.file_path = file_path
        self.meta = meta
        self.file_size: int = int(meta["file_size"])
        self.chunk_size: int = int(meta["chunk_size"])
        self.hashes: list[str] = list(meta["hashes"])
        self.num_chunks: int = len(self.hashes)
        self._lock = threading.Lock()
        self._bitfield: list[int] = [0] * self.num_chunks

        expected_chunks = math.ceil(self.file_size / self.chunk_size) if self.file_size > 0 else 0
        if expected_chunks != self.num_chunks:
            raise ValueError(f"Metadata hash count mismatch: expected {expected_chunks}, got {self.num_chunks}")

        if is_seeder:
            if not os.path.isfile(file_path):
                raise FileNotFoundError(f"Seeder file not found: {file_path}")
            actual_size = os.path.getsize(file_path)
            if actual_size != self.file_size:
                raise ValueError(f"Seeder file size mismatch: expected {self.file_size}, got {actual_size}")
            self._bitfield = [1] * self.num_chunks
        else:
            parent = os.path.dirname(os.path.abspath(file_path))
            if parent:
                os.makedirs(parent, exist_ok=True)
            # Pre-allocate target file so chunks can be written in any order.
            with open(file_path, "wb") as f:
                if self.file_size > 0:
                    f.truncate(self.file_size)

    def chunk_length(self, index: int) -> int:
        """Return exact byte length for chunk index (last chunk may be shorter)."""
        if index < 0 or index >= self.num_chunks:
            raise IndexError(f"Chunk index out of range: {index}")
        start = index * self.chunk_size
        return min(self.chunk_size, self.file_size - start)

    def verify_chunk(self, index: int, data: bytes) -> bool:
        """Return True iff chunk length and SHA-1 match metadata."""
        if index < 0 or index >= self.num_chunks:
            return False
        if len(data) != self.chunk_length(index):
            return False
        return compute_sha1(data) == self.hashes[index]

    def write_chunk(self, index: int, data: bytes) -> bool:
        """Verify SHA-1 and atomically persist chunk at its file offset."""
        if not self.verify_chunk(index, data):
            return False
        offset = index * self.chunk_size
        with self._lock:
            if self._bitfield[index] == 1:
                return True
            with open(self.file_path, "r+b") as f:
                f.seek(offset)
                f.write(data)
                f.flush()
            self._bitfield[index] = 1
        return True

    def read_chunk(self, index: int) -> bytes | None:
        """Read chunk bytes if present locally; otherwise return None."""
        with self._lock:
            if index < 0 or index >= self.num_chunks or self._bitfield[index] == 0:
                return None
            offset = index * self.chunk_size
            length = self.chunk_length(index)
            with open(self.file_path, "rb") as f:
                f.seek(offset)
                return f.read(length)

    def has_chunk(self, index: int) -> bool:
        with self._lock:
            return 0 <= index < self.num_chunks and self._bitfield[index] == 1

    def get_bitfield(self) -> list[int]:
        """Return a snapshot copy of the local bitfield (list of 0/1 ints)."""
        with self._lock:
            return list(self._bitfield)

    def missing_chunks(self) -> list[int]:
        with self._lock:
            return [i for i, flag in enumerate(self._bitfield) if flag == 0]

    def completed_count(self) -> int:
        with self._lock:
            return sum(self._bitfield)

    def is_complete(self) -> bool:
        with self._lock:
            return all(flag == 1 for flag in self._bitfield)


def _run_self_test() -> None:
    """Self-test: generate random file, create .meta, verify chunks, reject corruption."""
    with tempfile.TemporaryDirectory(prefix="chunker_test_") as tmpdir:
        src = os.path.join(tmpdir, "sample.bin")
        dst = os.path.join(tmpdir, "reassembled.bin")
        meta_path = os.path.join(tmpdir, "sample.meta")

        # Use a non-multiple size to exercise a short trailing chunk.
        raw_size = DEFAULT_CHUNK_SIZE * 3 + 12345
        with open(src, "wb") as f:
            f.write(os.urandom(raw_size))

        meta = create_metadata(src, meta_path)
        loaded = load_metadata(meta_path)
        assert loaded["num_chunks"] == 4, f"Expected 4 chunks, got {loaded['num_chunks']}"

        seeder_store = FileStorage(src, loaded, is_seeder=True)
        leecher_store = FileStorage(dst, loaded, is_seeder=False)

        # Write chunks out of order to verify random-access offsets.
        for idx in reversed(range(loaded["num_chunks"])):
            data = seeder_store.read_chunk(idx)
            assert data is not None
            # Flip 1 byte and verify rejection.
            corrupted = bytearray(data)
            corrupted[0] ^= 0xFF
            assert not leecher_store.verify_chunk(idx, bytes(corrupted)), "Corruption was not detected!"
            assert not leecher_store.write_chunk(idx, bytes(corrupted)), "Corrupted chunk was accepted!"
            # Write valid chunk.
            assert leecher_store.write_chunk(idx, data), f"Valid chunk {idx} failed to write"

        assert leecher_store.is_complete()
        src_sha1 = compute_file_sha1(src)
        dst_sha1 = compute_file_sha1(dst)
        assert src_sha1 == dst_sha1 == meta["file_sha1"], "SHA-1 mismatch after reassembly!"
        print(f"[chunker self-test] PASS: {raw_size} bytes, {loaded['num_chunks']} chunks, SHA-1={src_sha1}")


def main() -> None:
    parser = argparse.ArgumentParser(description="Chunker and SHA-1 metadata utility")
    parser.add_argument("--create-meta", help="Source file path to generate metadata for")
    parser.add_argument("--meta", help="Destination .meta JSON path")
    parser.add_argument("--chunk-size", type=int, default=DEFAULT_CHUNK_SIZE, help="Chunk size in bytes")
    parser.add_argument("--self-test", action="store_true", help="Run built-in verification test")
    args = parser.parse_args()

    if args.create_meta:
        if not args.meta:
            parser.error("--meta is required when using --create-meta")
        meta = create_metadata(args.create_meta, args.meta, chunk_size=args.chunk_size)
        print(
            f"Created metadata: {args.meta} "
            f"(size={meta['file_size']}, chunks={meta['num_chunks']}, sha1={meta['file_sha1']})"
        )
    else:
        _run_self_test()


if __name__ == "__main__":
    main()
