# AGENTS.md — Repository Rules for AI Agents

Always read this file and `PROTOCOL.md` before modifying or adding code in `p2p-share/`.

## Core Conventions
1. **Language & Runtime:** Python 3.10+ using **only the Python standard library** for all networking code (`common/`, `tracker/`, `peer/`, `baseline/`). Third-party packages (`pandas`, `matplotlib`) are allowed only in `analysis/plot.py`.
2. **CLI:** Use `argparse` in every executable Python script.
3. **Logging:** Use the `logging` module with timestamps (`%(asctime)s [%(levelname)s] %(message)s`, datefmt `%H:%M:%S`). Do not suppress important lifecycle events (peer registration, chunk arrival, rarity, TFT cycles).
4. **Readability for Oral Defense:** Keep code concise, cleanly structured, and easy to explain during a 5-minute Q&A. Add clear comments explaining **why** and **how** for:
   - `select_rarest_chunk()` (Rarest First piece selection)
   - Tit-for-Tat regular unchoke (every 10s) and optimistic unchoke (every 30s)
   - Directional `tc` rules in `scripts/set_bw.sh`
5. **Protocol Stability:** Never change message types, framing, metadata fields, IP allocations, or CSV columns defined in `PROTOCOL.md` without updating both sides of the protocol and documenting the change.
6. **Shell Scripts:** All scripts in `scripts/` must use Unix LF line endings (`\n`), start with `#!/usr/bin/env bash`, and enable `set -euo pipefail`.
7. **Target Structure:** Follow the folder layout defined in the project plan (`common/`, `tracker/`, `peer/`, `baseline/`, `scripts/`, `analysis/`, `results/`, `pcap/`). Do not clutter `results/` or `pcap/` with temporary test files.
