#!/usr/bin/env bash
# Launch the interactive Web Visualizer for p2p-share.
# Uses Linux network namespaces + tc bandwidth shaping when run as root.
set -euo pipefail

if [[ "${EUID}" -ne 0 ]]; then
    echo "Please run as root for netns + tc mode: sudo $0" >&2
    echo "Or run local loopback mode without root: python3 visualizer/server.py --mode local" >&2
    exit 1
fi

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_DIR="$(cd "${SCRIPT_DIR}/.." && pwd)"
PORT="${PORT:-8080}"

echo "[demo_web] Starting P2P Visualizer on http://localhost:${PORT} (netns + tc mode)..."
echo "[demo_web] Press Ctrl+C to stop and clean up namespaces."
exec python3 "${REPO_DIR}/visualizer/server.py" --host 0.0.0.0 --port "${PORT}" --mode netns
