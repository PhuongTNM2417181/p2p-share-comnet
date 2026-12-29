#!/usr/bin/env bash
# Launch a 6-pane tmux live demo session "p2p_demo":
#   Pane 0: Tracker (ns_tracker)
#   Pane 1: Seeder  (ns_seed)
#   Pane 2..5: 4 Leechers (ns_p1..ns_p4) showing progress, rarity, and [TFT] logs.
set -euo pipefail

if [[ "${EUID}" -ne 0 ]]; then
    echo "Please run as root (sudo $0 or sudo env FILE_SIZE_MB=15 $0)" >&2
    exit 1
fi

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_DIR="$(cd "${SCRIPT_DIR}/.." && pwd)"
SESSION="p2p_demo"
DEMO_DIR="/tmp/p2p_demo"
FILE_SIZE_MB="${FILE_SIZE_MB:-15}"
SRC_FILE="${DEMO_DIR}/demo_${FILE_SIZE_MB}mb.bin"
META_FILE="${DEMO_DIR}/demo_${FILE_SIZE_MB}mb.meta"

if ! command -v tmux >/dev/null 2>&1; then
    echo "Error: tmux is not installed. Run: sudo apt-get install -y tmux" >&2
    exit 1
fi

tmux kill-session -t "${SESSION}" 2>/dev/null || true
"${SCRIPT_DIR}/cleanup.sh"
"${SCRIPT_DIR}/setup_netns.sh"

# Bandwidth limits matching theory demo: u_s=2 Mbps, u_i=2 Mbps, d_min=10 Mbps.
"${SCRIPT_DIR}/set_bw.sh" ns_seed 2mbit 10mbit
for i in 1 2 3 4; do
    "${SCRIPT_DIR}/set_bw.sh" "ns_p${i}" 2mbit 10mbit
done

rm -rf "${DEMO_DIR}"
mkdir -p "${DEMO_DIR}"
echo "[demo] Creating ${FILE_SIZE_MB} MB test file and metadata..."
dd if=/dev/urandom of="${SRC_FILE}" bs=1M count="${FILE_SIZE_MB}" status=none
python3 "${REPO_DIR}/common/chunker.py" --create-meta "${SRC_FILE}" --meta "${META_FILE}"
echo "[demo] Source SHA-1: $(sha1sum "${SRC_FILE}" | awk '{print $1}')"

# Create 6-pane layout (3 columns x 2 rows) using exact tmux pane IDs
# so the script works regardless of user base-index / pane-base-index settings.
PANE_0="$(tmux new-session -d -P -F '#{pane_id}' -s "${SESSION}" -n "p2p")"
PANE_2="$(tmux split-window -h -P -F '#{pane_id}' -t "${PANE_0}")"
PANE_4="$(tmux split-window -h -P -F '#{pane_id}' -t "${PANE_2}")"
tmux select-layout -t "${PANE_0}" even-horizontal
PANE_1="$(tmux split-window -v -P -F '#{pane_id}' -t "${PANE_0}")"
PANE_3="$(tmux split-window -v -P -F '#{pane_id}' -t "${PANE_2}")"
PANE_5="$(tmux split-window -v -P -F '#{pane_id}' -t "${PANE_4}")"
tmux select-layout -t "${PANE_0}" tiled

# Pane 0: Tracker
tmux send-keys -t "${PANE_0}" \
    "echo '=== TRACKER (10.0.0.10:5000) ==='; ip netns exec ns_tracker python3 '${REPO_DIR}/tracker/tracker.py' --host 10.0.0.10 --port 5000" C-m

# Pane 1: Seeder
tmux send-keys -t "${PANE_1}" \
    "sleep 0.6; echo '=== SEEDER (10.0.0.1:6000) ==='; ip netns exec ns_seed python3 '${REPO_DIR}/peer/peer.py' --id seed --ip 10.0.0.1 --port 6000 --tracker-ip 10.0.0.10 --tracker-port 5000 --meta '${META_FILE}' --output '${SRC_FILE}' --seeder" C-m

# Panes 2..5: 4 Leechers
LEECHER_PANES=("${PANE_2}" "${PANE_3}" "${PANE_4}" "${PANE_5}")
for i in 1 2 3 4; do
    pane_id="${LEECHER_PANES[$((i - 1))]}"
    ip_addr="10.0.0.$((10 + i))"
    p_port="$((6000 + i))"
    tmux send-keys -t "${pane_id}" \
        "sleep 1.2; echo '=== PEER p${i} (${ip_addr}:${p_port}) ==='; ip netns exec ns_p${i} python3 '${REPO_DIR}/peer/peer.py' --id p${i} --ip ${ip_addr} --port ${p_port} --tracker-ip 10.0.0.10 --tracker-port 5000 --meta '${META_FILE}' --output '${DEMO_DIR}/p${i}_out.bin'" C-m
done

tmux attach-session -t "${SESSION}"
