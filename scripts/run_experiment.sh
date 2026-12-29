#!/usr/bin/env bash
# Automated Client-Server vs P2P benchmark runner in Linux network namespaces.
#
# Configurable via environment variables:
#   sudo env FILE_SIZE_MB=20 US_MBPS=2 UI_MBPS=2 DMIN_MBPS=10 RUNS=3 PEER_COUNTS="1 2 3 4 5" ./scripts/run_experiment.sh
set -euo pipefail

if [[ "${EUID}" -ne 0 ]]; then
    echo "Please run as root (sudo $0 or sudo env VAR=VAL $0)" >&2
    exit 1
fi

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_DIR="$(cd "${SCRIPT_DIR}/.." && pwd)"

FILE_SIZE_MB="${FILE_SIZE_MB:-20}"
US_MBPS="${US_MBPS:-2}"
UI_MBPS="${UI_MBPS:-2}"
DMIN_MBPS="${DMIN_MBPS:-10}"
RUNS="${RUNS:-3}"
MAX_WAIT_SEC="${MAX_WAIT_SEC:-1800}"
read -r -a PEER_COUNTS <<< "${PEER_COUNTS:-1 2 3 4 5}"

TRACKER_IP="10.0.0.10"
TRACKER_PORT=5000
SEED_IP="10.0.0.1"
SEED_P2P_PORT=6000
SEED_CS_PORT=5001

TMP_DIR="/tmp/p2p_exp"
SRC_FILE="${TMP_DIR}/test_${FILE_SIZE_MB}mb.bin"
META_FILE="${TMP_DIR}/test_${FILE_SIZE_MB}mb.meta"
CSV_FILE="${REPO_DIR}/results/benchmark.csv"
PCAP_FILE="${REPO_DIR}/pcap/p2p_4peers.pcap"

mkdir -p "${TMP_DIR}" "${REPO_DIR}/results" "${REPO_DIR}/pcap"

cleanup_all() {
    "${SCRIPT_DIR}/cleanup.sh" >/dev/null 2>&1 || true
}
trap cleanup_all EXIT

echo "[exp] Generating ${FILE_SIZE_MB} MB random test file..."
dd if=/dev/urandom of="${SRC_FILE}" bs=1M count="${FILE_SIZE_MB}" status=none
EXPECTED_SHA1="$(sha1sum "${SRC_FILE}" | awk '{print $1}')"
python3 "${REPO_DIR}/common/chunker.py" --create-meta "${SRC_FILE}" --meta "${META_FILE}"
echo "[exp] Source SHA-1: ${EXPECTED_SHA1}"

# Write CSV header matching PROTOCOL.md section 7.
echo "mode,num_peers,run_id,file_size_mb,us_mbps,ui_mbps,dmin_mbps,dist_time_sec" > "${CSV_FILE}"

verify_sha1() {
    local file_path="$1"
    local actual
    actual="$(sha1sum "${file_path}" | awk '{print $1}')"
    if [[ "${actual}" != "${EXPECTED_SHA1}" ]]; then
        echo "[exp] ERROR: SHA-1 mismatch for ${file_path}: got ${actual}, expected ${EXPECTED_SHA1}" >&2
        exit 1
    fi
}

stop_bg_processes() {
    for pattern in "tracker/tracker.py" "peer/peer.py" "baseline/cs_server.py" "baseline/cs_client.py" "tcpdump -i br0"; do
        pkill -f "$pattern" 2>/dev/null || true
    done
    sleep 0.3
}

for n in "${PEER_COUNTS[@]}"; do
    for run_id in $(seq 1 "${RUNS}"); do
        echo "============================================================"
        echo "[exp] N=${n}, run=${run_id}/${RUNS} (F=${FILE_SIZE_MB}MB, us=${US_MBPS}M, ui=${UI_MBPS}M, dmin=${DMIN_MBPS}M)"
        echo "============================================================"

        "${SCRIPT_DIR}/setup_netns.sh" >/dev/null
        "${SCRIPT_DIR}/set_bw.sh" ns_seed "${US_MBPS}mbit" "${DMIN_MBPS}mbit"
        for i in $(seq 1 "${n}"); do
            "${SCRIPT_DIR}/set_bw.sh" "ns_p${i}" "${UI_MBPS}mbit" "${DMIN_MBPS}mbit"
        done

        # ------------------------------------------------------------
        # 1. Client-Server Baseline
        # ------------------------------------------------------------
        rm -f "${TMP_DIR}"/cs_out_*.bin "${TMP_DIR}"/cs_*.log
        ip netns exec ns_seed python3 "${REPO_DIR}/baseline/cs_server.py" \
            --host "${SEED_IP}" --port "${SEED_CS_PORT}" --file "${SRC_FILE}" \
            >"${TMP_DIR}/cs_server.log" 2>&1 &
        CS_SERVER_PID=$!
        sleep 0.5

        start_ns=$(date +%s%N)
        CS_CLIENT_PIDS=()
        for i in $(seq 1 "${n}"); do
            ip netns exec "ns_p${i}" python3 "${REPO_DIR}/baseline/cs_client.py" \
                --host "${SEED_IP}" --port "${SEED_CS_PORT}" \
                --output "${TMP_DIR}/cs_out_p${i}.bin" \
                >"${TMP_DIR}/cs_p${i}.log" 2>&1 &
            CS_CLIENT_PIDS+=($!)
        done

        for pid in "${CS_CLIENT_PIDS[@]}"; do
            wait "${pid}"
        done
        end_ns=$(date +%s%N)
        cs_elapsed="$(awk -v s="${start_ns}" -v e="${end_ns}" 'BEGIN { printf "%.3f", (e - s) / 1e9 }')"

        kill "${CS_SERVER_PID}" 2>/dev/null || true
        wait "${CS_SERVER_PID}" 2>/dev/null || true
        stop_bg_processes

        for i in $(seq 1 "${n}"); do
            verify_sha1 "${TMP_DIR}/cs_out_p${i}.bin"
        done
        echo "cs,${n},${run_id},${FILE_SIZE_MB},${US_MBPS},${UI_MBPS},${DMIN_MBPS},${cs_elapsed}" >> "${CSV_FILE}"
        echo "[exp] CS  N=${n} run=${run_id}: ${cs_elapsed}s (SHA-1 verified)"
        rm -f "${TMP_DIR}"/cs_out_*.bin

        # ------------------------------------------------------------
        # 2. P2P (Rarest First + Tit-for-Tat)
        # ------------------------------------------------------------
        rm -f "${TMP_DIR}"/p2p_out_*.bin "${TMP_DIR}"/p2p_done_* "${TMP_DIR}"/p2p_*.log

        TCPDUMP_PID=""
        if [[ "${n}" -eq 4 && "${run_id}" -eq 1 ]]; then
            echo "[exp] Capturing packets to ${PCAP_FILE}..."
            tcpdump -i br0 -w "${PCAP_FILE}" >/dev/null 2>&1 &
            TCPDUMP_PID=$!
            sleep 0.3
        fi

        ip netns exec ns_tracker python3 "${REPO_DIR}/tracker/tracker.py" \
            --host "${TRACKER_IP}" --port "${TRACKER_PORT}" \
            >"${TMP_DIR}/p2p_tracker.log" 2>&1 &
        sleep 0.4

        ip netns exec ns_seed python3 "${REPO_DIR}/peer/peer.py" \
            --id seed --ip "${SEED_IP}" --port "${SEED_P2P_PORT}" \
            --tracker-ip "${TRACKER_IP}" --tracker-port "${TRACKER_PORT}" \
            --meta "${META_FILE}" --output "${SRC_FILE}" --seeder \
            >"${TMP_DIR}/p2p_seed.log" 2>&1 &
        sleep 0.5

        start_ns=$(date +%s%N)
        P2P_PIDS=()
        for i in $(seq 1 "${n}"); do
            ip_addr="10.0.0.$((10 + i))"
            p_port="$((6000 + i))"
            ip netns exec "ns_p${i}" python3 "${REPO_DIR}/peer/peer.py" \
                --id "p${i}" --ip "${ip_addr}" --port "${p_port}" \
                --tracker-ip "${TRACKER_IP}" --tracker-port "${TRACKER_PORT}" \
                --meta "${META_FILE}" --output "${TMP_DIR}/p2p_out_p${i}.bin" \
                --done-file "${TMP_DIR}/p2p_done_p${i}" \
                >"${TMP_DIR}/p2p_p${i}.log" 2>&1 &
            P2P_PIDS+=($!)
        done

        # Poll until ALL N leechers write their done-file (early finishers keep seeding).
        # Abort immediately if a leecher crashes or MAX_WAIT_SEC expires.
        wait_start_sec=$(date +%s)
        while true; do
            done_count=0
            for i in $(seq 1 "${n}"); do
                idx=$((i - 1))
                pid="${P2P_PIDS[$idx]}"
                if [[ -f "${TMP_DIR}/p2p_done_p${i}" ]]; then
                    done_count=$((done_count + 1))
                elif ! kill -0 "${pid}" 2>/dev/null; then
                    echo "[exp] ERROR: Peer p${i} (pid=${pid}) exited before completing!" >&2
                    tail -n 30 "${TMP_DIR}/p2p_p${i}.log" >&2 || true
                    exit 1
                fi
            done
            if [[ "${done_count}" -eq "${n}" ]]; then
                break
            fi
            now_sec=$(date +%s)
            if (( now_sec - wait_start_sec >= MAX_WAIT_SEC )); then
                echo "[exp] ERROR: P2P run timed out after ${MAX_WAIT_SEC}s (${done_count}/${n} done)" >&2
                exit 1
            fi
            sleep 0.2
        done
        end_ns=$(date +%s%N)
        p2p_elapsed="$(awk -v s="${start_ns}" -v e="${end_ns}" 'BEGIN { printf "%.3f", (e - s) / 1e9 }')"

        if [[ -n "${TCPDUMP_PID}" ]]; then
            kill -INT "${TCPDUMP_PID}" 2>/dev/null || true
            wait "${TCPDUMP_PID}" 2>/dev/null || true
            echo "[exp] Saved packet capture: ${PCAP_FILE}"
        fi
        stop_bg_processes

        for i in $(seq 1 "${n}"); do
            verify_sha1 "${TMP_DIR}/p2p_out_p${i}.bin"
        done
        echo "p2p,${n},${run_id},${FILE_SIZE_MB},${US_MBPS},${UI_MBPS},${DMIN_MBPS},${p2p_elapsed}" >> "${CSV_FILE}"
        echo "[exp] P2P N=${n} run=${run_id}: ${p2p_elapsed}s (SHA-1 verified)"
        rm -f "${TMP_DIR}"/p2p_out_*.bin "${TMP_DIR}"/p2p_done_*
    done
done

# Restore ownership of generated deliverables so non-root tools (Wireshark, plot.py) can open them.
if [[ -n "${SUDO_USER:-}" ]]; then
    chown "${SUDO_USER}:${SUDO_USER}" "${CSV_FILE}" 2>/dev/null || true
    if [[ -f "${PCAP_FILE}" ]]; then
        chown "${SUDO_USER}:${SUDO_USER}" "${PCAP_FILE}" 2>/dev/null || true
    fi
fi

echo "[exp] Complete! Results saved to ${CSV_FILE}"
