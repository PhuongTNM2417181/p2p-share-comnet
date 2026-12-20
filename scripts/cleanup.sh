#!/usr/bin/env bash
# Remove all lab network namespaces, bridge br0, leftover veth interfaces,
# and stray background processes created by previous runs.
set -euo pipefail

if [[ "${EUID}" -ne 0 ]]; then
    echo "Please run as root (sudo $0)" >&2
    exit 1
fi

NAMESPACES=(ns_tracker ns_seed ns_p1 ns_p2 ns_p3 ns_p4 ns_p5)

# Stop leftover project processes without failing if none are running.
for pattern in "tracker/tracker.py" "peer/peer.py" "baseline/cs_server.py" "baseline/cs_client.py" "tcpdump -i br0"; do
    pkill -f "$pattern" 2>/dev/null || true
done

# Give terminated processes a moment to release sockets/interfaces.
sleep 0.2

# Delete each namespace if it exists.
for ns in "${NAMESPACES[@]}"; do
    if ip netns list | awk '{print $1}' | grep -qx "$ns"; then
        ip netns del "$ns" 2>/dev/null || true
    fi
    # Delete any orphaned host-side veth interface.
    if ip link show "veth_${ns}" >/dev/null 2>&1; then
        ip link del "veth_${ns}" 2>/dev/null || true
    fi
done

# Delete bridge br0 if it exists.
if ip link show br0 >/dev/null 2>&1; then
    ip link set br0 down 2>/dev/null || true
    ip link del br0 2>/dev/null || true
fi

echo "[cleanup] Done."
