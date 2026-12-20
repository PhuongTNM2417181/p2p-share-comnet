#!/usr/bin/env bash
# Create Linux bridge br0 (10.0.0.0/24) and 7 isolated namespaces
# matching PROTOCOL.md: ns_tracker, ns_seed, ns_p1..ns_p5.
set -euo pipefail

if [[ "${EUID}" -ne 0 ]]; then
    echo "Please run as root (sudo $0)" >&2
    exit 1
fi

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
"${SCRIPT_DIR}/cleanup.sh"

BRIDGE="br0"
ip link add "${BRIDGE}" type bridge
ip addr add 10.0.0.254/24 dev "${BRIDGE}"
ip link set "${BRIDGE}" up

# Namespace-to-IP mapping defined in PROTOCOL.md.
declare -A NS_IPS=(
    ["ns_tracker"]="10.0.0.10"
    ["ns_seed"]="10.0.0.1"
    ["ns_p1"]="10.0.0.11"
    ["ns_p2"]="10.0.0.12"
    ["ns_p3"]="10.0.0.13"
    ["ns_p4"]="10.0.0.14"
    ["ns_p5"]="10.0.0.15"
)

ORDERED_NS=(ns_tracker ns_seed ns_p1 ns_p2 ns_p3 ns_p4 ns_p5)

for ns in "${ORDERED_NS[@]}"; do
    ip_addr="${NS_IPS[$ns]}"
    veth_host="veth_${ns}"
    # Temporary name before moving into namespace and renaming to eth0.
    veth_ns="tmp_${ns}"

    ip netns add "${ns}"
    ip link add "${veth_host}" type veth peer name "${veth_ns}"

    # Attach host end to bridge br0.
    ip link set "${veth_host}" master "${BRIDGE}"
    ip link set "${veth_host}" up

    # Move peer end into namespace as eth0 and assign IP.
    ip link set "${veth_ns}" netns "${ns}"
    ip netns exec "${ns}" ip link set "${veth_ns}" name eth0
    ip netns exec "${ns}" ip link set lo up
    ip netns exec "${ns}" ip addr add "${ip_addr}/24" dev eth0
    ip netns exec "${ns}" ip link set eth0 up

    echo "[setup_netns] Ready: ${ns} -> ${ip_addr}/24 (${veth_host} <-> eth0)"
done

echo "[setup_netns] All namespaces connected to ${BRIDGE} (10.0.0.0/24)."
