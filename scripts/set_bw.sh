#!/usr/bin/env bash
# Shape upload (u_i / u_s) and download (d_i / d_min) bandwidth for a namespace.
#
# Usage:
#   sudo ./scripts/set_bw.sh <ns_name> <upload_rate> <download_rate>
# Example:
#   sudo ./scripts/set_bw.sh ns_p1 2mbit 10mbit
#
# Why tc is placed on TWO DIFFERENT interfaces (critical for matching theory):
#   - UPLOAD   (traffic leaving namespace)  -> egress on eth0 INSIDE <ns_name>
#   - DOWNLOAD (traffic entering namespace) -> egress on veth_<ns_name> ON HOST
# tc TBF (Token Bucket Filter) works reliably on egress queues without needing IFB.
set -euo pipefail

if [[ "${EUID}" -ne 0 ]]; then
    echo "Please run as root (sudo $0 ...)" >&2
    exit 1
fi

if [[ $# -ne 3 ]]; then
    echo "Usage: $0 <ns_name> <upload_rate> <download_rate>" >&2
    exit 1
fi

NS_NAME="$1"
UPLOAD_RATE="$2"
DOWNLOAD_RATE="$3"
VETH_HOST="veth_${NS_NAME}"

# Burst and latency tuned for 1-100 Mbps lab links so TCP does not stall.
BURST="32kb"
LATENCY="400ms"

# Replace (or install) upload limit on egress of eth0 INSIDE the namespace.
ip netns exec "${NS_NAME}" tc qdisc replace dev eth0 root tbf \
    rate "${UPLOAD_RATE}" burst "${BURST}" latency "${LATENCY}"

# Replace (or install) download limit on egress of veth_<ns_name> ON THE HOST (bridge side).
tc qdisc replace dev "${VETH_HOST}" root tbf \
    rate "${DOWNLOAD_RATE}" burst "${BURST}" latency "${LATENCY}"

echo "[set_bw] ${NS_NAME}: upload=${UPLOAD_RATE} (eth0 egress), download=${DOWNLOAD_RATE} (${VETH_HOST} egress)"
