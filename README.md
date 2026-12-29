# p2p-share — Simple Peer-to-Peer File Sharing Application

A BitTorrent-inspired P2P file sharing application implemented in **Python 3.10+ (standard library only for networking)** for the Computer Networks course project, evaluated against a Client-Server baseline inside Linux network namespaces with `tc` bandwidth shaping.

## Project Structure

```text
p2p-share/
├── AGENTS.md                 # Conventions for AI agents
├── PROTOCOL.md               # Wire framing, messages, .meta & CSV spec
├── README.md                 # This file
├── common/
│   ├── protocol.py           # Length-prefixed TCP framing (send_msg / recv_msg)
│   └── chunker.py            # File chunking, SHA-1 metadata, thread-safe FileStorage
├── tracker/
│   └── tracker.py            # Multi-threaded peer tracker (REGISTER/GET_PEERS/LEAVE)
├── peer/
│   └── peer.py               # Parallel downloads, Rarest First, Tit-for-Tat (10s/30s)
├── baseline/
│   ├── cs_server.py          # Multi-threaded Client-Server baseline server
│   └── cs_client.py          # Baseline client with timing & SHA-1 verification
├── scripts/
│   ├── setup_netns.sh        # Create br0 + 7 namespaces (ns_tracker, ns_seed, ns_p1..5)
│   ├── set_bw.sh             # Directional tc tbf shaping (upload on eth0, download on veth)
│   ├── cleanup.sh            # Tear down namespaces, bridge, and stray processes
│   ├── run_experiment.sh     # Automated CS vs P2P benchmark + tcpdump capture
│   └── demo_tmux.sh          # 6-pane tmux launcher for 5-minute live demo
├── analysis/
│   └── plot.py               # Plot measured (error bars) vs theoretical curves (300 DPI)
├── results/                  # benchmark.csv and comparison_plot.png
└── pcap/                     # p2p_4peers.pcap packet capture
```

## Prerequisites (Linux / WSL2)

```bash
sudo apt-get update
sudo apt-get install -y python3 python3-matplotlib python3-pandas iproute2 tcpdump iperf3 tmux
```

Make shell scripts executable once:

```bash
chmod +x scripts/*.sh
```

## Quick Start

### 1. Live 5-Minute Demo (1 command)

```bash
sudo ./scripts/demo_tmux.sh
```

This creates the bridge and namespaces, shapes upload/download bandwidth (`u_s=2mbit`, `u_i=2mbit`, `d_min=10mbit`), generates a 15 MB test file, and opens a 6-pane `tmux` session with the tracker, seeder, and 4 leechers showing progress bars, piece rarity, and `[TFT]` unchoke cycles.

Verify integrity after completion:

```bash
sha1sum /tmp/p2p_demo/demo_15mb.bin /tmp/p2p_demo/p*_out.bin
```

### 2. Automated Benchmark (CS vs P2P) + Packet Capture

```bash
sudo ./scripts/run_experiment.sh
```

Quick smoke test with smaller parameters:

```bash
sudo env FILE_SIZE_MB=5 RUNS=1 PEER_COUNTS="1 2 3" ./scripts/run_experiment.sh
```

Results are saved to `results/benchmark.csv`, and packets for `N=4, run=1` are captured to `pcap/p2p_4peers.pcap`.

### 3. Plot Results vs Theory

```bash
python3 analysis/plot.py --input results/benchmark.csv --output results/comparison_plot.png
```

This generates a 300 DPI plot comparing **Client-Server** and **P2P** measured distribution times (mean ± std error bars) against Kurose & Ross Section 2.5 theoretical curves, and prints a formatted summary table to the terminal.

### 4. Cleanup

```bash
sudo ./scripts/cleanup.sh
```

## Verifying `tc` Bandwidth Direction

```bash
sudo ./scripts/setup_netns.sh
sudo ./scripts/set_bw.sh ns_seed 2mbit 10mbit
sudo ./scripts/set_bw.sh ns_p1   1mbit 10mbit

# Upload from ns_seed -> ns_p1 should measure ~2 Mbps
sudo ip netns exec ns_p1 iperf3 -s -1 >/dev/null 2>&1 &
sleep 0.5
sudo ip netns exec ns_seed iperf3 -c 10.0.0.11 -t 10

# Upload from ns_p1 -> ns_seed should measure ~1 Mbps
sudo ip netns exec ns_seed iperf3 -s -1 >/dev/null 2>&1 &
sleep 0.5
sudo ip netns exec ns_p1 iperf3 -c 10.0.0.1 -t 10
```

## Key Algorithms

- **Rarest First:** `select_rarest_chunk()` in `peer/peer.py` counts how many connected peers own each missing non-in-flight chunk and picks the minimum availability count (random tie-break).
- **Tit-for-Tat (BEP 3):** `_tft_loop()` and `_run_tft_cycle()` in `peer/peer.py` unchoke the top 3 interested peers every 10 seconds and perform 1 optimistic unchoke every 30 seconds. Disable with `--no-tft` for debugging.
- **Directional `tc`:** `scripts/set_bw.sh` applies upload limits (`u_s`, `u_i`) on `eth0` egress *inside* each namespace and download limits (`d_min`) on `veth_<ns_name>` egress *on the host bridge side*.
