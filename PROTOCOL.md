# PROTOCOL.md — P2P File Sharing Protocol Specification

This document defines the exact network topology, wire framing, message schemas, metadata format, and benchmark CSV format shared across all components of `p2p-share`.

---

## 1. Network Topology (Linux Network Namespaces)

Single Linux bridge `br0` on subnet `10.0.0.0/24` connecting 7 isolated namespaces:

| Namespace | Role | IP Address | Listening Port(s) | Host Bridge veth | Namespace if |
| :--- | :--- | :--- | :--- | :--- | :--- |
| `ns_tracker` | Tracker | `10.0.0.10` | `5000` (Tracker TCP) | `veth_ns_tracker` | `eth0` |
| `ns_seed` | Initial Seeder / CS Server | `10.0.0.1` | `6000` (P2P TCP), `5001` (CS TCP) | `veth_ns_seed` | `eth0` |
| `ns_p1` | Peer 1 / CS Client 1 | `10.0.0.11` | `6001` (P2P TCP) | `veth_ns_p1` | `eth0` |
| `ns_p2` | Peer 2 / CS Client 2 | `10.0.0.12` | `6002` (P2P TCP) | `veth_ns_p2` | `eth0` |
| `ns_p3` | Peer 3 / CS Client 3 | `10.0.0.13` | `6003` (P2P TCP) | `veth_ns_p3` | `eth0` |
| `ns_p4` | Peer 4 / CS Client 4 | `10.0.0.14` | `6004` (P2P TCP) | `veth_ns_p4` | `eth0` |
| `ns_p5` | Peer 5 / CS Client 5 | `10.0.0.15` | `6005` (P2P TCP) | `veth_ns_p5` | `eth0` |

### Bandwidth Shaping (`tc`) Direction
- **Upload limit (`u_s`, `u_i`):** egress `tc tbf` attached to `eth0` **inside** the namespace `<ns_name>`.
- **Download limit (`d_min`, `d_i`):** egress `tc tbf` attached to `veth_<ns_name>` **on the host bridge side**.

---

## 2. Wire Framing (TCP)

Every control and data message on both Peer ↔ Tracker and Peer ↔ Peer connections uses length-prefixed framing:

```text
+-------------------+---------------------+-------------------+------------------+
| total_len (4B BE) | header_len (4B BE)  | header (UTF-8 JSON)| payload (bytes)  |
+-------------------+---------------------+-------------------+------------------+
```

- `total_len`: unsigned 32-bit big-endian integer (`!I`), equal to `4 + header_len + len(payload)`.
- `header_len`: unsigned 32-bit big-endian integer (`!I`), byte length of the UTF-8 JSON header.
- `header`: JSON object containing at least `"type"`.
- `payload`: optional raw binary bytes (empty `b""` for control messages; raw chunk bytes for `PIECE`).

All reads use `recv_exact(sock, n)` to handle TCP stream fragmentation/partial reads. Clean EOF returns `None`.

---

## 3. Peer ↔ Tracker Protocol

Each tracker interaction is a short-lived TCP request/response (connection closes after response).

| Request `type` | Request Header Fields | Response `type` | Response Header Fields |
| :--- | :--- | :--- | :--- |
| `REGISTER` | `peer_id`, `ip`, `port` | `PEERS` | `peers`: `[{"peer_id", "ip", "port"}, ...]` (excludes requester) |
| `GET_PEERS` | `peer_id` | `PEERS` | `peers`: `[{"peer_id", "ip", "port"}, ...]` (excludes requester) |
| `HEARTBEAT` | `peer_id` | `OK` | `status`: `"ok"` |
| `LEAVE` | `peer_id` | `OK` | `status`: `"ok"` |
| *(invalid)* | — | `ERROR` | `message`: string |

---

## 4. Peer ↔ Peer Protocol

Persistent bidirectional TCP connection per peer pair.

| Message `type` | Header Fields | Payload | Description |
| :--- | :--- | :--- | :--- |
| `HANDSHAKE` | `peer_id`, `num_chunks` | empty | Exchanged immediately upon connection open. |
| `BITFIELD` | `bitfield`: list of `0`/`1` ints | empty | Sent after `HANDSHAKE` to announce owned chunks. |
| `HAVE` | `index`: int | empty | Broadcast to all connected peers after verifying a chunk. |
| `INTERESTED` | *(none)* | empty | Remote peer has at least one chunk we need. |
| `NOT_INTERESTED` | *(none)* | empty | We no longer need any chunk from the remote peer. |
| `CHOKE` | *(none)* | empty | Stop sending `PIECE` responses to this peer. |
| `UNCHOKE` | *(none)* | empty | Allow `REQUEST` messages from this peer to be served. |
| `REQUEST` | `index`: int | empty | Request chunk `index` (served only if unchoked or `--no-tft`). |
| `PIECE` | `index`: int | raw chunk bytes | Binary chunk payload matching SHA-1 in `.meta`. |

---

## 5. Baseline Client-Server Protocol

Used exclusively by `baseline/cs_server.py` and `baseline/cs_client.py`:
1. Server accepts TCP connection and spawns a worker thread.
2. Server sends 8-byte unsigned big-endian integer (`!Q`) equal to `file_size`.
3. Server streams raw file bytes in 64 KB chunks until EOF.
4. Client reads exactly `file_size` bytes, writes to `--output`, computes SHA-1, and prints elapsed time.

---

## 6. Metadata File Format (`.meta` JSON)

```json
{
  "filename": "test_20mb.bin",
  "file_size": 20971520,
  "chunk_size": 262144,
  "num_chunks": 80,
  "file_sha1": "da39a3ee5e6b4b0d3255bfef95601890afd80709",
  "hashes": [
    "<40-char lowercase SHA-1 hex for chunk 0>",
    "<40-char lowercase SHA-1 hex for chunk 1>"
  ]
}
```

- Default `chunk_size`: `262144` bytes (256 KB).
- Last chunk may be shorter than `chunk_size`.

---

## 7. Experiment Output CSV Format (`results/benchmark.csv`)

Header row (exact column order):

```csv
mode,num_peers,run_id,file_size_mb,us_mbps,ui_mbps,dmin_mbps,dist_time_sec
```

- `mode`: `"cs"` (Client-Server) or `"p2p"` (Peer-to-Peer).
- `num_peers`: integer `N` (e.g. `1`–`5`).
- `run_id`: integer trial number (e.g. `1`–`3`).
- `file_size_mb`: file size in MiB/MB used in the run.
- `us_mbps`: server/seeder upload limit in Mbit/s.
- `ui_mbps`: each leecher upload limit in Mbit/s.
- `dmin_mbps`: minimum peer download limit in Mbit/s.
- `dist_time_sec`: wall-clock distribution time (seconds) until **all `N` peers/clients** finish downloading.
