# Which Raft reply did the restart test delay?

Both original all-feature tests passed while the TCP proxy held an **empty
Append** reply. Waiting for the next reply on a route allowed a heartbeat
to consume the delay before the data arrived. These are Linux test runs
with real peer processes, separate from the RF1 Kafka listener.

| Revision | Voters | Entries in delayed exchange | Matched term/index | Proxy outcome |
| --- | --- | --- | --- | --- |
| `c37018d1` | 3 | 0 | 2/3 | dropped by the partition |
| `c37018d1` | 5 | 0 | 2/3 | dropped by the partition |
| `6489d59f` | 3 | 1 | 2/4 | socket write succeeded |
| `6489d59f` | 5 | 1 | 2/4 | socket write succeeded |

The [test proxy](../../../../partitionline-broker/tests/common/raft_runtime.rs)
now waits for a common committed prefix in one term after restart. It
submits the proposal once. The 800 ms hold applies to a successful
AppendReply on the same connection, RPC and log position as the exact
`reordered-late-ack` data entry. The test still checks the committed
term, index, type and payload on every voter. No broker runtime deadline
or election setting changed.

[Selected proxy receipts](pairs.jsonl) include the two complete frames in
hex for each row. The drop count comes from the full capture. Offline
verification checks frame lengths, CRC32C, RPCs, positions, delay and
data. A successful socket write alone cannot prove the owner consumed a
reply. The earlier [hosted NotLeader and Deadline failures](https://github.com/mingley/partitionline/actions/runs/49930141529/job/153891243095)
lack enough information to identify their causes.

## Verify or repeat

Run from the repository root with stable Rust, Python 3 and a clean checkout.
The first command only needs Python. The live check requires both profiles
to delay data and rejects a heartbeat. Keep capture directories separate.

```sh
check=docs/evidence/broker/raft-delayed-append-20261217/check.py
python3 -B "$check"
capture=$(mktemp -d)
PL_PEER_RUNTIME_SOURCE_SHA="$(git rev-parse HEAD)" \
PL_PEER_RUNTIME_CAPTURE_DIR="$capture" \
cargo test --locked --manifest-path partitionline-broker/Cargo.toml \
  --lib --all-features -- tcp_minority_partition_late_ack_image_restart_and_removal --test-threads=1
python3 -B "$check" "$capture"
```

The stored runs used Rust 1.100.1 on Linux x86-64. The test binary at
`c37018d1` ran the same filter and capture settings. A separate run of
the original integration tests delayed a heartbeat with three voters
and a data reply with five. The original behavior depended on ordering.
