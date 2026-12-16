# Rust consumer Fetch framing

The client can reuse the attributes already checked during framing. The
uncompressed short-record visitor reads the count and timestamps directly
from the fixed header. Framing still validates batch size, magic, CRC and
compression. A partial final frame stays unread.

This experiment isolates [the client decoder](https://github.com/mingley/partitionline/blob/2170d814b09723247434e519eb821eacbae2b75b/src/protocol/records.rs)
by replacing only `src/protocol/records.rs` in `9c5262d0`. It uses the public
`Consumer::assign`, `seek` and `fetch` methods with an in-process loopback
broker serving a pre-encoded Fetch v12 page. It measures first delivery and
a complete scan from immediately before `fetch`, after seeking. The full
scan checks each partition, offset and decimal value. After stopping the
clock the harness verifies final position and one request for the page.

## Results on 16 December 2026

Each cell has 20 pairs of processes. Each process ran five warmups and 11
timed scans. Pair order alternated within each CPU placement. The table
reports the median of the 20 ratios of prior to new median elapsed time.
A value above 1 favors the change. p99 uses all 220 timed scans per build.
The [summary](summary.json) includes p50, p95 and p99 for both clocks and
95% intervals resampling pairs within placement.

| Records per batch | Poll cap | Isolation | First delivery | Full scan | Previous → new full p99 (ms) |
| ---: | ---: | --- | ---: | ---: | ---: |
| 1 | 256 | committed | 1.140× | 1.111× | 5.17 → 4.58 |
| 1 | 256 | uncommitted | 1.153× | 1.081× | 5.10 → 7.21 |
| 1 | 8192 | committed | 1.124× | 1.116× | 5.98 → 5.97 |
| 1 | 8192 | uncommitted | 1.112× | 1.104× | 9.17 → 5.50 |
| 64 | 256 | committed | 1.043× | 1.027× | 12.04 → 12.00 |
| 64 | 256 | uncommitted | 1.006× | 1.000× | 12.55 → 32.32 |
| 64 | 8192 | committed | 1.053× | 1.038× | 15.07 → 12.34 |
| 64 | 8192 | uncommitted | 1.043× | 1.014× | 15.29 → 10.25 |

All eight intervals for one-record batches excluded a tie. All four
64-record full-scan intervals included a tie. Each one-record page carried
12,288 records and each 64-record page carried 65,536. Compare builds
within each row. These uncompressed pages contained ordinary records.
The two isolation settings do not exercise transaction recovery.

### Tail check

The [follow-up](controls.json) rotated the two uncommitted 256-cap cases
through 24 process triplets per cell, including a second process of the
same candidate binary. The one-record scan ratio was 1.087× (1.043–1.146).
Its full p99 rose from 18.23 ms to 49.45 ms, with the identical binary at
35.50 ms. For batches of 64 it moved from 64.73 to 17.46 ms and the
identical binary measured 56.96 ms. These tails remain unresolved. Repeat
on dedicated hardware before treating this as a latency improvement.
The [3,520 primary scans](scans.csv.gz) and [1,584 control scans](controls.csv.gz)
include every timed observation.

## Replay

Use Linux, Python 3, `taskset`, Rust 1.100.1 and two available logical CPUs.
These release builds disabled LTO on a shared VM. [Build details and hashes](builds.txt)
and [consumer probe](client_framing_probe.rs). Run from the repository root
on the tested revision. Change CPU IDs 3 and 4 to match the host.

```bash
E=docs/evidence/perf/fetch-framing-20261216/client
gzip -cd "$E/scans.csv.gz" | python3 -B "$E/summary.py" | cmp - "$E/summary.json"
gzip -cd "$E/controls.csv.gz" | python3 -B "$E/summary.py" --controls | cmp - "$E/controls.json"
W=$(mktemp -d)
bash "$E/build.sh" "$W"
python3 -B "$E/run.py" "$W/client-perf-before" "$W/client-perf-after" 3 4 > "$W/scans.csv"
python3 -B "$E/controls.py" "$W/client-perf-before" "$W/client-perf-after" 3 4 > "$W/controls.csv"
python3 -B "$E/summary.py" < "$W/scans.csv"
python3 -B "$E/summary.py" --controls < "$W/controls.csv"
```

This isolates Rust client behavior. Compare live servers using the
[separate broker experiment](../README.md).
