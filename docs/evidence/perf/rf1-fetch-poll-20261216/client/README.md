# Client Fetch metrics and small polls

**16 December 2026.** [The updated consumer](https://github.com/mingley/partitionline/commit/76295a16917cb31bed3cbee4036b759e28e3d532)
reuses the table of records and bytes delivered per topic. Previously,
every nonempty poll replaced it and hashed all active topics again.
For tables with capacity below 1,024, clearing active counts and removing
idle topics in place saves that rebuild. Larger tables retain the existing
cooperative cleanup. The cutoff uses capacity because `HashMap::retain`
visits spare buckets too. A small table can keep spare capacity after
a subscription shrinks.

These scans isolate the client change. [RF1 long polls](../README.md)
and [preferred replica snapshots](../preferred/README.md) are measured separately.

## What changed for callers

With `max_poll_records = 1`, full-scan p50 fell 13–19% across four
batch and CPU combinations. At the 256-record cap every p50 interval
included a tie. No first-delivery p50 interval excluded a tie on either
CPU. **Tail results varied.** On CPU 0, for example, 64-record batches
at cap 256 went from 13.06 to 37.55 ms at p99. A separate invocation
of the same new executable gave 8.71 ms.

Each timing triple is **old / new / identical new executable** in ms.
The ratio divides old p50 by new p50, with a paired 95% interval.
The two placements ran on one shared Linux host.

| CPU | Records per batch | Poll cap | Full scan p50 | Full scan p99 | p50 ratio (95% interval) |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 0 | 1 | 1 | 5.55 / 4.83 / 4.63 | 6.94 / 14.65 / 14.52 | 1.15 (1.10–1.19) |
| 4 | 1 | 1 | 5.89 / 4.90 / 4.81 | 55.45 / 10.80 / 8.11 | 1.20 (1.09–1.37) |
| 0 | 1 | 256 | 1.73 / 1.72 / 1.75 | 2.65 / 3.95 / 2.67 | 1.01 (0.97–1.04) |
| 4 | 1 | 256 | 1.83 / 1.78 / 1.77 | 4.86 / 2.83 / 6.02 | 1.03 (0.98–1.06) |
| 0 | 64 | 1 | 25.31 / 20.94 / 20.94 | 119.47 / 104.92 / 77.56 | 1.21 (1.15–1.28) |
| 4 | 64 | 1 | 25.35 / 20.44 / 20.93 | 73.62 / 38.37 / 105.40 | 1.24 (1.20–1.27) |
| 0 | 64 | 256 | 4.81 / 4.90 / 4.84 | 13.06 / 37.55 / 8.71 | 0.98 (0.93–1.01) |
| 4 | 64 | 256 | 4.91 / 4.93 / 4.78 | 11.62 / 8.30 / 9.88 | 1.00 (0.97–1.04) |

[Raw scans](scans.csv.gz) · [First and full p50 and p99 with intervals](summary.json)
· [Driver](measure.py) · [Analysis](analyze.py)

## Replay

The [public client probe](../../fetch-framing-20261216/client/client_framing_probe.rs)
uses `Consumer::assign`, `seek` and repeated `fetch` calls against the same
pre-encoded Fetch v12 TCP fixture. Each scan makes one broker request in
read-uncommitted mode. Single-record batches contain 12,288 records per
scan. The 64-record batches contain 65,536. The driver checks every
partition, offset and value, the final position, request count and wire
version. The first clock ends when the first poll returns. The full clock
includes verification of the last record.

Each of 24 blocks rotates binary order and randomizes cell order. Each
process warms up with five scans and records eleven. Each CPU contributes
132 scans per binary and workload, leaving just two observations at or
above the nearest-rank p99. The analysis resamples 4,000 paired blocks
within CPU, keeping scans together. JSON pairs are p50 then p99. Ratio
triples are lower bound, point estimate and upper bound. With the same
executable the p50 control on CPU 0 at batch 1 and cap 1 still differed by
4%. Recheck on independent hosts. This experiment leaves production
brokers, concurrent arrivals, isolation under transactions, sustained load
and comparisons against Java, librdkafka and other clients open.

Verify from the repository root with Python and NumPy (2.3.5 here).
The [live launcher](replay.sh) needs Git history, Linux `taskset`, Rust
1.100.1 and locked dependencies. Set `CPU_A` and `CPU_B` to two allowed
CPUs. `BINS` can point to existing `client-before` and `client-after` binaries.

```bash
runner=docs/evidence/perf/rf1-fetch-poll-20261216/client/replay.sh
bash "$runner" verify
CPU_A=0 CPU_B=4 bash "$runner" live
```

The release builds used `bd36a034` then replaced only `src/consumer.rs`
with the version at `76295a16`. Executable SHA-256 values follow. Paths
and compiler settings can affect the hashes.

```text
afa18cd30427f72679eec984833dcad64d9c54fb7c5ca120c788080ebd0922bb  client-before
ea727eacb74184cc5fc3df2eb0cec4b1455eb8f2b244af566b5851ae3b97bdab  client-after
```
