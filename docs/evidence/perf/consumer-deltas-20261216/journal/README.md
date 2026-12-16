# RF1 journal reads with Java and librdkafka

**16 December 2026 — retain the existing broker implementation.**
An experimental read path reduced the RF1 process's Linux `syscr`
counter from six to four per scan on all 288 timed scans. Only one
of four throughput intervals excluded 1. Its repeat using the identical
binary included 1. On CPUs 0/1 the slowest Java scan rose from 139 to
224 ms. There is no consistent end-to-end win here.

| Broker / reader CPUs | Fixed reader | Trial / original rate [95%] | Second trial process / original [95%] | Original → trial scan p50 ms |
| --- | --- | --- | --- | --- |
| 3 / 4 | librdkafka 2.16.0 | 1.014 [0.940, 1.099] | 1.005 [0.925, 1.098] | 8.257 → 7.804 |
| 3 / 4 | Java 4.4.0 | 1.065 [0.886, 1.279] | 0.999 [0.821, 1.202] | 16.900 → 16.670 |
| 0 / 1 | librdkafka 2.16.0 | 1.035 [1.002, 1.069] | 1.032 [0.994, 1.073] | 8.037 → 7.984 |
| 0 / 1 | Java 4.4.0 | 0.973 [0.633, 1.587] | 1.053 [0.779, 1.491] | 21.554 → 20.100 |

[3 / 4 scans](cpu4/scans.jsonl.gz) · [report](cpu4/report.txt) · [storage checks](cpu4/proof.json)

[0 / 1 scans](cpu1/scans.jsonl.gz) · [report](cpu1/report.txt) · [storage checks](cpu1/proof.json)

## What changed in the experiment

The [baseline](https://github.com/mingley/partitionline/commit/3cb21b9ad01e4fc036c238086da051286047a1c6)
reads a bounded payload into spare vector capacity. The [trial](trial.patch)
zeroes the destination before requesting the whole indexed payload for
direct reads over 32 KiB. Buffered recovery stays unchanged. The
[instrumented journal tests](observe.patch) saw six → two calls to Rust
`Read` per entry on a synthetic reader for both payload sizes. Both builds
also passed short reads, interruption, rollback, truncation and checksum
checks. Linux counts process read calls across a complete scan. The
synthetic count and kernel counter measure different operations.

The [driver](probe.py) ran three fresh RF1 processes in turn on one CPU
with a separate CPU for the reader. Each placement used a common producer
timestamp. The [fixture](../history.py) checked delivery receipts and
verified both stopped topics byte for byte, including Kafka batch CRCs.
Only `delta-large` was timed. A scan checked 32,768 records in two
uncompressed batches of 210,071 and 221,181 bytes on one partition.
Each reader used `read_uncommitted`, a 1 MiB partition limit and a
256-record poll cap. The [host and reader hashes](../builds.json)
match the parent study. Each proof file records the operator hashes.

Per reader and placement, four warmup blocks preceded 24 timed blocks.
Every order of the three processes ran four times. Each rate divides
verified records by total scan time. Percentile intervals resample
paired blocks 5,000 times without adjusting for multiple comparisons.
The reports include first delivery and maximum scan time. With 24
observations, p99 would be the maximum. These serial RF1 comparisons
leave offered-load latency, sustained rates, Apache and other brokers,
security, replication and independent hosts open.

## Replay

Run from the repository root. Verification uses Python 3.11+ and
`sha256sum`. Live runs also need [the parent study's tools](../README.md#reproduce),
Linux procfs, `taskset`, `patch` and the pinned Git history. The patches
apply to a temporary archive.

```bash
bash docs/evidence/perf/consumer-deltas-20261216/journal/replay.sh verify
K=/path/to/kafka_2.13-4.4.0 RDKAFKA_INCLUDE=/path/to/include/librdkafka \
  RDKAFKA_LIBRARY=/path/to/librdkafka.so \
  bash docs/evidence/perf/consumer-deltas-20261216/journal/replay.sh live
```
