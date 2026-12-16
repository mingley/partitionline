# Kafka ListOffsets retries and consumer leader lookups

On 16 December 2026, a single `Consumer::end_offsets` call for 4,096
partitions timed out after 30 seconds. The ordinary RF1 listener accepts
1,024 partition entries per request by default. It closed the connection
on the oversized request. Each new TCP connection succeeded, so reconnect
backoff alone could not slow the retries.

## What to do

- With the default operator, split lookups into groups of at most 1,024
  entries per request. For larger groups start `operator serve` with
  `--max-request-partitions 4096`. This also changes the per-request cap
  for Fetch and Produce. It leaves the number of journals and storage
  budgets alone. Repeat the flag at each restart.
- On the [updated client](https://github.com/mingley/partitionline/commit/2a6f667e3c1bc2b14df00fc3d73184b7006c0afd),
  unresolved ListOffsets batches and scalar transport retries now honor
  `ConsumerConfig::retry_backoff`, starting at 100 ms and doubling up to
  1 second by default. A wakeup interrupts the wait. A zero base disables
  the pause. Completed keys keep their original positions.
- [Later Consumer retries](retry/README.md) recover a lost single-leader
  ListOffsets request above 1,024 keys by paging the remaining lookups.
  The first request still uses the full batch. A lower broker cap can
  still cause a timeout. The historical counts below predate paging.

## Connection and correctness checks

With the [original RF1 operator](../rf1-fetch-pages-20261216/builds.json)
fixed, the [oversized probe](oversize.py) counted **3,700 connections before
and 35 after** in one run per client. Both timed out. The [raw counts](oversize.json)
include the readiness probe, topic creation and client connections on fresh
listeners. Every accepted connection was joined. This measures retry work
during a failure. It gives no successful throughput ratio.

With the [new request budget](https://github.com/mingley/partitionline/commit/51acf1a3da6181fe203c7606c26e90d5ab010d6e)
set to 4,096 and `--max-stores 1`, the [same driver](leader_offsets.rs)
completed all 12 calls. Two client builds × two ListOffsets modes × three
cache states returned **49,152 verified offsets**. Each empty partition
returned zero in the original query order. [Raw calls](limit.json) contain
wall time, total poll time, longest poll and poll count. Each case ran once.
Written partitions, large append sets and loaded servers remain untested here.

The [process tests](../../../../partitionline-broker/tests/operator_server.rs)
also exercise invalid flags, the exact cap, an over-limit request after a
restart without the flag and a fresh successful call. [Client socket tests](../../../../tests/consumer_fetch_semantics.rs)
exercise dropped replies, wakeup, the original timeout and a partial retry
that sends just the failed key.

## Successful end_offsets calls

The client skips repeat lookups for metadata misses. It avoids allocating
temporary errors during cache probes and yields every 1,024 inspected
positions on a mixed pass. The [unit tests](../../../../src/consumer.rs)
cover all-missing and sparse lists. The timing benefit is **inconclusive**.

[CPU 4](cpu-4.csv.gz) used broker CPU 3. [CPU 1](cpu-1.csv.gz) used broker
CPU 0. Each cell below compares previous → updated in microseconds, lower
is better. Ratios divide previous p50 by updated p50.

| Client CPU | 1,024 keys | p50 µs | p99 µs | p50 ratio [95% interval] |
| --- | --- | --- | --- | --- |
| 4 | Cold | 1,320 → 1,284 | 4,215 → 1,978 | 1.028 [0.967, 1.149] |
| 4 | Mixed | 1,284 → 1,273 | 2,507 → 3,051 | 1.009 [0.927, 1.095] |
| 4 | Warm | 555 → 527 | 824 → 3,244 | 1.053 [0.948, 1.145] |
| 1 | Cold | 1,313 → 1,217 | 3,706 → 1,994 | 1.079 [0.984, 1.139] |
| 1 | Mixed | 1,167 → 1,092 | 3,507 → 3,092 | 1.069 [0.998, 1.133] |
| 1 | Warm | 548 → 506 | 1,368 → 1,925 | 1.083 [0.990, 1.159] |

The [driver](offsets.py) verified 4,320 timed calls and 2,655,936 results
including single-key controls. Each call uses a new connected consumer.
Cold starts without cached leaders, warm loads `alpha` first, and mixed
loads `bravo` then alternates keys from both. Topics have 4,096 and 2,048
partitions respectively. Connection, preload, result checks and close are
outside the timer. Poll time includes time descheduled during a poll.

The [report](offset_report.py) shows every case, including a second process
of the updated binary. For each case and placement all six orders occur four
times. Each process does six calls per block after three warmups. The
percentile intervals use 2,000 paired resamples of 24 whole blocks. P99
is the second-largest of 144 calls per process. A second copy of the new
binary had a mixed p99 of 17.16 ms on CPU 1. The machine was shared with other
checks on separate CPUs. Keep the warm-tail regressions open. These are
serial client diagnostics on RF1. Java, librdkafka, matched-load latency
and sustained throughput were outside this probe.

## Reproduce

Run from the repository root. The [shared replay](../rf1-fetch-pages-20261216/README.md#reproduce)
also documents the tools and long-poll comparison. The live mode builds
the pinned versions and uses new private directories.

```bash
python3 -B docs/evidence/perf/consumer-leader-lookups-20261216/offset_report.py
cargo test --locked --test consumer_fetch_semantics -- list_offsets
cargo test --locked --manifest-path partitionline-broker/Cargo.toml --test operator_server
K=/path/to/kafka_2.13-4.4.0 bash docs/evidence/perf/rf1-fetch-pages-20261216/replay.sh limits
```
