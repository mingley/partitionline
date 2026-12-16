# RF1 ListOffsets compatibility and warm request latency

**16 December 2026.** For the standalone broker, add
`--list-offsets-mode kafka` to `operator serve` on each start. Keep the
default `legacy` mode while a Partitionline 0.2.0 client still requests
earliest and latest together. Upgrade those clients or split the query
before switching. The mode changes neither API advertisement nor storage.

## What changes on the wire

The [Java probe](ListOffsetsProbe.java) uses Kafka 4.4.0 request builders
and response parsing on a persistent TCP socket. It checks 14 deliberately
selected shapes for v1, v2 and v3, plus read committed on v2 and v3. The
fresh one-partition topic has six ordinary records and no transactions.
The probe sorts groups and rows for comparison while keeping duplicates
and empty groups visible. It checks the correlation ID, throttle, framing,
per-key errors, offset and timestamp. This does not assert byte ordering
or full Kafka conformance.

| Listener | Matching Java cases | [Published Rust 0.2.0](probe.rs) | [Rust with split requests](../cold-producer-20261216/cold_send.rs) |
| --- | ---: | --- | --- |
| [Previous RF1](wire/before.tsv) | 15/70 | `[0, 6]` | `[0, 6, 0]` |
| [RF1 default](wire/default.tsv) | 15/70 | `[0, 6]` | `[0, 6, 0]` |
| [RF1 Kafka mode](wire/kafka.tsv) | 70/70 | Error 42 | `[0, 6, 0]` |
| [Apache Kafka 4.4.0](wire/apache.tsv) | 70/70 | Error 42 | `[0, 6, 0]` |

The [Rust observations](wire/rust.tsv) cover two different calls.
The published client sends two selectors in one request. The updated
client asks for earliest, latest and earliest in one high-level call,
sending repeated keys in later rounds. All four runs verify the six seed
offsets. The 55 differences in legacy mode describe selected edge cases.
They do not estimate an application failure rate.

- Apache [detects repeated topic-partition pairs across the request](https://github.com/apache/kafka/blob/4.4.0/clients/src/main/java/org/apache/kafka/common/requests/ListOffsetsRequest.java#L118-L127).
  In Kafka mode RF1 returns `INVALID_REQUEST` (42) once per repeated pair,
  [before selector validation or partition lookup](https://github.com/apache/kafka/blob/4.4.0/core/src/main/scala/kafka/server/ReplicaManager.scala#L1361-L1374).
  A unique unsupported selector returns 35 before an unknown partition
  can return 3. [Error offsets and timestamps are both −1](https://github.com/apache/kafka/blob/4.4.0/core/src/main/scala/kafka/server/KafkaApis.scala#L738-L743).
- [Results are grouped by topic](https://github.com/apache/kafka/blob/4.4.0/core/src/main/scala/kafka/server/ReplicaManager.scala#L1459-L1465).
  Disjoint fragments keep their own results. Empty groups disappear.
  The request limits still count every original row. An embedded test
  checks that four input rows can produce a 63-byte response under a
  64-byte cap and a one-byte scan budget. A duplicate timestamp query
  never has to read the log.

For **client** timings and ambiguous reply handling see
[Admin and Consumer with 1, 64 and 1,024 keys](client/README.md).

## Warm latest-offset request

These are **broker** measurements. The Python driver issues the same
valid ListOffsets v3 latest query for partition zero to every server.
Each pair is **RF1 Kafka mode / Apache Kafka 4.4.0**. CPU is the driver
placement. Latency starts at the scheduled arrival and includes backlog.

| CPU | Offered/s | Verified/s | p50 µs | p99 ms | p99.9 ms |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 0 | 4,000 | 3,205 / 3,269 | 55.4 / 104.6 | 113.02 / 106.15 | 117.87 / 107.51 |
| 0 | 10,000 | 9,829 / 8,819 | 33.4 / 461.9 | 3.62 / 7.66 | 4.96 / 8.04 |
| 0 | 20,000 | 15,889 / 10,733 | 32.3 / 1,373.4 | 18.50 / 17.18 | 23.77 / 17.44 |
| 0 | 40,000 | 26,435 / 11,710 | 325.1 / 2,587.6 | 4.75 / 12.56 | 5.10 / 13.32 |
| 4 | 4,000 | 4,000 / 3,966 | 50.9 / 93.3 | 1.63 / 16.42 | 2.92 / 19.08 |
| 4 | 10,000 | 9,843 / 8,410 | 32.1 / 155.5 | 5.01 / 14.62 | 5.66 / 15.93 |
| 4 | 20,000 | 18,948 / 9,552 | 31.6 / 1,321.0 | 4.50 / 32.73 | 4.79 / 36.80 |
| 4 | 40,000 | 30,003 / 12,605 | 321.8 / 2,647.0 | 4.24 / 9.03 | 4.32 / 10.16 |

**The 2× goal stays open.** At 40,000 scheduled calls/s both brokers
fell behind. RF1 completed 2.26× (95% interval 2.05–2.49) and 2.38×
(2.09–2.68) Apache's rate in those short bursts. The p99 ratios were
0.38 (0.28–0.47) and 0.47 (0.11–0.64). The second interval crosses 0.50.
At 4,000/s both p50 ratios exceeded 0.50. RF1 p99 was higher on CPU 0
at 4,000 and 20,000/s. At 4,000/s the RF1 driver had a 118 ms gap
between being ready to issue a call and starting it. That delay remains
in the results. It cannot be attributed to broker processing.

These data do not establish sustained throughput at a common latency limit,
a speedup caused by the new mode, or leadership over other brokers.
For example, at 40,000/s Kafka mode versus the earlier RF1 had p99 ratios
of 0.99 (0.94–1.96) and 0.98 (0.23–4.13). The [full results](summary.json)
include the default listener, previous RF1 and all intervals. Repeat with
an independent load generator, longer runs, identical-binary controls,
a fixed latency budget, concurrent clients and additional brokers including
Redpanda. Replication, secure sessions, cold starts, mixed writes, multi-key
requests and recovery need separate measurements.

## Method and replay

[Driver](timing.py) and [analysis](analyze.py) use Linux loopback on an AMD
EPYC 9V74 with a shared four-CPU quota. The driver ran on CPU 0 with
servers on 1–2, then CPU 4 with servers on 2–3. Each placement used fresh
processes, a plaintext RF1 topic per server, a single warm connection per
server and one outstanding call. The [launcher](../rf1-discovery-20261216/verify.py)
sets one Tokio worker for RF1 and two active processors with a 384 MiB
heap for Apache KRaft. All servers shared their CPU pair. The driver
addressed one at a time. Memory use and persistence guarantees differ.
No write is timed.

There are 4,000 warmups per server followed by 24 blocks rotating rates
and servers. Each burst has 100 scheduled arrivals. Late calls queue
locally and are never dropped. Every reply must match the complete expected
frame including offset 6. All 76,800 timed replies passed. Verified rate
divides total completed calls by the sum of burst durations, each the
longer of 100 interarrival periods or the last completion time.
[CPU 0 samples](cpu-0.csv.gz) and [CPU 4 samples](cpu-4.csv.gz) retain
each due, send and completion time relative to the burst start.

The summary gives estimate, lower and upper 95% bounds from 4,000 paired
block bootstrap draws per placement (seed 4277). Quantiles use nearest
ranks. The 2,400 samples per cell give only three observations at or above
p99.9. These within-run bounds cannot quantify variation across hosts.
`max_driver_gap_us` measures the worst send delay after both the scheduled
arrival and prior completion, separately from existing backlog.

Verify the retained files from the repository root with Python and NumPy.

```bash
runner=docs/evidence/perf/rf1-list-offsets-20261216/replay.sh
bash "$runner" verify
```

Live modes need a full checkout, Rust, JDK 21, Apache Kafka 4.4.0 and
the unpacked [0.2.0 crate](https://crates.io/crates/partitionline/0.2.0).
The runner builds locked release binaries under a fresh temporary directory.
Set `PLACEMENTS` to match available Linux CPU IDs. Select `wire`, `timing`
or `all`. For a repeat with existing binaries, point `BINS` at a directory
containing the four files named below.

```bash
export K=/path/to/kafka_2.13-4.4.0
export PUBLISHED=/path/to/partitionline-0.2.0
export PLACEMENTS='0:1,2 4:2,3'
bash docs/evidence/perf/rf1-list-offsets-20261216/replay.sh all
```

Recorded with Rust 1.100.1, OpenJDK 21.0.12.1, Python 3.12.14 and NumPy
2.3.5. `before` used the same broker sources and lockfile as
`c28db249`. `after` used `f3683621`. `client` used `4b9f68b4`.
`offsets-020` linked cached release artifacts for the published crate
at `87eb1b82`. The replay builds that probe as a temporary example.
Build paths and linkage can change these SHA-256 values.

```text
667a20cdea9639ccc65f015df7db2389b934e9f41ca29762ef56e01382beec25  before
4544135c417b617b1af1e4624d3fe76a6cbbd53aa81d8dcd5040c9c9f55a6493  after
5813b7f83ee23a93d8903aae0f7e9561c8280127204ff80cdff4cc95f9fbe84d  client
372caa6771963dcd9fd6cae92e2cbf1547da1d9217820a3c935e7ac98461b5d7  offsets-020
```
