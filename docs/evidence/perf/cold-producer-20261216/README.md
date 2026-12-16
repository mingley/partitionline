# Cold producer sends and repeated ListOffsets on Kafka 4.4.0

[Concurrent sends](https://github.com/mingley/partitionline/commit/b21d5d0d0425303dd9ebc51a2343b1403bdc3dde)
now reuse topic metadata that became available while waiting for the
producer's shared metadata socket. The first caller publishes its decoded
response before the next caller rechecks freshness and its deadline.
The [regression test](../../../../tests/mock_produce.rs) exercises a
1,025-partition reply, then introduces a second topic. Five overlapping
sends in two groups need one lookup per newly encountered topic.

The [shutdown follow-up](close/README.md) checks cancellation and measures
time from the last acknowledgement through close in separate 32-send runs.

## Scheduled burst results

Each row shows milliseconds from the scheduled start of a fresh producer.
Read the triples as **previous Rust / updated Rust / Java 4.4.0**. Lower
is better. The first column of timings measures when the whole burst
finished. The second includes each record separately.

| Placement | Sends per producer | Last acknowledgement p50 (ms) | Per-record p99 (ms) |
| --- | ---: | ---: | ---: |
| A | 1 | 6.98 / 5.01 / 19.29 | 67.53 / 50.87 / 48.05 |
| A | 8 | 6.55 / 3.98 / 18.81 | 37.20 / 52.61 / 90.80 |
| A | 32 | 12.73 / 2.48 / 18.19 | 52.28 / 54.00 / 36.80 |
| B | 1 | 2.31 / 2.52 / 17.26 | 48.34 / 73.75 / 75.75 |
| B | 8 | 4.91 / 2.50 / 22.88 | 131.80 / 98.28 / 135.67 |
| B | 32 | 27.31 / 8.00 / 19.65 | 163.50 / 78.08 / 72.56 |

For 32 concurrent sends, the updated-to-previous median ratio was
**0.195** (95% interval 0.169–0.234) on A and **0.293** (0.134–0.443)
on B. Against Java those ratios were 0.137 (0.118–0.159) and 0.407
(0.322–0.520). Per-record p99 exceeded Java's on both placements.
All six p99 intervals against Java include a tie. Even the median for
one send rose slightly against earlier Rust on B. **The 2× goal stays open.**

[Raw receipts and Java readbacks](receipts.tar.gz) cover **17,712 records**
including warmups. [Execution order and binary hashes](run.log) and
[all estimates and bounds](summary.json) include separate measurements of
setup, first delivery, completion after the barrier and time through close.

## What ran

- On 16 December 2026, [previous Rust](https://github.com/mingley/partitionline/commit/e5c5d7acffcfc277de62dcea720de9a628a390e8)
  and [updated Rust](https://github.com/mingley/partitionline/commit/c368df0708c6375a60fa0d5c7708cd91ac5e0b43)
  called [Producer::new and send](cold_send.rs). [KafkaProducer](ColdProducer.java)
  used a reused worker pool and waited for each future. Rust used a
  current-thread Tokio runtime. Each client ran in a fresh process per
  row, with a fresh producer on each trial. JVM startup was outside the timer.
- The [driver](run.py) started a fresh Apache Kafka 4.4.0 KRaft node per
  placement on Linux x86-64, AMD EPYC 9V74, a four-CPU quota and loopback.
  CPU affinity placed the client on CPU 0 and Kafka on 1–2 for A, then
  client on 4 and Kafka on 2–3 for B. B reversed the entire order.
  Each client and burst size used its own precreated one-partition RF1 topic.
- Records had 128 bytes, a null key and explicit partition 0. Both clients
  used plaintext, `acks=all`, idempotence off, one in-flight request per
  connection, no compression, zero linger, 16 KiB batches, 30 s delivery
  and request timeouts and 60 s max block. Java checked zero record retries.
  Rust checked all acknowledgements and zero Produce errors. A separate
  assigned Java consumer verified the exact offset, identity and full
  payload of every message from both clients.
- After 12 warmups, 60 launches were due at 40 ms intervals (25 bursts/s).
  A producer closed before the next trial started. Overruns count against
  subsequent scheduled times. Each record's latency is `release_ns + end_ns`,
  including setup, waiting for the barrier and any lateness. The burst
  uses the maximum across its records. The [analysis](analyze.py) keeps
  adjacent groups of six launches intact and resamples ten blocks per
  client independently 4,000 times with seed 7618. Arrays hold the nearest-rank
  estimate and the 2.5th and 97.5th bootstrap percentiles.
- These short sequential cohorts on one host have few independent tail
  samples. Worker and connection models, runtime scheduling and retry
  policies differ. Cold client latency leaves sustainable throughput under
  a shared p99 budget, warm producers, failure handling, replicated storage,
  authenticated sessions, librdkafka and other clients untested.

## Repeated offset queries

Apache Kafka [detects repeated topic-partitions](https://github.com/apache/kafka/blob/4.4.0/clients/src/main/java/org/apache/kafka/common/requests/ListOffsetsRequest.java#L119-L125)
and [returns INVALID_REQUEST](https://github.com/apache/kafka/blob/4.4.0/core/src/main/scala/kafka/server/ReplicaManager.scala#L1361-L1372).
The [Admin probe](check.py) seeded six records on fresh Apache and RF1
brokers and called `Admin::list_offsets` with earliest, latest, earliest
on partition 0. [Previous Rust got error 42 on Apache](result.txt) and
`[0, 6, 0]` on RF1. Updated Rust got `[0, 6, 0]` on both. RF1 still accepts
the raw repeated key. This remains a broker compatibility gap.

The client now batches distinct partitions by leader and sends subsequent
selectors in later rounds within the same timeout. Results preserve input
order. A [two-node test and a retry test](../../../../tests/client_api.rs)
check isolation, grouping and leader refresh. The extended
[digest-pinned suite](../../../../tests/broker_compatibility.rs) compiled.
The native checks here do not qualify those Docker cells.

## Reproduce

Run at the root of a full checkout. The first command verifies all captured
receipts, recomputes both studies and checks that the separate
[RF1 experiment](../rf1-empty-metadata-20261216/README.md) applies to its baseline.
Use Python 3.12 with NumPy 2.3.5 and enabled assertions. For live probes,
use Linux CPUs 0–4, Rust 1.100.1, cached locked dependencies, the repository
release profile, OpenJDK 21.0.12.1 and the
[pinned Kafka distribution](../../client/apache-4.4.0-20261203/receipt.json).
The [replay script](replay.sh) builds in separate temporary directories
and prints their location. Executable hashes can vary with build paths.

```bash
runner=docs/evidence/perf/cold-producer-20261216/replay.sh
bash "$runner" verify
K=/absolute/path/kafka_2.13-4.4.0 bash "$runner" client
```
