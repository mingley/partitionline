# Rust Kafka consumer Fetch throughput on Apache Kafka 4.4.0 and Partitionline RF1

The Rust client at `7b4f00a3` fixed unnecessary reconnects while reading a
fragmented response. On a fixed Apache Kafka 4.4.0 broker, with one record
per stored batch and 64 KiB Fetch pages, its verified median rose from
**40,102 to 1,248,791 records/s**. Complete-scan p99 fell from **1,045.83 ms
to 9.13 ms**. Java measured 657,435 records/s and native librdkafka measured
1,336,004 on the same history. A separate 32-scan trace on Apache counted
**110 TCP connections before the fix and 32 with the candidate**.
[Source change](https://github.com/mingley/partitionline/commit/7b4f00a32db6c919f8bfd8723911dbeb1b3a9e43) ·
[Connection counts](connections.json) · [Raw results](scans.jsonl.gz)

Across both brokers and four workloads the candidate, Java and librdkafka
each verified all **240/240** measured scans. Published Rust 0.2.0 verified
211/240 and the previous main verified 210/240. All 59 other measured
attempts hit the five-second lifecycle watchdog. In total, 1,141 complete
scans checked 5,134,500 record offsets and payloads. All attempts,
including warmups, remain in the raw data.

## Verified readback matrix

Rates below are median records/s over 30 attempts per cell. A failed
attempt earns zero complete-scan credit. A parenthesized count gives the
number verified when a cell timed out. Every cell without a count completed
30/30. The 0.2.0 build comes from crates.io. “Before fix” is main at
`8e807843`. Each comparison keeps the server, stored bytes and workload fixed
while changing the client.
[Exact builds](builds.json) · [Completed-scan rates, failures and tails](summary.json)

| Fixed broker | Records/batch | Fetch limit | Rust 0.2.0 | Before fix | Rust candidate | Java 4.4.0 | Native librdkafka |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Apache 4.4.0 | 1 | 64 KiB | 30,304 (29/30) | 40,102 | 1,248,791 | 657,435 | 1,336,004 |
| Apache 4.4.0 | 1 | 1 MiB | 1,601,828 | 1,654,080 | 1,720,694 | 1,299,225 | 1,681,857 |
| Apache 4.4.0 | 64 | 64 KiB | 2,283,597 | 2,420,887 | 2,305,603 | 2,186,789 | 2,833,115 |
| Apache 4.4.0 | 64 | 1 MiB | 2,066,090 | 2,020,448 | 1,979,846 | 1,435,296 | 2,583,196 |
| Partitionline RF1 | 1 | 64 KiB | 7,559 (19/30) | 0 (14/30) | 1,318,331 | 735,040 | 1,551,840 |
| Partitionline RF1 | 1 | 1 MiB | 0 (13/30) | 3,310 (16/30) | 1,471,596 | 1,335,921 | 1,547,970 |
| Partitionline RF1 | 64 | 64 KiB | 41,969 | 41,801 | 2,819,478 | 2,320,223 | 4,050,236 |
| Partitionline RF1 | 64 | 1 MiB | 204,687 | 41,912 | 2,353,865 | 2,206,168 | 3,565,608 |

| Fixed broker | Records/batch | Fetch limit | Candidate / 0.2.0 | Candidate / Java | Candidate / native librdkafka | Candidate scan p95 / p99 ms |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Apache 4.4.0 | 1 | 64 KiB | 41.21×† | 1.90× (1.75–2.23) | 0.94× (0.87–2.13) | 6.95 / 9.13 |
| Apache 4.4.0 | 1 | 1 MiB | 1.07× (1.04–1.27) | 1.32× (0.97–1.93) | 1.02× (0.97–1.08) | 5.38 / 5.57 |
| Apache 4.4.0 | 64 | 64 KiB | 1.01× (0.97–1.10) | 1.05× (0.97–2.07) | 0.81× (0.76–0.96) | 5.32 / 6.86 |
| Apache 4.4.0 | 64 | 1 MiB | 0.96× (0.92–1.02) | 1.38× (1.03–1.74) | 0.77× (0.74–0.93) | 9.32 / 11.16 |
| Partitionline RF1 | 1 | 64 KiB | 174.41×† | 1.79× (1.42–2.07) | 0.85× (0.79–1.32) | 5.55 / 6.00 |
| Partitionline RF1 | 1 | 1 MiB | undefined† | 1.10× (0.96–1.71) | 0.95× (0.93–0.98) | 4.68 / 5.50 |
| Partitionline RF1 | 64 | 64 KiB | 67.18× (2.89–69.01) | 1.22× (0.90–1.58) | 0.70× (0.66–0.74) | 2.16 / 6.17 |
| Partitionline RF1 | 64 | 1 MiB | 11.50× (1.61–56.64) | 1.07× (0.91–1.63) | 0.66× (0.59–0.69) | 7.64 / 15.18 |

Parentheses in the ratios give paired 95% bootstrap intervals on this VM.
A dagger marks a comparison with timeouts and no complete-cell interval.
A median of zero in the denominator leaves the ratio undefined. The
five-second cutoff and completed-only latency percentiles are recorded
separately. The 64-record history occupies 52,721 Kafka log bytes and fits
inside either page setting. The 4,500 single-record batches occupy 322,890
bytes.

### Fix the reader and compare servers

Each row pairs the same reader and configuration across the two servers.
RF1 and Apache exchange first position equally across measured rounds.
Ratios above one mean RF1 delivered more verified records/s.

| Records/batch | Fetch limit | RF1 / Apache with Rust candidate | With Java | With native librdkafka |
| ---: | ---: | ---: | ---: | ---: |
| 1 | 64 KiB | 1.06× (1.00–1.14) | 1.12× (0.92–1.56) | 1.16× (1.02–1.88) |
| 1 | 1 MiB | 0.85× (0.80–0.89) | 1.03× (0.55–1.59) | 0.92× (0.88–0.94) |
| 64 | 64 KiB | 1.22× (1.15–1.27) | 1.06× (0.85–2.12) | 1.43× (1.30–1.66) |
| 64 | 1 MiB | 1.19× (1.07–1.23) | 1.54× (0.78–2.26) | 1.38× (1.30–1.66) |

## Where the remaining gap is measurable

- The candidate's median exceeded Java's in all eight cells. The eight
  ratios range from 1.05× to 1.90×. Three paired intervals exclude one.
  Native librdkafka's median was higher in seven cells. On RF1 with
  64-record batches and 1 MiB Fetch pages, Rust delivered 2,353,865
  records/s and librdkafka 3,565,608. After first delivery, Rust took
  another 0.503 ms and librdkafka 0.228 ms at the median. Profile record
  delivery and buffering on that path with independent byte checks.
- The largest fully completed candidate-to-0.2.0 median gain was **67.18×**
  on RF1 with 64-record batches and 64 KiB Fetch pages. Its paired interval
  was 2.89–69.01×. On Apache with the same layout and a 1 MiB page, the
  candidate-to-0.2.0 ratio was 0.96× (0.92–1.02). The zero-credit
  174.41× result in the RF1 single-record, small-page cell includes 11
  baseline timeouts. These results leave the 69× client goal open.
- With the Rust candidate fixed, RF1 delivered 1,471,596 records/s on the
  single-record, 1 MiB workload. Apache delivered 1,720,694. Profile that
  full-page broker response separately from client delivery. The earlier
  **6,598,608 records/s** RF1 goal still uses the original Java-written,
  Python/librdkafka-verified clock. Its most recent fresh result was
  1,155,494 records/s.
  [Original broker clock and replay](../rf1-fetch-readback-20261203/README.md)

## Why the reader reconnected

In the six-round Apache pilot, before the fix, Rust delivered a median
38,600 records/s with a 64 KiB Fetch limit and one record per Kafka batch.
Five scans had a poll lasting more than 100 ms. On the same history with
a 1 MiB limit, the median was 1.39 million records/s. A diagnostic build
logged 71 unexpected-end-of-stream Fetch retries across 42 further small-page
scans. Thirty of those scans took more than 100 ms.
[Pilot samples](pilot-scans.jsonl.gz) · [Diagnostic counts and timings](diagnosis.json)

The idle watcher can read the next TCP or TLS bytes while the foreground
reader is between reads. The previous code examined the watcher's buffer as
if it began with a Kafka message length. A response already started by the
foreground reader could then cause a healthy connection to close. The new
code tracks the four-byte length and the remaining response body in socket
order, across both readers. Its loopback test splits a valid response inside
the length and inside the payload, then verifies both that response and the
following frame. The old revision failed at the first split. The fix passed
all 69 transport tests.
[Fix and regression test](https://github.com/mingley/partitionline/commit/7b4f00a32db6c919f8bfd8723911dbeb1b3a9e43) ·
[Apache Kafka wire framing](https://kafka.apache.org/44/design/protocol/)

The first combined run stopped during warmup when Rust 0.2.0 returned a
timeout on RF1 with single-record batches and a 1 MiB Fetch limit. Its 56
completed warmup scans remain available. The subsequent balanced comparison
records every timeout and uses a common five-second lifecycle limit.
[Interrupted warmup](interrupted-warmup.jsonl.gz) · [Timeout receipt](diagnosis.json)

In the separate syscall trace, each Rust binary read the same Apache
single-record history 32 times with 64 KiB pages. Each scan used a fresh
consumer and completed all 4,500 checks. The counts include real TCP
connect attempts to the broker across setup, assignment, scanning and
close. Traced timings are separate from the measured matrix.
[Trace results](connections.json)

## What the scan measures

Each process creates a fresh consumer for every scan. Before the clock starts,
it constructs the expected decimal payloads and verifies low watermark 0 and
high watermark 4,500. The clock covers direct assignment from offset zero,
every poll and the last byte and offset check. The poll limit is 256 records.
Both the aggregate and per-partition Fetch limits are 64 KiB or 1 MiB.
Every reader uses read-uncommitted isolation, Fetch minimum 1 byte, maximum
broker wait 10 ms and disabled auto-commit. Java and native librdkafka enable
CRC checks. Rust validates the Kafka record batch CRC on decode.

Java uses KafkaConsumer with byte-array deserializers. Rust uses the public
Consumer constructor, assign and fetch methods. C uses the high-level
librdkafka consumer queue and batch delivery. Each reader verifies partition,
contiguous offset and every payload byte. Kafka API versions are negotiated
by each client on the selected broker. Different implementations can return
different numbers of records from an individual poll.
[Rust reader](readback.rs) · [Java reader](Readback.java) · [Native reader](readback.c) ·
[Apache KafkaConsumer 4.4.0 source](https://github.com/apache/kafka/blob/4.4.0/clients/src/main/java/org/apache/kafka/clients/consumer/KafkaConsumer.java) ·
[librdkafka 2.16.0 API](https://github.com/confluentinc/librdkafka/blob/v2.16.0/src/rdkafka.h)

One librdkafka producer writes each single-partition history before any timed
reads. Settings include RF1, min ISR 1, acks=1, one in-flight request, no
compression, retries or idempotence. Every callback verifies its value,
partition and offset. Apache uses a single local KRaft broker and controller
with log.flush.interval.messages=1. The RF1 operator synchronizes its local
journal before acknowledging. The stored logs on each server contain either
4,500 one-record batches or 70 batches of 64 with a final batch of 20.
[Writer receipts](receipts.json) · [Stored batch layouts](layout.json) ·
[Apache server settings](../rf1-client-broker-20261203/server.properties)

On one Linux x86-64 AMD EPYC 9V74 VM with four vCPUs of quota, the two servers
used logical CPU 3 and readers used CPU 4. The Apache process used OpenJDK 21
with a 192–256 MiB heap. Each Java reader used a 96–128 MiB heap. The RF1
operator used one Tokio worker. Each Rust reader used one Tokio worker along
with its calling thread, on the same CPU. Only one client scan ran at a time.
Ten warmup rounds preceded 30 measured rounds per workload, reader and server.
Each client occupied each ordering position equally. The first server in
each pair alternated. Scanner processes stayed alive across rounds. The
runner reapplied the same fresh-consumer setup after any failed attempt.
[Host and schedule](host.json) · [Driver and broker startup](run.py)

A common five-second watchdog covers consumer setup, watermarks, scan and
close. A failure earns zero verified-scan throughput for that attempt.
Successful-scan percentiles use the completed scans only, with timeout counts
reported separately. With 30 observations, p99 and p99.9 select the slowest
completed scan. The complete-cell intervals resample matched five-round
blocks 10,000 times with seed 69. The raw data also retain assignment time,
first delivery, each poll's count and duration, and coarse process CPU ticks
for the whole client lifecycle. These loopback results cover warm disk
histories, plaintext, direct assignment and one partition. Sustained rates,
replicated or authenticated traffic, grouped reads, compression and
independent-host reproduction remain open.
[Raw scans](scans.jsonl.gz) · [Summary calculation](summarize.py) ·
[Benchmark contract](../../../internal/benchmark-contract.md)

## Reproduce on Linux

Run from the repository root with Rust stable, Java 21, a C compiler,
Python and strace. Choose two available
logical CPUs. The runner creates disposable broker directories and selects
free loopback ports. Point KAFKA_DIST at an extracted Apache Kafka 4.4.0
binary distribution. The measured distribution archive had SHA-256
`5d46df16e8dbd228fed83c3e6fc4306916cf3d9156184a7fc2462e9ad9711a7d`.
[Apache distribution and verification](../../client/apache-4.4.0-20261203/README.md)

```bash
repo=$PWD
work=$(mktemp -d)
evidence="$repo/docs/evidence/perf/client-fetch-pages-20261203"
git worktree add --detach "$work/candidate" 7b4f00a32db6c919f8bfd8723911dbeb1b3a9e43
cargo package --locked --no-verify --manifest-path "$work/candidate/Cargo.toml" \
  --target-dir "$work/package"
cargo install --locked --bin operator --path "$work/candidate/partitionline-broker" \
  --target-dir "$work/broker-build" --root "$work/broker-install"
curl -fsSL https://static.crates.io/crates/partitionline/partitionline-0.2.0.crate \
  -o "$work/published.crate"
curl -fsSL https://raw.githubusercontent.com/confluentinc/librdkafka/v2.16.0/src/rdkafka.h \
  -o "$work/rdkafka.h"
python3 -m venv "$work/venv"
"$work/venv/bin/pip" install --only-binary=:all: confluent-kafka==2.16.2
native_lib=$("$work/venv/bin/python" -c 'from pathlib import Path; import confluent_kafka as k; print(next((Path(k.__file__).resolve().parents[1]/"confluent_kafka.libs").glob("librdkafka*.so*")))')
bash "$evidence/build.sh" "$work/build" "$work/published.crate" \
  "$work/package/package/partitionline-0.2.1.crate" "$KAFKA_DIST" "$work" "$native_lib"
"$work/venv/bin/python" "$evidence/run.py" "$KAFKA_DIST" "$work/build" \
  "$work/broker-install/bin/operator" "$work/results" --broker-cpu 3 --client-cpu 4 \
  --warmups 10 --rounds 30 --trace-connections
python3 "$evidence/summarize.py" "$work/results/scans.jsonl.gz"
```

The three Rust builds use the same driver and distinct build directories.
The measured candidate linked the package archive from commit `7b4f00a3`.
The registry archive, candidate archive, binaries and native library have
recorded SHA-256 digests. The RF1 binary matches the previously tested
archive installation byte for byte.
[Build inputs and hashes](builds.json) · [RF1 binary identity](operator.json)
