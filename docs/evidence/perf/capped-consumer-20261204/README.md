# Capped Rust Kafka consumer throughput on Apache Kafka and Partitionline RF1

On RF1 with 64-record batches and 1 MiB Fetch pages, the packaged 0.2.2
candidate delivered **3,741,329 verified records/s**, up from **2,216,063**
on tagged 0.2.1. Java delivered 2,181,691 and native librdkafka 3,468,017.
Median time inside polls after the first delivery fell from 0.468 ms to
0.081 ms. The complete scan includes assignment, first Fetch and every
offset and payload check.
[Client change](https://github.com/mingley/partitionline/commit/d813b3b318673873448471fda5ac04d1cc1ee996) ·
[Exact builds](builds.json) · [Raw scans](scans.jsonl.gz)

## Compare clients with the broker fixed

The candidate, tagged 0.2.1, Apache Java 4.4.0 and native librdkafka 2.16.0
each verified 240/240 measured scans. Published Rust 0.2.0 verified 215/240.
The 25 other attempts reached the five-second lifecycle cutoff. The
1,175 completed scans verified **5,287,500** offsets and payloads.
The table shows median verified records/s over 30 attempts per cell.
Failures receive zero throughput credit. A count in parentheses marks an
incomplete cell. [Measured outcomes, scan and poll tails](summary.json)

| Fixed server | Records/batch | Fetch cap | Published 0.2.0 | Tagged 0.2.1 | Candidate 0.2.2 | Java 4.4.0 | Native C |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Apache 4.4.0 | 1 | 64 KiB | 40,415 | 1,242,528 | 1,545,575 | 654,765 | 1,321,282 |
| Apache 4.4.0 | 1 | 1 MiB | 1,628,632 | 1,562,352 | 2,230,125 | 1,136,627 | 1,585,198 |
| Apache 4.4.0 | 64 | 64 KiB | 2,209,107 | 2,296,977 | 3,574,517 | 1,651,793 | 2,114,843 |
| Apache 4.4.0 | 64 | 1 MiB | 2,133,278 | 2,010,864 | 3,248,587 | 1,716,218 | 2,556,210 |
| Partitionline RF1 | 1 | 64 KiB | 4,369 (17/30) | 1,293,508 | 1,747,919 | 582,885 | 1,606,152 |
| Partitionline RF1 | 1 | 1 MiB | 6,200 (18/30) | 1,357,045 | 1,792,463 | 1,113,486 | 1,445,484 |
| Partitionline RF1 | 64 | 64 KiB | 74,507 | 2,620,536 | 5,125,016 | 2,233,610 | 3,288,426 |
| Partitionline RF1 | 64 | 1 MiB | 41,923 | 2,216,063 | 3,741,329 | 2,181,691 | 3,468,017 |

| Fixed server | Records/batch | Fetch cap | Candidate / 0.2.0 | Candidate / 0.2.1 | Candidate / Java | Candidate / native C |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Apache 4.4.0 | 1 | 64 KiB | 38.24× (30.54–40.84) | 1.24× (1.07–1.56) | 2.36× (1.73–3.36) | 1.17× (0.97–1.40) |
| Apache 4.4.0 | 1 | 1 MiB | 1.37× (1.24–1.45) | 1.43× (1.32–1.54) | 1.96× (1.21–3.05) | 1.41× (1.27–1.76) |
| Apache 4.4.0 | 64 | 64 KiB | 1.62× (1.14–1.85) | 1.56× (1.09–1.77) | 2.16× (1.37–2.48) | 1.69× (1.21–2.13) |
| Apache 4.4.0 | 64 | 1 MiB | 1.52× (1.46–1.59) | 1.62× (1.56–1.70) | 1.89× (1.42–2.40) | 1.27× (1.09–1.39) |
| Partitionline RF1 | 1 | 64 KiB | 400.04×† | 1.35× (1.20–1.41) | 3.00× (2.37–4.58) | 1.09× (1.00–1.18) |
| Partitionline RF1 | 1 | 1 MiB | 289.13×† | 1.32× (1.29–1.43) | 1.61× (1.24–2.58) | 1.24× (1.15–1.44) |
| Partitionline RF1 | 64 | 64 KiB | 68.79× (3.19–125.92) | 1.96× (1.75–2.04) | 2.29× (1.89–2.60) | 1.56× (1.30–1.76) |
| Partitionline RF1 | 64 | 1 MiB | 89.24× (7.35–92.45) | 1.69× (1.58–1.75) | 1.72× (1.29–2.68) | 1.08× (0.95–1.16) |

Parentheses give paired 95% bootstrap intervals. A dagger marks a baseline
with timeouts. The candidate had the highest median in the eight workloads.
All eight intervals against tagged 0.2.1 and Java excluded a tie. Six of
eight against native C excluded a tie. The producer, broker, history, Fetch
bytes and durability settings were fixed within each comparison.
[All intervals and distributions](summary.json)

### The 69× target

The fully completed RF1 batched 1 MiB cell reached **89.24×** the 0.2.0
median in this run. The paired interval was **7.35–92.45×**. Published
0.2.0 had a bimodal scan distribution and its median moved substantially
between runs. Against the earlier fixed numerical baseline of 204,687
records/s in this cell, 3,741,329 is **18.28×**. The RF1 batched 64 KiB
cell reached **68.79×** its contemporaneous baseline (3.19–125.92×), and
**122.11×** the earlier fixed 41,969. Neither cell establishes a repeatable
69× client gain across the matrix.
[Earlier 0.2.0 measurements](../client-fetch-pages-20261203/README.md#verified-readback-matrix)

The **broker** target is 6,598,608 records/s on the original Java-written
history and Python/librdkafka readback. Its latest verified result remains
1,155,494, or 12.08× the historical 95,632. The Rust consumer change
does not participate in that clock.
[Original broker measurement and remaining gap](../rf1-fetch-readback-20261203/README.md)

## Why capped delivery got faster

In 16 baseline diagnostic scans of RF1 with 64-record batches and a 1 MiB
page, the first Fetch queued 4,500 records. The next 17 polls read from
that queue. Median time was 0.446 ms to enqueue the records, 0.362 ms to
drain them in later polls and 0.108 ms to update later-poll metrics.
The diagnostic build timed these stages separately from the qualification.
[Diagnostic samples](diagnosis.json) · [Instrumentation](profile.patch)

The client previously looked up the same topic and partition for each
record it enqueued or drained. It now moves consecutive records with one
queue lookup per bounded slice or run, reuses its storage, and updates queue
progress before yielding. A response that fits the caller's poll cap can
return directly when the pending and paused sets are empty. Buffered polls
collect per-topic record and payload totals as records leave the queue.
Headers count toward the buffer charge. Topic byte metrics count keys
and values. Tests exercise pauses, interleaved topics, poll limits, offset
order and both byte counts.
[Implementation and regression tests](https://github.com/mingley/partitionline/commit/d813b3b318673873448471fda5ac04d1cc1ee996)

## Tail-latency repeat

In the five-client comparison, Apache with 64-record batches and a 64 KiB
page had a 67.489 ms candidate p99, up from 13.739 ms. With 30 attempts
those values are the maxima. A separate balanced run compared the two
Rust client builds alone on copies of the same stored histories. It used
200 measured scans per client and cell, with ten warmups. Both builds
verified all 3,200 measured scans (14.4 million offsets and payloads).
Apache's 64-record, 64 KiB p99 was 4.598 ms for the candidate and 8.796 ms
for tagged 0.2.1 in this repeat. RF1 single-record batches at 64 KiB still
had a higher candidate p99. [Tail samples](tails.jsonl.gz) · [Summary](supplement.json)

| Fixed server | Records/batch | Fetch cap | 0.2.1 p95 / p99 ms | 0.2.2 p95 / p99 ms |
| --- | ---: | ---: | ---: | ---: |
| Apache 4.4.0 | 1 | 64 KiB | 10.324 / 15.510 | 7.078 / 9.905 |
| Apache 4.4.0 | 1 | 1 MiB | 3.900 / 9.434 | 3.135 / 6.375 |
| Apache 4.4.0 | 64 | 64 KiB | 3.560 / 8.796 | 1.762 / 4.598 |
| Apache 4.4.0 | 64 | 1 MiB | 3.211 / 5.419 | 1.902 / 2.812 |
| Partitionline RF1 | 1 | 64 KiB | 4.073 / 5.649 | 3.682 / 6.582 |
| Partitionline RF1 | 1 | 1 MiB | 4.168 / 6.186 | 3.327 / 6.060 |
| Partitionline RF1 | 64 | 64 KiB | 2.152 / 3.190 | 1.182 / 1.469 |
| Partitionline RF1 | 64 | 1 MiB | 2.245 / 2.705 | 1.446 / 2.366 |

## Compare brokers with the reader fixed

With the Rust candidate fixed, RF1 delivered **1,792,463** records/s on
single-record batches and 1 MiB pages. Apache delivered **2,230,125**.
The RF1/Apache ratio was 0.80× (0.78–0.89). First delivery and subsequent
polls are available separately for each reader.
[All fixed-reader broker comparisons](summary.json)

A separate Python diagnostic sent identical Kafka Fetch v6 requests to
both brokers. It measured the interval from sending the request through
receiving the complete reply, then verified offsets, high watermark,
batch boundaries and the SHA-256 of all returned batch bytes against that
server's stopped log. It ran ten warmup and thirty measured scans per
server and case. With 1 MiB pages, one RPC delivered the entire history.
The single-record case had a median 0.941 ms of RPC time on RF1 and
1.081 ms on Apache. This isolates an established version-6 read. The
public consumer also performs assignment, negotiates versions and decodes
records. Profile the first real Fetch and its preceding metadata exchanges
before changing the broker journal or frame size again.
[Verified wire scans](wire.json.gz) · [RPC tails](supplement.json) · [Wire replay](wire.py)

| Fixed Fetch v6 | Records/batch | Fetch cap | Total RPCs in 30 scans | Median scan RPC time ms | RPC p95 / p99 ms |
| --- | ---: | ---: | ---: | ---: | ---: |
| Apache 4.4.0 | 1 | 64 KiB | 150 | 6.441 | 4.761 / 7.011 |
| Apache 4.4.0 | 1 | 1 MiB | 30 | 1.081 | 5.063 / 5.935 |
| Apache 4.4.0 | 64 | 64 KiB | 30 | 1.057 | 4.343 / 7.365 |
| Apache 4.4.0 | 64 | 1 MiB | 30 | 1.235 | 4.723 / 4.864 |
| Partitionline RF1 | 1 | 64 KiB | 150 | 1.346 | 0.503 / 1.047 |
| Partitionline RF1 | 1 | 1 MiB | 30 | 0.941 | 3.964 / 4.379 |
| Partitionline RF1 | 64 | 64 KiB | 30 | 0.185 | 0.885 / 4.326 |
| Partitionline RF1 | 64 | 1 MiB | 30 | 0.226 | 1.063 / 2.110 |

The study covers warm, single-partition plaintext histories on one host.
Sustained saturation, broker replication, groups, authenticated traffic,
compression and independent-host repeats remain open.

## What was measured

Each timed scan starts just before direct assignment and ends after checking
partition, offset and payload for all 4,500 records. Before timing, every
reader checks low watermark 0 and high watermark 4,500. A fresh consumer
uses read-uncommitted isolation, disabled auto-commit, a 256-record poll
limit, Fetch minimum 1 byte and maximum wait 10 ms. Aggregate and
per-partition Fetch limits are equal. Batch CRC checking is enabled.
The Rust program calls the public `Consumer::fetch` API. Java uses
`KafkaConsumer.poll` and native C uses the high-level librdkafka consumer
queue. The same three drivers ran in the earlier framing study.
[Rust, Java and C drivers](../client-fetch-pages-20261203/) ·
[Apache Kafka consumer configuration](https://kafka.apache.org/44/configuration/consumer-configs/)

One independent librdkafka producer wrote each history to each broker.
It verified 18,000 receipts, including the partition, offset and bytes.
The four histories use RF1, min ISR 1, acks=1, one in-flight request and
uncompressed batches, with retries and idempotence disabled. Apache
used `log.flush.interval.messages=1`. The RF1 operator synchronized its
journal before acknowledgement. The two batch layouts contain 4,500
single-record batches or 70 batches of 64 plus one of 20.
[Producer receipts](receipts.json) · [Stored bytes and batch counts](layout.json) ·
[Apache settings](../rf1-client-broker-20261203/server.properties) · [RF1 binary](operator.json)

On one Linux x86-64 VM, brokers shared CPU 3 and readers shared CPU 4.
The host had four vCPUs of quota. Only one scan ran at a time. Each
workload used ten warmup and thirty measured rounds. In five-round
blocks each client occupied every position, and the order of the two
servers alternated across measured rounds. The five-second watchdog
includes setup and close. Each failed attempt earns zero throughput.
Latency percentiles use successful attempts, with failures counted
separately. With 30 samples p99 and p99.9 select the slowest completed
scan. Paired 95% intervals resample five-round blocks 10,000 times.
[Host and schedule](host.json) · [Raw attempts](scans.jsonl.gz) ·
[Summary and comparisons](summary.json)

## Reproduce the comparison

From the repository root, set `KAFKA_DIST` to the extracted Apache Kafka
4.4.0 distribution. Use Rust stable, OpenJDK 21, a C compiler, Python and
two available Linux CPUs. The distribution used here has archive SHA-256
`5d46df16e8dbd228fed83c3e6fc4306916cf3d9156184a7fc2462e9ad9711a7d`.
The build records the crate, executable, shared library and JAR checksums.
[Build identities](builds.json) · [Apache distribution](../../client/apache-4.4.0-20261203/README.md)

```bash
repo=$PWD
work=$(mktemp -d)
driver="$repo/docs/evidence/perf/client-fetch-pages-20261203"
git worktree add --detach "$work/client" 709369cbe768c20f685e25269cf6d19cc33895c7
git worktree add --detach "$work/server" ac90a1b9855874161caa7ac977234a8ab1863f7d
cargo package --locked --manifest-path "$work/client/Cargo.toml" --target-dir "$work/package"
cargo install --locked --bin operator --path "$work/server/partitionline-broker" \
  --target-dir "$work/broker-build" --root "$work/install"
curl -fsSL https://static.crates.io/crates/partitionline/partitionline-0.2.0.crate \
  -o "$work/published.crate"
curl -fsSL https://raw.githubusercontent.com/confluentinc/librdkafka/v2.16.0/src/rdkafka.h \
  -o "$work/rdkafka.h"
python3 -m venv "$work/venv"
"$work/venv/bin/pip" install --only-binary=:all: confluent-kafka==2.16.2
native_lib=$("$work/venv/bin/python" -c 'from pathlib import Path; import confluent_kafka as k; print(next((Path(k.__file__).resolve().parents[1]/"confluent_kafka.libs").glob("librdkafka*.so*")))')
BEFORE_REV=75986193a002b16a74e4a1a31fd83dfbaa30f50a \
  bash "$driver/build.sh" "$work/build" "$work/published.crate" \
  "$work/package/package/partitionline-0.2.2.crate" "$KAFKA_DIST" "$work" "$native_lib"
"$work/venv/bin/python" "$driver/run.py" "$KAFKA_DIST" "$work/build" \
  "$work/install/bin/operator" "$work/results" --broker-cpu 3 --client-cpu 4 \
  --warmups 10 --rounds 30
python3 "$driver/summarize.py" "$work/results/scans.jsonl.gz" > "$work/summary.json"
```

The [diagnostic patch](profile.patch) can be applied to `75986193` to
repeat the queue timings. Run its Rust reader on the same RF1 histories
with, for example, `scan-b64 4500 1048576 256` on standard input.
The qualification binaries use the uninstrumented sources.

To repeat the two controls, keep the consumer study's stopped data. The
scripts copy it, restart Apache on its original local quorum ports and
start an isolated RF1 process. Run them one at a time.

```bash
followup="$repo/docs/evidence/perf/capped-consumer-20261204"
"$work/venv/bin/python" "$followup/wire.py" "$KAFKA_DIST" "$work/install/bin/operator" \
  "$work/results" "$work/wire" --broker-cpu 3 --client-cpu 4
"$work/venv/bin/python" "$followup/tails.py" "$KAFKA_DIST" "$work/install/bin/operator" \
  "$work/results" "$work/build" "$work/tails" --broker-cpu 3 --client-cpu 4
python3 "$followup/supplement.py" "$work/tails/tails.jsonl.gz" "$work/wire/wire.json.gz"
```
