# Benchmarks

Partitionline reads records **1.4 to 2.7 times as fast** as the faster of
Apache's Java client and librdkafka, across all 16 workloads in our latest
comparison. This page has the main results, what they do and do not show, and how to run them yourself.

- [Consumer](#consumer)
- [Producer](#producer)
- [Admin](#admin)
- [Experimental broker](#experimental-broker)
- [How far to trust these numbers](#how-far-to-trust-these-numbers)
- [Run your own](#run-your-own)
- [All studies](#all-studies)

## Consumer

Millions of records per second, higher is better. Each client read the same
records from the same Apache Kafka 4.4.0 broker.

| Records per batch | Records per poll | Partitionline | Java 4.4.0 | librdkafka 2.16.0 | Lead over the faster one |
|---:|---:|---:|---:|---:|---:|
| 1 | 256 | **3.34** | 1.59 | 2.13 | 1.6× |
| 1 | 8,192 | **3.45** | 1.71 | 1.67 | 2.0× |
| 64 | 256 | **8.17** | 2.77 | 4.79 | 1.7× |
| 64 | 8,192 | **8.82** | 6.15 | 5.02 | 1.4× |

Time until the first record arrived, in milliseconds. Lower is better.

| Records per batch | Records per poll | Partitionline | Java | librdkafka |
|---:|---:|---:|---:|---:|
| 1 | 256 | **3.50** | 4.44 | 7.80 |
| 1 | 8,192 | **3.27** | 6.16 | 9.66 |
| 64 | 256 | **2.05** | 3.31 | 16.17 |
| 64 | 8,192 | **3.51** | 4.74 | 14.17 |

Time to finish a scan when ten start every second, in milliseconds:

| | Median | p95 | p99 |
|---|---:|---:|---:|
| Partitionline | **38.7** | **64.4** | **182.2** |
| Java | 130.1 | 398.7 | 494.9 |
| librdkafka | 70.0 | 434.3 | 1,036.3 |

**Where it loses:** reading uncommitted records in batches of 64, 256 per poll,
the slowest 1% of first records took 64.7 ms, against 11.6 ms for Java.

<sub>16 December 2026, `read_committed`, medians of 24 scans per client on one
shared AMD EPYC virtual machine. [Full study][short-records].</sub>

## Producer

Records per second against librdkafka 2.15.0, sending 8 million 100-byte
records with `acks=1`. Higher is better.

| Setup | Partitionline | librdkafka | Ratio |
|---|---:|---:|---:|
| Plaintext | **7,280,980** | 3,879,019 | 1.9× |
| Plaintext, repeated the next day | **6,171,566** | 4,942,033 | 1.2× |
| LZ4 (one run) | **6,810,917** | 6,051,203 | 1.1× |
| Idempotent | **7,161,331** | 3,134,457 | 2.3× |
| TLS | **7,416,029** | 1,515,535 | 4.9× |
| SCRAM-SHA-256 | **6,811,539** | 3,982,324 | 1.7× |
| SCRAM-SHA-512 | **6,887,871** | 3,434,559 | 2.0× |
| OAUTHBEARER | **6,822,533** | 3,635,411 | 1.9× |

The two plaintext rows show how much one machine varies from day to day.

**Where it loses:** the time to acknowledge one record was slightly longer than
rust-rdkafka 0.39.0, at 62 µs against 58 µs for the median and 95 µs against
90 µs for p99.

<sub>24 to 28 August 2026, an older Partitionline version, Apple M4 Pro, Kafka
3.9.1. The producer has changed since and has not been compared again.
[Full log][history].</sub>

## Admin

Committed offsets listed per second for groups with 64 partitions:

| Setup | Partitionline | Java | Ratio |
|---|---:|---:|---:|
| Coordinator on the first broker | **72,443** | 32,286 | 2.2× |
| Coordinator on another broker | **58,416** | 27,065 | 2.2× |
| SASL over TLS, after an idle pause | **39,866** | 17,017 | 2.3× |

**Where it loses:** over TLS, the slowest 1% of calls took longer than Java's: 21
ms against 14 ms with 16 partitions, and by more in an earlier run.

<sub>4 December 2026, Apache Kafka 4.4.0. [Plaintext study][admin-offsets] ·
[TLS study][admin-tls].</sub>

## Experimental broker

Scanning 4,500 records, the broker in this repository served **1,053,662**
records per second against 507,927 for Apache Kafka, or 2.1× (95% interval 1.5
to 3.2).

Across the wider set of workloads it ranges from 0.8× to 1.8×, so it is
**not** faster overall. It also does less: one node, no replication, no
consumer groups. [4,500-record study][fetch-framing] ·
[wider set][short-records]

## How far to trust these numbers

- **They come from one machine at a time**, often a shared virtual machine.
  Single runs differ by 10 to 20%.
- **Client, broker and load shared that machine.** Your network and disks will
  change the result.
- **Our goal is 2× everywhere, and it is not met.** The consumer passes 2× in 6
  of 16 workloads, and in 2 of them once the margin of error is counted. The
  broker passes in none.
- **Nobody outside the project has reproduced them.** If you do, please
  [open an issue](https://github.com/mingley/partitionline/issues).

## Run your own

You need a [clone of the repository](https://github.com/mingley/partitionline),
stable Rust and a Kafka broker. **Use a test cluster:** these commands write
millions of records.

```sh
export KAFKA_BOOTSTRAP=127.0.0.1:9092
export KAFKA_TOPIC=plbench

export COUNT=1000000 WARMUP_SECS=0

cargo run --release --example admin            # create the topic
cargo run --release --example bench_produce    # write a million records
cargo run --release --example bench_fetch      # read them back

COUNT=10000 cargo run --release --example bench_latency    # time single sends
```

`bench_fetch` fails unless the topic holds exactly `COUNT` records, so start
from an empty topic each time. `bench_produce` warms up for two seconds unless
`WARMUP_SECS=0`, and those records stay in the topic.

### Settings

Set these as environment variables for `bench_produce` and `bench_fetch`. To
check them without running, pass `-- --print-config`.

| Applies to | Variable | Meaning |
|---|---|---|
| Both | `COUNT` | Records to send or read |
| | `PAYLOAD_BYTES` | Size of each value |
| | `PARTITIONS` | Partitions to use |
| | `WARMUP_SECS`, `MEASURE_SECS` | Run by time instead of count |
| Produce | `ACKS` | `0`, `1` or `-1` (all replicas) |
| | `LINGER_MS`, `BATCH_SIZE`, `BATCH_RECORDS` | Batching |
| | `COMPRESSION` | `none`, `gzip`, `snappy`, `lz4` or `zstd` |
| | `IDEMPOTENT` | `1` for the idempotent producer, with `ACKS=-1` |
| | `CONNECTIONS`, `MAX_IN_FLIGHT` | Parallel requests |
| | `BUFFER_MEMORY` | Producer buffer, in bytes |
| Fetch | `FETCH_MODE`, `GROUP_ID` | `manual` or `group`, and the group's name |
| | `MAX_POLL_RECORDS` | Records per poll |
| | `MAX_WAIT_MS`, `MIN_BYTES`, `MAX_BYTES` | Fetch request limits |
| | `ISOLATION` | `read_uncommitted` or `read_committed` |

### Compare with other clients

| Comparison | How |
|---|---|
| Produce, against librdkafka | `bash scripts/lab-a-produce.sh` alternates the clients and checks the broker's record count |
| Consume, against Java and librdkafka | Follow the commands in the [short records study][short-records] |

### Get a result worth sharing

1. Build with `--release` and close other programs.
2. Start each run with a fresh broker and an empty topic.
3. Alternate the clients, and run each at least three times.
4. Report the median and the spread, never the best run.
5. Use the same record size, batching, `acks` and compression for every client.
6. Record the versions, hardware and exact commands.

### Find out where time goes

```sh
bash scripts/perf-profile.sh --cell produce --only cpu -- \
  ./target/release/examples/bench_produce
```

This records a CPU profile with `samply`, `perf` or macOS `sample`, whichever
you have.

## All studies

Each folder has the method, raw summary and commands to repeat it.

| Question | Study |
|---|---|
| How does the consumer compare across batch and poll sizes? | [Short records][short-records] |
| Does `read_committed` cost anything? | [Isolation levels][poll-window] |
| How fast are group offset lookups? | [Admin offsets][admin-offsets] |
| How fast is group assignment? | [Sticky assignment][sticky] |
| How fast does the broker serve a Fetch? | [Fetch framing][fetch-framing] |
| How fast does the broker restart? | [Catch-up and restart][catchup] |

Everything else is in the [evidence folder][evidence] and the
[old benchmark log][history].

[short-records]: https://github.com/mingley/partitionline/blob/c884f84744dee8fbbd07e96a4251143a07a56115/docs/evidence/perf/short-records-20261216/README.md
[poll-window]: https://github.com/mingley/partitionline/blob/c884f84744dee8fbbd07e96a4251143a07a56115/docs/evidence/perf/poll-window-20261204/README.md
[admin-offsets]: https://github.com/mingley/partitionline/blob/c884f84744dee8fbbd07e96a4251143a07a56115/docs/evidence/perf/admin-live-coordinator-20261204/README.md
[admin-tls]: https://github.com/mingley/partitionline/blob/c884f84744dee8fbbd07e96a4251143a07a56115/docs/evidence/perf/admin-sasl-renewal-20261204/README.md
[sticky]: https://github.com/mingley/partitionline/blob/c884f84744dee8fbbd07e96a4251143a07a56115/docs/evidence/perf/sticky-balance-20261205/README.md
[fetch-framing]: https://github.com/mingley/partitionline/blob/c884f84744dee8fbbd07e96a4251143a07a56115/docs/evidence/perf/fetch-framing-20261216/README.md
[catchup]: https://github.com/mingley/partitionline/blob/c884f84744dee8fbbd07e96a4251143a07a56115/docs/evidence/perf/rf1-catchup-20261204/README.md
[evidence]: https://github.com/mingley/partitionline/tree/c884f84744dee8fbbd07e96a4251143a07a56115/docs/evidence
[history]: https://github.com/mingley/partitionline/blob/c884f84744dee8fbbd07e96a4251143a07a56115/docs/benchmark.md
