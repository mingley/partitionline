# Benchmarks

Compared with the faster of Apache's Java client and librdkafka, Partitionline:

- **reads 1.4 to 2.7 times as fast**, across 16 workloads
- **writes 1.1 to 1.2 times as fast**, across five setups

This page has the main results, what they do and do not show, and how to run
them yourself.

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

Millions of records per second, higher is better. Each client sent 5 million
100-byte records over one connection to the same Apache Kafka 4.4.0 broker.

| Setup | Partitionline | Java 4.3.1 | librdkafka 2.15.0 | Lead over the faster one |
|---|---:|---:|---:|---:|
| Plaintext | **1.97** | 1.63 | 1.26 | 1.2× |
| LZ4 | **1.32** | 1.18 | 0.94 | 1.1× |
| Idempotent | **1.54** | 1.31 | 1.02 | 1.2× |
| TLS | **1.81** | 1.58 | 0.95 | 1.1× |
| SCRAM-SHA-256 | **1.90** | 1.61 | 1.04 | 1.2× |

Partitionline also used the least CPU in every setup.

**Where it does not lead:** treat LZ4 as about level with Java. Another run of
the same code that day measured 1.82 million against Java's 1.83 million. In an
August test of an older version, one acknowledged record took slightly longer
than with rust-rdkafka 0.39.0: a median of 62 µs against 58 µs.

<sub>31 December 2026, `acks=1` (`acks=all` for idempotent), medians of nine
rounds on one 4-core Intel Xeon virtual machine shared with the broker.
[Full study][producer-peers] · [August log][history].</sub>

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

Records per second against Apache Kafka 4.4.0, higher is better. **Synced**
means both wait for the disk before they acknowledge, our default. **Not
synced** means neither does, Kafka's default and our
[`--sync os`](https://github.com/mingley/partitionline/blob/main/docs/broker-operations.md#sync-mode).

| Workload | Ours, synced | Kafka, synced | Ours, not synced | Kafka, not synced |
|---|---:|---:|---:|---:|
| Write, 10 records per batch | **60,900** | 10,300 | **288,000** | 106,000 |
| Write, 4 clients, 16 KB batches | **723,000** | 128,000 | **2,120,000** | 1,200,000 |
| Write, 1 KB records | **596,000** | 198,000 | 496,000 | **697,000** |
| Send and wait, 16 clients | **21,700** | 13,800 | **60,900** | 42,000 |
| Send and wait, 1 client | **3,900** | 2,600 | **8,400** | 7,700 |
| Read, 1 client | 5,310,000 | 5,550,000 | 5,680,000 | 5,600,000 |
| Read, 4 clients | 11,920,000 | 12,330,000 | 12,420,000 | 12,050,000 |

**Where it loses:** reads are only level, and four readers cost about 20% more
CPU than with Kafka. Kafka is faster at 1 KB writes without a sync, because our
client sends them in small pieces. While four clients read, our slowest 1% of
writes take 7 to 11% longer. It also does less: one node, no replication, no
consumer groups.

<sub>1 January 2027, medians of five rounds on one 4-core Intel Xeon virtual
machine shared with the clients. Kafka is rarely run synced: it relies on
replicas instead. [Full study][broker-kafka] · older studies:
[4,500-record scans][fetch-framing], [short records][short-records].</sub>

## How far to trust these numbers

- **They come from one machine at a time**, often a shared virtual machine.
  Single runs differ by 10 to 20%.
- **Client, broker and load shared that machine.** Your network and disks will
  change the result.
- **Our goal is 2× everywhere, and it is not met.** The producer reaches it
  in none of its five setups. The consumer reaches it in 6 of 16 workloads, and
  in 2 of them once the margin of error is counted. The broker reaches it
  for some small writes and for no reads.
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
| Produce, against Java and librdkafka | Follow the commands in the [producer study][producer-peers] |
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
| How does the producer compare, with and without TLS, SCRAM and LZ4? | [Producer comparison][producer-peers] |
| Does `read_committed` cost anything? | [Isolation levels][poll-window] |
| How fast are group offset lookups? | [Admin offsets][admin-offsets] |
| How fast is group assignment? | [Sticky assignment][sticky] |
| How does the broker compare with Apache Kafka? | [Broker comparison][broker-kafka] |
| How fast does the broker serve a Fetch? | [Fetch framing][fetch-framing] |
| How fast does the broker restart? | [Catch-up and restart][catchup] |

Everything else is in the [evidence folder][evidence] and the
[old benchmark log][history].

[short-records]: https://github.com/mingley/partitionline/blob/c884f84744dee8fbbd07e96a4251143a07a56115/docs/evidence/perf/short-records-20261216/README.md
[producer-peers]: https://github.com/mingley/partitionline/blob/a67137130a499676babb1fbcdfd64db4a6758e2d/docs/evidence/perf/producer-peers-20261231/README.md
[poll-window]: https://github.com/mingley/partitionline/blob/c884f84744dee8fbbd07e96a4251143a07a56115/docs/evidence/perf/poll-window-20261204/README.md
[admin-offsets]: https://github.com/mingley/partitionline/blob/c884f84744dee8fbbd07e96a4251143a07a56115/docs/evidence/perf/admin-live-coordinator-20261204/README.md
[admin-tls]: https://github.com/mingley/partitionline/blob/c884f84744dee8fbbd07e96a4251143a07a56115/docs/evidence/perf/admin-sasl-renewal-20261204/README.md
[sticky]: https://github.com/mingley/partitionline/blob/c884f84744dee8fbbd07e96a4251143a07a56115/docs/evidence/perf/sticky-balance-20261205/README.md
[broker-kafka]: https://github.com/mingley/partitionline/blob/ab2d72d20544cbdca3dc990810923003195e1516/docs/evidence/perf/broker-kafka-20270101/README.md
[fetch-framing]: https://github.com/mingley/partitionline/blob/c884f84744dee8fbbd07e96a4251143a07a56115/docs/evidence/perf/fetch-framing-20261216/README.md
[catchup]: https://github.com/mingley/partitionline/blob/c884f84744dee8fbbd07e96a4251143a07a56115/docs/evidence/perf/rf1-catchup-20261204/README.md
[evidence]: https://github.com/mingley/partitionline/tree/c884f84744dee8fbbd07e96a4251143a07a56115/docs/evidence
[history]: https://github.com/mingley/partitionline/blob/c884f84744dee8fbbd07e96a4251143a07a56115/docs/benchmark.md
