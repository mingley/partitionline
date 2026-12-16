# partitionline

Partitionline is an asynchronous Rust client for Apache Kafka. It provides
producer, consumer-group, transaction and Admin APIs. The same repository
contains an experimental [Kafka broker/server](https://github.com/mingley/partitionline/blob/544c387337aa073e6ae0b5ea3b502346f18b14fe/partitionline-broker/README.md)
and a [Schema Registry companion](docs/schema-companion.md).

[Run a client and broker locally](#run-the-client-and-broker-locally) ·
[Kafka API compatibility](docs/support.md#what-the-standalone-broker-accepts) ·
[Documentation and current work](docs/index.md#find-active-engineering-work-and-evidence)

[![ci](https://github.com/mingley/partitionline/actions/workflows/ci.yml/badge.svg)](https://github.com/mingley/partitionline/actions/workflows/ci.yml)
[![crates.io](https://img.shields.io/crates/v/partitionline.svg)](https://crates.io/crates/partitionline)
[![docs.rs](https://docs.rs/partitionline/badge.svg)](https://docs.rs/partitionline)

```toml
[dependencies]
partitionline = "0.2"
```

Cargo selects the latest published 0.2.x client. The
[registry](https://crates.io/crates/partitionline) and [API docs](https://docs.rs/partitionline)
cover published versions. See the [release guide](docs/RELEASE.md) for the
current candidate. To try it before publication, use a local checkout.

```toml
[dependencies]
partitionline = { path = "../partitionline" }
```

The [support matrix](docs/support.md) lists the Kafka APIs and behavior tested
with real clients and servers. The [roadmap](https://github.com/mingley/partitionline/blob/544c387337aa073e6ae0b5ea3b502346f18b14fe/docs/plan/next-work.md) tracks
production readiness and performance for both the client and broker.

Build with the latest stable Rust. The crate requires Rust 1.99 or newer,
and Ring needs a C toolchain for TLS builds. The examples assume a running
Kafka broker and existing topics.

## Produce

```rust,no_run
# async fn example() -> partitionline::Result<()> {
use partitionline::{ProduceRecord, Producer};

let producer = Producer::connect("127.0.0.1:9092").await?;
let md = producer
    .send(ProduceRecord::to("events").value(&b"hello"[..]))
    .await?;
println!("{}-{}@{}", md.topic, md.partition, md.offset);
producer.close().await?;
# Ok(())
# }
```

`send` waits for that record's delivery result. A successful `send_all` returns
the results for multiple records; on error, other accepted records may still be
delivered. `try_send` queues without waiting; `flush` can return before some
retries finish or miss delivery timeouts. Use `send` for
an individual delivery result. With `acks=0`, completion means the request was
written locally; the broker provides no acknowledgement or offset.

## Fetch

```rust,no_run
# async fn example() -> partitionline::Result<()> {
use partitionline::Consumer;

let mut consumer = Consumer::connect("127.0.0.1:9092").await?;
consumer.assign("events", 0, 0).await?;
let recs = consumer.fetch().await?;
# let _ = recs;
# Ok(())
# }
```

`fetch` and group `poll` return `ConsumerRecords`, with records grouped by
partition and the next offsets to commit. Share `poll` returns `ShareRecords`.
`assign_topic` assigns every partition. Use `seek`, `pause`, `resume`, and
`wakeup` to control fetching. Fetch talks to every partition leader, and
leader-epoch recovery uses OffsetForLeaderEpoch.

## Groups

```rust,no_run
# async fn example() -> partitionline::Result<()> {
use partitionline::{ConsumerConfig, ConsumerGroup};

let mut group = ConsumerGroup::join_topics(
    ConsumerConfig::bootstrap(["127.0.0.1:9092"]),
    "workers",
    ["orders", "payments"],
)
.await?;
let recs = group.poll().await?;
group.commit_with_metadata(recs.next_offsets()).await?;
group.leave().await?;
# Ok(())
# }
```

Classic range, sticky, cooperative-sticky (KIP-429), KIP-848
(`join_consumer` or [`join_consumer_with_assignor`](docs/guide.md#consumer-groups)),
and KIP-932 share groups (`ShareGroup::join` / `poll` /
`accept` / `release` / `reject`). `auto_offset_reset` is used when the group
has no committed offset (`Earliest` by default, unlike Java's `latest`).

## Transactions

```rust,no_run
# async fn example() -> partitionline::Result<()> {
use partitionline::{ProduceRecord, Producer, ProducerConfig};

let producer = Producer::new(
    ProducerConfig::bootstrap(["127.0.0.1:9092"]).transactional_id("orders-txn"),
)
.await?;
producer.init_transactions().await?;
producer.begin_transaction().await?;
producer
    .send(ProduceRecord::to("events").value(&b"hello"[..]))
    .await?;
producer.commit_transaction().await?;
producer.close().await?;
# Ok(())
# }
```

`transactional.id` implies idempotence. `send_offsets_to_transaction` takes
`TopicPartition`. `send_offsets_for_group` uses the group's
`ConsumerGroupMetadata` (see `examples/eos.rs`).

## Admin

```rust,no_run
# async fn example() -> partitionline::Result<()> {
use partitionline::{Admin, NewTopic};

let mut admin = Admin::connect("127.0.0.1:9092").await?;
admin
    .create_topics(&[NewTopic::new("events", 1, 1)], 30_000, false)
    .await?;
let topics = admin.list_topics_with(false).await?;
# let _ = topics;
admin.close().await?;
# Ok(())
# }
```

`Admin` includes topic, configuration, ACL, group, transaction, log-directory,
and quota operations. Supported versions and remaining gaps are listed in
[protocol support](docs/gaps.md).

## Configure

Use typed configuration builders:

```rust,no_run
use std::time::Duration;
use partitionline::{Acks, Compression, IsolationLevel, ProducerConfig, Sasl};

let _cfg = ProducerConfig::bootstrap(["127.0.0.1:9092"])
    .acks(Acks::All)
    .linger(Duration::from_millis(5))
    .compression(Compression::Lz4)
    .sasl(Sasl::scram_sha256("alice", "secret"));
let _iso = IsolationLevel::ReadCommitted;
```

Use `TlsConfig` for TLS and optional client certificates. SASL supports PLAIN,
SCRAM-SHA-256/512, OAUTHBEARER, and OIDC token acquisition. Automatic
reauthentication on existing client connections is still in progress; see
[token and session lifecycle](docs/auth-refresh.md). Compression supports gzip
(`zlib-rs` by default; see [gzip backends](docs/gzip-backend.md) for the
`default-features = false` `miniz_oxide` fallback), snappy, lz4, and optional
zstd (`features = ["zstd"]`). The default partitioner hashes keys with murmur2
and uses round-robin for records without keys. Opt-in `StickyPartitioner` is
available via `ProducerConfig::partitioner` while independent qualification
continues.

Defaults that differ from Java:

- `auto.offset.reset` is `Earliest` (Java `latest`)
- `allow.auto.create.topics` is `false` (Java consumer `true`)
- `delivery.timeout.ms` is 30s (Java 120s)
- `max.block.ms` is 30s (Java 60s)

`buffer.memory` (32 MiB) and `max.request.size` (1 MiB) match Java.
`retry.backoff.ms` / `reconnect.backoff.ms` / `connections.max.idle.ms` /
`metadata.max.age.ms` / `transaction.timeout.ms` match Java.
Authoritative defaults reference: [operator guide](docs/guide.md#defaults-that-differ-from-java).

See the [operator guide](docs/guide.md) for recipes and troubleshooting,
[published API docs](https://docs.rs/partitionline) for methods and options, and the
[migration guide](docs/migrate-from-rdkafka.md) for porting from rust-rdkafka.

## Capabilities

| Area | Support |
|---|---|
| Client APIs | Produce, fetch, groups, transactions, Admin, share groups |
| Compression | gzip, snappy, lz4; optional zstd |
| Security | TLS, mTLS, SASL PLAIN, SCRAM, OAUTHBEARER, OIDC |
| Diagnostics | Metrics snapshots and optional `tracing` spans |
| Schema formats | Separate companion adapters for Protobuf, Avro, and JSON Schema |

Kerberos is not implemented. The companion requires an
application-selected serializer. See [protocol support](docs/gaps.md) for
version ranges and remaining gaps.

## Run the client and broker locally

From a repository checkout, start the experimental single-node broker in one
terminal. It binds to loopback and stores its journals under `./broker-data`.

```sh
cargo run --locked --manifest-path partitionline-broker/Cargo.toml --bin operator -- \
  serve --data ./broker-data --listen 127.0.0.1:9092 \
  --advertise-host 127.0.0.1 --cluster local --broker-id 0
```

Once the server prints `ready`, open another terminal in the checkout.

```sh
cargo run --locked --example describe_cluster
cargo run --locked --example admin
cargo run --locked --example roundtrip
```

`describe_cluster` is read-only. Expect `cluster=local controller=0 brokers=1`
and `broker=0 host=127.0.0.1 port=9092`. Check this advertised address if
bootstrap works but later requests fail. `admin` creates the one-partition
topic `partitionline`. `roundtrip` produces a record and fetches its value
by the acknowledged offset. A fresh topic prints `ok partitionline-0@0 bytes=14`.
Stop the listener with Ctrl-C.

The broker defaults to 64 partition journals. To write to 128 partitions on
a fresh directory, add `--max-stores 128` to the server command and keep it on
restart. [Storage limits and Kafka error 56](docs/broker-operations.md#capacity)

For large offset lookups, RF1 accepts 1,024 partition entries per request
by default. See [request limits and Fetch timeouts](docs/broker-operations.md#request-limits-and-fetch-timeouts)
for lookups of up to 4,096 entries without increasing journal capacity.

For an existing Kafka cluster, set `KAFKA_BOOTSTRAP` and `KAFKA_TOPIC` on
the client commands. Group and transaction examples require a broker with
those APIs. To verify a stopped broker backup before restarting it, use
`operator snapshot-checksum`. [Recovery and rollback](docs/broker-operations.md#back-up-and-verify-a-stopped-kafka-server) · [Protocol support](docs/support.md)

## Examples

`produce`, `consume`, `group`, `kip848`, `txn`, `admin`, `describe_cluster`,
`sasl`, `oauth`, `tls`, `eos`, `offsets`, `share`, `wakeup`, `pause`, `metrics`,
`cooperative`, `intercept`,
`consume_intercept`.

## Performance

Our goal is the world's fastest production-ready Kafka client and broker.
Each must deliver **at least twice the verified throughput** at the same
latency budget and **at most half the latency** at the same load, against
the fastest applicable peer in every workload. Both targets remain open.
[Check the measured gaps](docs/benchmark.md#competitive-target) ·
[Java and librdkafka comparisons](https://github.com/mingley/partitionline/blob/0429837cff4cef8408db4f1c7af3e2312666b7bf/docs/evidence/perf/short-records-20261216/README.md) ·
[Compare peers and workloads](https://github.com/mingley/partitionline/blob/544c387337aa073e6ae0b5ea3b502346f18b14fe/docs/plan/performance-leadership.md#measuring-the-competitive-margin)

Classic Kafka consumer groups with different topic subscriptions now
balance across all eligible owners. A Rust and Java group that could
settle at six partitions versus two now reaches four each. Both clients
resumed at their committed offsets after planned coordinator elections.
For 8,192-partition assignments, the Rust candidate measured 1.41× to
5.02× Java across five shapes. [Group assignment throughput, p99 and real offset transfers](https://github.com/mingley/partitionline/blob/aaaf371819b96c72d7060667de5fff94ec87b3be/docs/evidence/perf/sticky-balance-20261205/README.md)

Applications using classic cooperative-sticky consumer groups can check the
cost of rejoining with a large assignment. With 65,536 owned partitions on
one topic, Partitionline serialized 82.23M entries/s and Apache Kafka 4.4.0's
Java client serialized 56.30M. Full-call p99 was 6.71 ms for Rust and 6.49 ms
for Java. The study includes small and shuffled groups, real coordinator
metadata and verified commits after resubscription.
[Consumer-group throughput, latency and reproduction](https://github.com/mingley/partitionline/blob/3501f9538f9b48bf6f506fc1d3917309d44bde89/docs/evidence/perf/group-subscription-20261204/README.md)

A group-lag monitor can reuse one `Admin` for repeated committed-offset
reads. On the same 64-partition group, the 0.2.2 candidate verified
72,443 offsets/s against Java Admin's 32,286 when the Kafka bootstrap
broker coordinated the group. On two Kafka brokers with a remote group
coordinator the medians were 58,416 and 27,065. Every call checked the
offset, leader epoch and complete metadata.
[Apache 4.4.0 Admin comparison, latency and reproducible workload](https://github.com/mingley/partitionline/blob/221ccabd7cb122c2fc4ae36a560528a77d908e37/docs/evidence/perf/admin-live-coordinator-20261204/README.md)

For a monitor using SASL/PLAIN over TLS, the client reconnects after an idle
period and reuses the newly authenticated sockets. With 64 committed
offsets on two Apache brokers, the candidate verified 39,866 offsets/s
and Java verified 17,017. Java had lower p99 at 16 partitions.
[Kafka Admin over TLS, tail latency and reproduction commands](https://github.com/mingley/partitionline/blob/85d1dd0c8343b47b6d527677f8b13f0457154ec3/docs/evidence/perf/admin-sasl-renewal-20261204/README.md)

The repository includes produce, fetch, and latency benchmarks. For a local
produce run:

```sh
COUNT=100000 WARMUP_SECS=0 PAYLOAD_BYTES=100 ACKS=1 LINGER_MS=5 KAFKA_TOPIC=plbench \
  cargo run --release --example bench_produce
```

Create a dedicated topic and verify its record history before comparing results.
This local example uses seeded 100-byte payloads and 16-byte ID keys. The
benchmark guide records acknowledgment settings, warmup, throughput, tails
and errors for each published comparison.
[Benchmark instructions and results](docs/benchmark.md#reproduce-the-client-and-broker-comparisons)

**Compare Kafka consumers.** With committed isolation, a fixed RF1 server,
64 records per batch and an 8,192-record poll, Rust verified 10,977,142
records/s versus 6,974,641 on preceding Rust and 4,958,213 in Java.
Rust’s median first delivery fell from 16.82 to 3.01 ms. Java took
4.34 ms. Java delivered the first 256 records sooner on single-record
batches at both isolation levels and on both servers.
[Consumer throughput, first delivery, p99 and raw data](https://github.com/mingley/partitionline/blob/93ed934b8bcd63b4c580763c5671abd8c36704b0/docs/evidence/perf/poll-window-20261204/README.md) · [Real transaction visibility](https://github.com/mingley/partitionline/blob/7667de83256cbe5f68e0e18c6dfcd022ff561179/docs/evidence/perf/stable-fetch-20261204/README.md) · [32-partition reads and pause/resume](https://github.com/mingley/partitionline/blob/bd258491e92cf4bd3304369e8ec9d4cb0dabfb0a/docs/evidence/perf/consumer-drain-20261204/README.md)

A [Rust-only Fetch v12 probe](https://github.com/mingley/partitionline/blob/17d40c6827f60af15d4f97d305b10c032b66ff87/docs/evidence/perf/fetch-framing-20261216/client/README.md)
found 1.08–1.12× faster median scans on one-record batches. Results for
64-record batches were inconclusive. Uncommitted reads at a 256-record
poll cap had higher p99 latency.

**Compare Kafka brokers.** On 16 December the [4,500-record scan](https://github.com/mingley/partitionline/blob/17d40c6827f60af15d4f97d305b10c032b66ff87/docs/evidence/perf/fetch-framing-20261216/README.md)
measured **1,053,662 records/s** on RF1, **507,927** on Apache Kafka
4.4.0 and **929,178** on preceding RF1. The same Java producer and
librdkafka reader ran 18 histories per server on one Linux host. The
updated RF1 median was 2.07× Apache (paired 95% interval 1.46–3.21)
and 11.02× the historical baseline of 95,632 records/s. Later scans
reached 1.97× Apache. The change against preceding RF1 was inconclusive,
and full-scan p99 rose from 9.88 to 13.68 ms. The 69× goal remains open.
Apache led on several earlier 1 MiB reader workloads.
[7 December packaged broker comparison](https://github.com/mingley/partitionline/blob/79cdab81e05ef1356e341c55b3f1cfb56f3d798f/docs/evidence/perf/rf1-release-readback-20261207/README.md) · [Fixed-reader workloads and wire versions](https://github.com/mingley/partitionline/blob/3e209646486ed542a5734caf332db1054331c948/docs/evidence/perf/rf1-window-reads-20261204/README.md)

On a stopped 311,296-record store, time from RF1 launch to the first verified
Fetch fell from 104.65 to 28.95 ms. With warm Java and C consumers, RF1 led
on 64 KiB pages and the four 1 MiB intervals included a tie with Apache.
[Kafka broker benchmark, tail latencies, raw data and reproduction commands](https://github.com/mingley/partitionline/blob/3a6e4f9bbdcdb56e0bea1a7787c3d75c4160e0c1/docs/evidence/perf/rf1-catchup-20261204/README.md)

**Kafka share consumers.** For broker-confirmed delivery on Apache 4.4.0,
compare `ShareGroup::poll` and `accept` with Java's `KafkaShareConsumer`.
The report includes regular and fragmented deliveries, p95/p99, and an
independent Java read after broker restart.
[Share group compatibility, measured rates and reproduction](https://github.com/mingley/partitionline/blob/229a76756ea710c2ea3fe955ed192d70e7e67d9d/docs/evidence/perf/share-ack-routing-20261204/README.md)

**Compare Kafka clients.** On RF1 with single-record batches and 1 MiB pages,
the 0.2.2 candidate delivered 2,467,404 records/s against the preceding
build's 2,296,380. The report compares Rust, Java and native librdkafka on
both fixed servers, including incomplete scans and p95/p99 latency. It also
shows how much of the external Python reader's time elapses after Fetch.
[Client comparisons, Fetch timing and reproduction](https://github.com/mingley/partitionline/blob/4e9ee62fa65b8e0895e48e01d9391253b5bd4856/docs/evidence/perf/fetch-delivery-20261204/README.md)

## Documentation

The [documentation index](docs/index.md) links to guides, reference material,
benchmarks, and implementation plans.

## License

MIT OR Apache-2.0
