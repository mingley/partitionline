# Migrate from rdkafka or Java

Moving a service from rust-rdkafka, librdkafka or the Java client. Expect to
rewrite call sites: the ideas carry over, the types do not.

1. [Swap the dependency](#swap-the-dependency)
2. [Check the differences that change behavior](#differences-that-change-behavior)
3. [Port the calls](#port-the-calls)
4. [Test before you switch](#test-before-you-switch)

## Swap the dependency

```toml
# before
rdkafka = { version = "0.39", features = ["cmake-build"] }

# after
partitionline = "0.3"
```

You no longer need librdkafka or OpenSSL. You do need a C compiler, for `ring`.

## Differences that change behavior

Read this table before you deploy. These are the settings most likely to
surprise you.

| Setting | Partitionline | librdkafka | Java |
|---|---|---|---|
| `acks` | **1** | all | all |
| Idempotent producer | **off** | off | on |
| Partition for a record with a key | murmur2 | **CRC32** | murmur2 |
| Partition for a record without a key | takes turns | random | sticky |
| Delivery timeout | **30 s** | 300 s | 120 s |
| New group starts at | **earliest** | latest | latest |
| Auto-commit | **off** | on | on |
| Isolation level | read uncommitted | **read committed** | read uncommitted |
| Session timeout | **10 s** | 45 s | 45 s |
| Records per poll | no limit | one at a time | 500 |

**If you come from librdkafka, keyed records move to different partitions.**
Its default hash is CRC32. Partitionline uses Java's murmur2, which librdkafka
calls `murmur2_random`. If order per key matters, drain the topic before you
switch, or supply a [`Partitioner`](#custom-partitioner) with the old hash.

To start from settings close to the Java client's:

```rust
use std::time::Duration;
use partitionline::{Acks, AutoOffsetReset, ConsumerConfig, ProducerConfig};

let producer = ProducerConfig::bootstrap(["127.0.0.1:9092"])
    .acks(Acks::All)
    .idempotent(true)
    .delivery_timeout(Duration::from_secs(120));

let consumer = ConsumerConfig::bootstrap(["127.0.0.1:9092"])
    .auto_offset_reset(AutoOffsetReset::Latest)
    .auto_commit(true)
    .session_timeout(Duration::from_secs(45))
    .max_poll_records(500);
# let _ = (producer, consumer);
```

[Configuration](configuration.md) compares every setting.

## Port the calls

### Types

| rust-rdkafka | Java | Partitionline |
|---|---|---|
| `FutureProducer`, `BaseProducer` | `KafkaProducer` | `Producer` |
| `StreamConsumer` with `assign` | `KafkaConsumer` with `assign` | `Consumer` |
| `StreamConsumer` with `subscribe` | `KafkaConsumer` with `subscribe` | `ConsumerGroup` |
| | `KafkaShareConsumer` | `ShareGroup` |
| `AdminClient` | `Admin` | `Admin` |
| `ClientConfig` | `Properties` | `ProducerConfig`, `ConsumerConfig`, `AdminConfig` |
| `FutureRecord` | `ProducerRecord` | `ProduceRecord` |
| `BorrowedMessage`, `OwnedMessage` | `ConsumerRecord` | `FetchedRecord`, which owns its data |

### Producing

| rust-rdkafka | Partitionline |
|---|---|
| `send(record, timeout).await` | `send(record).await` |
| `BaseProducer::send` and `poll` | `try_send`, then `flush` |
| Delivery callback | The result of `send`, or a `ProducerInterceptor` |
| `init_transactions`, `begin_transaction`, `commit_transaction` | The same names |
| `send_offsets_to_transaction` | `send_offsets_for_group` |

There is nothing to poll. Background tasks do the work.

### Consuming

| rust-rdkafka | Partitionline |
|---|---|
| `subscribe(&["orders"])` | `ConsumerGroup::join_topics(config, "group", ["orders"])` |
| Subscribe by regular expression | `join_matching` |
| `recv().await` for one message | `poll().await` for a batch |
| `commit_message` | `commit_with_metadata(records.next_offsets())` |
| `CommitMode::Async` | `commit_async` |
| `ConsumerContext` rebalance callbacks | `ConsumerConfig::on_rebalance` |
| `partition.assignment.strategy=cooperative-sticky` | `join_cooperative_sticky_topics` |
| `group.protocol=consumer` | `join_consumer_topics` |

### Security

| rdkafka property | Partitionline |
|---|---|
| `security.protocol=SSL` | `.tls(TlsConfig::default())` |
| `ssl.ca.location` | `TlsConfig::ca_pem` |
| `ssl.certificate.location`, `ssl.key.location` | `TlsConfig::client_identity` |
| `sasl.mechanism=PLAIN` | `Sasl::plain` |
| `sasl.mechanism=SCRAM-SHA-512` | `Sasl::scram_sha512` |
| `sasl.oauthbearer.method=oidc` | `Sasl::oidc` |
| `sasl.mechanism=GSSAPI` | Not supported |

PEM values are bytes, not file paths.

### Custom partitioner

```rust
use partitionline::{Partitioner, ProducerConfig};

struct FirstByte;

impl Partitioner for FirstByte {
    fn partition(&self, _topic: &str, key: Option<&[u8]>, partitions: i32) -> i32 {
        let first = key.and_then(|key| key.first()).copied().unwrap_or(0);
        i32::from(first) % partitions.max(1)
    }
}

let config = ProducerConfig::bootstrap(["127.0.0.1:9092"]).partitioner(FirstByte);
# let _ = config;
```

### Errors

| rust-rdkafka | Partitionline |
|---|---|
| `KafkaError` | `Error` |
| `RDKafkaErrorCode` | `error.broker_code()` and the constants in `partitionline::error` |
| `QueueFull` | `Error::QueueFull` |
| Retriable check | `error.is_retriable()` |

**Dropping a `send` future does not cancel the record.** It may still be stored.
See [cancellation](guide.md#produce-cancellation-and-shutdown).

## Test before you switch

- [ ] Send and read a record on a test cluster: `cargo run --example roundtrip`
- [ ] Check that keyed records land where you expect
- [ ] Set `acks`, `auto_offset_reset` and `auto_commit` on purpose
- [ ] Review timeouts against the table above
- [ ] Turn on the `zstd` feature if any topic uses zstd
- [ ] Stop a consumer mid-batch and confirm that repeated records are harmless
- [ ] Compare `metrics()` with the old client under real load
