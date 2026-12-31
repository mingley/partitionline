# Configuration

Every setting, its default, and how that compares with the Apache Kafka Java
client (4.3). **Bold** marks a default that differs from Java.

```rust,no_run
use std::time::Duration;
use partitionline::{Acks, Compression, ProducerConfig};

let config = ProducerConfig::bootstrap(["broker-1:9092", "broker-2:9092"])
    .acks(Acks::All)
    .linger(Duration::from_millis(10))
    .compression(Compression::Lz4);
```

Build configs with the builder methods, or with `..Default::default()`.
Listing every field by hand breaks when a new field is added.

## Producer

`ProducerConfig`

| Builder method | Kafka name | Default | Java |
|---|---|---|---|
| `acks` | `acks` | **1** | `all` |
| `idempotent` | `enable.idempotence` | **false** | true |
| `transactional_id` | `transactional.id` | none | none |
| `transaction_timeout` | `transaction.timeout.ms` | 60 s | 60 s |
| `linger` | `linger.ms` | 5 ms | 5 ms (0 before 4.0) |
| `batch_bytes` | `batch.size` | **1,000,000** | 16,384 |
| `batch_records` | | 32,768 | |
| `buffer_memory` | `buffer.memory` | 32 MiB | 32 MiB |
| `max_request_size` | `max.request.size` | 1 MiB | 1 MiB |
| `compression` | `compression.type` | none | none |
| `zstd_level` (`zstd` feature) | `compression.zstd.level` | 3 | 3 |
| `connections` | | 8 per broker | 1 per broker |
| `max_in_flight` | `max.in.flight.requests.per.connection` | **16** | 5 |
| `delivery_timeout` | `delivery.timeout.ms` | **30 s** | 120 s |
| `max_block` | `max.block.ms` | **30 s** | 60 s |
| `partitioner` | `partitioner.class` | murmur2 for keys, **round-robin** without | murmur2 for keys, sticky without |

- Setting `transactional_id` turns on idempotence.
- Idempotence sets `acks` to `all` and `max_in_flight` to at most 5.
- To match Java's durability, use `.acks(Acks::All).idempotent(true)`.
- `StickyPartitioner` is available through `partitioner`.

## Consumer and groups

`ConsumerConfig`, also used by `ConsumerGroup` and `ShareGroup`

| Builder method | Kafka name | Default | Java |
|---|---|---|---|
| `auto_offset_reset` | `auto.offset.reset` | **earliest** | latest |
| `auto_commit` | `enable.auto.commit` | **false** | true |
| `auto_commit_interval` | `auto.commit.interval.ms` | 5 s | 5 s |
| `isolation` | `isolation.level` | read uncommitted | read uncommitted |
| `max_poll_records` | `max.poll.records` | **no limit** | 500 |
| `max_poll_interval` | `max.poll.interval.ms` | 5 min | 5 min |
| `session_timeout` | `session.timeout.ms` | **10 s** | 45 s |
| `heartbeat_interval` | `heartbeat.interval.ms` | **150 ms** | 3 s |
| `max_wait_ms` | `fetch.max.wait.ms` | 500 ms | 500 ms |
| `min_bytes` | `fetch.min.bytes` | 1 | 1 |
| `fetch_max_bytes` | `fetch.max.bytes` | **16 MiB** | 50 MiB |
| `max_partition_fetch_bytes` | `max.partition.fetch.bytes` | **16 MiB** | 1 MiB |
| `max_bytes` | both of the above | | |
| `buffer_memory` | | 32 MiB | |
| `fetch_metadata_max_bytes` | | 128 MiB | |
| `group_instance_id` | `group.instance.id` | none | none |
| `rack` | `client.rack` | none | none |

`buffer_memory` is one limit on prefetched records across every partition and
broker. See [memory limits](guide.md#memory-limits).

## Connections and retries

Shared by the producer, consumer and Admin configs, except where noted.

| Builder method | Kafka name | Default | Java |
|---|---|---|---|
| `bootstrap` | `bootstrap.servers` | `127.0.0.1:9092` | required |
| `client_id` | `client.id` | `partitionline` | empty |
| `request_timeout` | `request.timeout.ms` | 30 s | 30 s |
| `connect_timeout` | `socket.connection.setup.timeout.ms` | 10 s | 10 s |
| `retry_backoff` | `retry.backoff.ms` | 100 ms | 100 ms |
| `retry_backoff_max` | `retry.backoff.max.ms` | 1 s | 1 s |
| `reconnect_backoff` | `reconnect.backoff.ms` | 50 ms | 50 ms |
| `reconnect_backoff_max` | `reconnect.backoff.max.ms` | 1 s | 1 s |
| `connections_max_idle` | `connections.max.idle.ms` | 9 min | 9 min |
| `metadata_max_age` (not Admin) | `metadata.max.age.ms` | 5 min | 5 min |
| `allow_auto_create_topics` (not Admin) | `allow.auto.create.topics` | **false** | true in the consumer |

Backoff doubles from the first value to the maximum, without jitter. Java adds
up to 20%. A `connections_max_idle` of zero never closes idle connections.

## Security

| Builder method | Accepts |
|---|---|
| `tls` | `TlsConfig`: CA certificates, server name and a client certificate |
| `sasl` | `Sasl::plain`, `scram_sha256`, `scram_sha512`, `oauthbearer` or `oidc` |

See [TLS and SASL](guide.md#tls-and-sasl).

## What gets rejected

| Setting | Result |
|---|---|
| No usable bootstrap address | `Error::Protocol` |
| More than one SASL mechanism, set through the raw fields | `Error::Protocol` |
| `acks` other than 0, 1 or -1, set through the raw field | `Error::Protocol` |
| A negative fetch size or wait | `Error::Protocol` |
| An empty group ID | `Error::Protocol` when joining |
| `transaction_timeout` above the broker's maximum | The broker rejects it when transactions start |
