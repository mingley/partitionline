# Guide

How to do each job with Partitionline. For exact settings see
[Configuration](configuration.md); for every method see the
[API reference](https://docs.rs/partitionline).

| Task | Section |
|---|---|
| Send records | [Produce](#produce) |
| Read chosen partitions | [Consume partitions directly](#consume-partitions-directly) |
| Share work across processes | [Consumer groups](#consumer-groups), [Share groups](#share-groups) |
| Write and commit atomically | [Transactions](#transactions) |
| Manage topics and the cluster | [Admin](#admin) |
| Connect securely | [TLS and SASL](#tls-and-sasl) |
| Handle errors and shutdown | [Errors](#errors), [Cancellation and shutdown](#produce-cancellation-and-shutdown) |
| Watch it in production | [Metrics and tracing](#metrics-and-tracing) |
| Fix a problem | [Troubleshooting](#troubleshooting) |

## Produce

```rust,no_run
# async fn example() -> partitionline::Result<()> {
use partitionline::{Acks, Compression, ProduceRecord, Producer, ProducerConfig};

let producer = Producer::new(
    ProducerConfig::bootstrap(["127.0.0.1:9092"])
        .acks(Acks::All)
        .idempotent(true)
        .compression(Compression::Lz4),
)
.await?;

let sent = producer
    .send(ProduceRecord::to("orders").key(&b"user-1"[..]).value(&b"paid"[..]))
    .await?;
println!("{}-{} @ {}", sent.topic, sent.partition, sent.offset);

producer.close().await?;
# Ok(())
# }
```

There are three ways to send:

| Method | Waits for | Use it when |
|---|---|---|
| `send` | The broker's answer for this record | You need to know this record was stored |
| `send_all` | The answers for the whole batch | You have many records at once |
| `try_send` | Nothing; it only queues the record | You want the most throughput |

- **`send` in a loop is slow.** It waits a full round trip per record. Run many
  `send` futures at once, or use `send_all`.
- **If `send_all` fails,** some of its records may still have been stored.
- **After `try_send`, call `flush`** to push queued records out. `flush` is not
  proof of delivery: use `send` when you need that. `try_send` returns
  `Error::QueueFull` when the buffer is full or the topic's metadata has not
  loaded yet.
- **With `Acks::None`,** success means the bytes were written to the socket.
  There is no offset.

Records with the same key go to the same partition, using the same hash as the
Java client. Records without a key rotate across partitions. Choose a partition
yourself with `ProduceRecord::partition`, or supply a `Partitioner`.

## Consume partitions directly

Use `Consumer` when you decide which partitions to read.

```rust,no_run
# async fn example() -> partitionline::Result<()> {
use partitionline::Consumer;

let mut consumer = Consumer::connect("127.0.0.1:9092").await?;
consumer.assign("orders", 0, 0).await?; // topic, partition, starting offset
let records = consumer.fetch().await?;
for record in &records {
    println!("{} @ {}", record.partition, record.offset);
}
consumer.close().await?;
# Ok(())
# }
```

| To | Call |
|---|---|
| Read every partition of a topic | `assign_topic` |
| Move to another offset | `seek`, `seek_to_beginning`, `seek_to_end` |
| Stop and restart a partition | `pause`, `resume` |
| Interrupt a waiting `fetch` | `wakeup`, or a cloned `wakeup_handle` |
| Limit records per call | `ConsumerConfig::max_poll_records` |
| See how far behind you are | `current_lag` |

`fetch` can return an empty batch. That means nothing arrived before the wait
ended, not that the topic is finished.

## Consumer groups

A group splits a topic's partitions across its members and remembers how far
each partition has been processed.

```rust,no_run
# async fn example() -> partitionline::Result<()> {
use partitionline::{ConsumerConfig, ConsumerGroup};

let config = ConsumerConfig::bootstrap(["127.0.0.1:9092"]);
let mut group = ConsumerGroup::join_topics(config, "billing", ["orders", "payments"]).await?;

let records = group.poll().await?;
for record in &records {
    println!("process {} @ {}", record.topic, record.offset);
}
group.commit_with_metadata(records.next_offsets()).await?; // after processing

group.leave().await?;
# Ok(())
# }
```

### Choose how partitions are assigned

| Method | Assignment |
|---|---|
| `join_topics` | Range: each topic is split evenly |
| `join_sticky_topics` | Balanced, and moves as little as possible |
| `join_cooperative_sticky_topics` | Sticky, and members keep working during a rebalance |
| `join_consumer_topics` | Decided by the broker (KIP-848, Kafka 4.0 and later) |
| `join_consumer_with_assignor` | KIP-848 with a named broker assignor |

Each also has a `*_matching` version that subscribes by pattern.
Use `join_consumer_topics` on Kafka 4, and `join_cooperative_sticky_topics` on
older clusters.

### Commit offsets

**Commit after you process, not before.** If a process stops between the two,
the next member sees those records again, so make processing safe to repeat.

- `commit_with_metadata(records.next_offsets())` commits exactly the batch you
  were given.
- `commit_async` queues a commit for the next `poll` or `leave`.
- Auto-commit is off. If you turn it on, each poll commits the batches
  *before* the one it returns.
- `leave`, `close` and `unsubscribe` never commit unprocessed records for you.
- If a commit fails or is cancelled, it may still have been stored. Check
  `committed` before you process again.

### Keep your place in the group

Call `poll` at least every five minutes (`max_poll_interval`), or the member is
removed and the next `poll` returns `Error::MaxPollInterval`. To react when
partitions move, set `ConsumerConfig::on_rebalance`.

## Share groups

Share groups (KIP-932) work like a queue: many members can read the same
partition, and each record is acknowledged on its own.

```rust,no_run
# async fn example() -> partitionline::Result<()> {
use partitionline::{ConsumerConfig, ShareGroup};

let config = ConsumerConfig::bootstrap(["127.0.0.1:9092"]);
let mut group = ShareGroup::join(config, "image-jobs", "uploads").await?;
let records = group.poll().await?;
group.accept(&records).await?; // done
group.leave().await?;
# Ok(())
# }
```

| Call | Meaning |
|---|---|
| `accept` | Processed. Do not deliver again. |
| `release` | Not processed. Deliver to someone again. |
| `reject` | Cannot be processed. Do not deliver again. |
| `renew` | Still working. Keep it locked for me. |

Share groups need Kafka 4.1 or later with the `share.version` feature turned
on. New groups start at the end of the topic; set the group's
`share.auto.offset.reset` to `earliest` to read what is already there.

## Transactions

A transaction makes output records and consumed offsets succeed or fail
together.

```rust,no_run
# async fn example() -> partitionline::Result<()> {
use partitionline::{ProduceRecord, Producer, ProducerConfig};

let producer = Producer::new(
    ProducerConfig::bootstrap(["127.0.0.1:9092"]).transactional_id("billing-1"),
)
.await?;
producer.init_transactions().await?;

producer.begin_transaction().await?;
producer
    .send(ProduceRecord::to("invoices").value(&b"42"[..]))
    .await?;
producer.commit_transaction().await?;

producer.close().await?;
# Ok(())
# }
```

- Give each worker its own `transactional_id` and keep it the same across
  restarts.
- To read, process and write exactly once, add
  `send_offsets_for_group(&group.group_metadata(), records.next_offsets())`
  before the commit. The
  [`eos` example](https://github.com/mingley/partitionline/tree/main/examples)
  shows the whole loop with recovery.
- Readers need `IsolationLevel::ReadCommitted` to skip aborted records.
- The guarantee covers Kafka only, not your database or HTTP calls.

| If this fails | Do this |
|---|---|
| A send inside the transaction | `abort_transaction`, then start again |
| `commit_transaction`, with a retriable error | Retry the same commit. It may already have worked, so do not abort. |
| Anything with `PRODUCER_FENCED` | Stop. Another producer is using this ID. |

## Admin

```rust,no_run
# async fn example() -> partitionline::Result<()> {
use partitionline::{Admin, NewTopic};

let mut admin = Admin::connect("127.0.0.1:9092").await?;
// name, partitions, replication factor; timeout in ms; validate only
admin
    .create_topics(&[NewTopic::new("orders", 6, 3)], 30_000, false)
    .await?;
for topic in admin.list_topics().await? {
    println!("{topic:?}");
}
admin.close().await?;
# Ok(())
# }
```

Check each entry in a result. One topic can fail while the others succeed.

| Area | Methods start with |
|---|---|
| Topics and partitions | `create_topics`, `delete_topics`, `describe_topics`, `create_partitions` |
| Configuration | `describe_configs`, `incremental_alter_configs` |
| Offsets | `list_offsets`, `delete_records` |
| Groups | `list_groups`, `describe_groups`, `list_consumer_group_offsets`, `alter_consumer_group_offsets`, `delete_groups` |
| Access | `create_acls`, `describe_acls`, `delete_acls`, `alter_user_scram_credentials` |
| Transactions | `list_transactions`, `describe_transactions`, `fence_producers`, `abort_transaction` |
| Cluster | `describe_cluster`, `describe_features`, `elect_leaders`, `alter_partition_reassignments`, `describe_quorum` |
| Quotas and storage | `alter_client_quotas`, `describe_log_dirs`, `alter_replica_log_dirs` |

Names follow the Java `Admin`. Most methods have a `*_timeout` version. If the
broker lacks an API, the call returns `Error::Unsupported`.

## TLS and SASL

```rust,no_run
# fn example() -> std::io::Result<()> {
use partitionline::{ProducerConfig, Sasl, TlsConfig};

let config = ProducerConfig::bootstrap(["broker:9093"])
    .tls(TlsConfig::default().ca_pem(std::fs::read("ca.pem")?))
    .sasl(Sasl::scram_sha512("alice", "secret"));
# let _ = config;
# Ok(())
# }
```

The consumer and Admin configs take the same two calls.

| You need | Use |
|---|---|
| Public certificate authorities | `TlsConfig::default()` |
| Your own certificate authority | `.ca_pem(...)` |
| Mutual TLS | `.client_identity(cert_pem, key_pem)` |
| A certificate name that differs from the address | `.server_name(...)` |
| Username and password | `Sasl::scram_sha256`, `Sasl::scram_sha512` or `Sasl::plain` |
| OAuth client credentials | `Sasl::oidc(OidcConfig { .. })` |

Use TLS on any network you do not control. `Sasl::oauthbearer` sends an
unsigned token and is only for testing. More in [Security](security.md).

## Errors

Match on the kind of error, not its text. `error.is_retriable()` tells you
whether the same call may work later, and `error.broker_code()` gives the Kafka
error code.

| Error | What to do |
|---|---|
| Retriable (`Io`, `Timeout`, leader or coordinator moved) | The client has already retried within its timeout. Wait, then retry. |
| `Timeout` or `Io` from `send` | The record may have been stored. See below. |
| `QueueFull` | Wait for in-flight work, then try again |
| `RecordTooLarge` | Shrink the record or raise `max_request_size` |
| `Unsupported` | The broker is too old or the feature is off |
| `Wakeup` | You called `wakeup`. Carry on. |
| `MaxPollInterval` | You polled too slowly. Join again. |
| `Closed` | Create a new client |

The full contract is in [API stability](api-stability.md#error-categories).

### Produce cancellation and shutdown

Once a record is accepted, dropping its `send` future does **not** cancel it.
The record may still be stored.

| What happened | Was it stored? |
|---|---|
| `send` returned `Ok` with `acks` 1 or `all` | Yes |
| `try_send` returned an error | No |
| `send` failed or timed out after the record was accepted | Unknown |
| You dropped the `send` future | Unknown |

When the answer is unknown, sending again can create a duplicate, even with
idempotence. If that matters, put an ID in the record that readers can check.

To shut down, stop sending on every clone of the producer, then call `close`.
`close_timeout` sets a limit. Dropping the producer does not wait for records
still in flight.

## Memory limits

**Producer.** `buffer_memory` (32 MiB) limits the keys, values and headers of
records waiting to be sent or acknowledged. When it is full, `send` waits up to
`max_block` and `try_send` returns `QueueFull`.

**Consumer.** `buffer_memory` (32 MiB) limits prefetched records, in total
across all partitions and brokers. Records in paused partitions count too: if
they fill the buffer, other partitions stop fetching until you resume and drain
them. One batch larger than the limit is still accepted so the consumer cannot
get stuck.

When one broker leads every assigned partition and more records are waiting,
the consumer requests them while it decodes the current reply. It uses a second
connection to that broker, and asks only for what fits in the room left in
`buffer_memory`. A consumer that has caught up sends no early request.

You can drop a `fetch` future at any point. Records it had not returned are
fetched again.

Neither `buffer_memory` setting limits process memory. Sockets, TLS and compression need more on
top. Details are in [Memory and delivery](resource-contract.md).

## Performance tuning

| Goal | Try |
|---|---|
| More produce throughput | `try_send` or `send_all`, a longer `linger`, `Compression::Lz4` |
| Lower produce latency | `linger(Duration::ZERO)` |
| More consume throughput | Leave `max_poll_records` unset; raise `buffer_memory` |
| Faster handover on failure | A shorter `session_timeout` |

Build with `--release`. Reuse one `Producer`: clones share its connections.
[Benchmarks](benchmark.md) shows how to measure your own setup.

## Compression

| Codec | Setting | Notes |
|---|---|---|
| gzip | `Compression::Gzip` | Built in |
| Snappy | `Compression::Snappy` | Built in |
| LZ4 | `Compression::Lz4` | Built in |
| zstd | `Compression::Zstd` | Needs the `zstd` feature. Levels 1 to 19 through `zstd_level`. |

```toml
partitionline = { version = "0.2", features = ["zstd"] }
```

Consumers decompress automatically. See [Compression](compression.md) for the
gzip backends and size limits.

## Metrics and tracing

`metrics()` on a producer, consumer, group, share group or Admin returns a
snapshot of counters and latency. Read it on your own schedule and send it to
your monitoring system.

| Watch | Because |
|---|---|
| `Producer::metrics().ack_latency` | Slow brokers show up here first |
| `Producer::metrics().bytes_buffered` | Close to `buffer_memory` means you send faster than the broker accepts |
| `Producer::metrics().produce_errors` | Records were lost or rejected |
| `ConsumerGroup::current_lag` | How far behind each partition is |
| `ConsumerGroup::outcomes()` | Counts rebalances and failed commits |
| `metrics().throttle` | The broker is limiting you with a quota |

Latency covers the last 1,024 samples. The
[`metrics` example](https://github.com/mingley/partitionline/tree/main/examples)
prints Prometheus text.

For spans on send, fetch, poll and transactions, enable the `tracing` feature
and install a subscriber:

```toml
partitionline = { version = "0.2", features = ["tracing"] }
```

## Troubleshooting

| Symptom | Check |
|---|---|
| Connects, then every request fails | The broker advertises an address you cannot reach. Run `cargo run --example describe_cluster` to see it. |
| `UnknownTopic` | The topic must exist. Automatic creation is off by default. |
| `try_send` keeps returning `QueueFull` | The buffer is full, or metadata has not loaded. Use `send` for the first record. |
| `send` returns `Timeout` | Broker health, then `delivery_timeout` (30 s, shorter than Java's) |
| The consumer returns nothing | A paused partition, an offset past the end, or paused records filling the buffer |
| A group reads old records on first start | New groups start at the earliest offset. Set `auto_offset_reset`. |
| A share group returns nothing | `share.version` is off, or the group started at the end of the topic |
| Frequent rebalances | Slow processing between polls, or a `session_timeout` that is too short |
| Requests fail after the SASL session ends | Reconnect. See [session lifetime](security.md#session-lifetime). |
| Large offset lookups disconnect from the experimental broker | Its [request limit](broker-operations.md#limits) |

## Advanced

- **Topic IDs.** `OffsetClient` reads and commits offsets by topic UUID, and
  exposes the broker's raw response.
- **Kafka Streams.** `StreamsClient` sends Streams group heartbeats, and
  `Admin::describe_streams_groups` describes those groups. Neither runs a
  Streams application.
- **Interceptors.** `ProducerInterceptor` and `ConsumerInterceptor` can observe
  or change records.
- **Wire formats.** `partitionline::protocol` holds the encoders and decoders.
  See [Wire versions](wire-versions.md).
