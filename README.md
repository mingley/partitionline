# Partitionline

A fast, asynchronous Apache Kafka client in pure Rust, with no librdkafka and
no `unsafe` code of its own.

[![crates.io](https://img.shields.io/crates/v/partitionline.svg)](https://crates.io/crates/partitionline)
[![docs.rs](https://docs.rs/partitionline/badge.svg)](https://docs.rs/partitionline)
[![ci](https://github.com/mingley/partitionline/actions/workflows/ci.yml/badge.svg)](https://github.com/mingley/partitionline/actions/workflows/ci.yml)

[Quick start](#quick-start) ·
[Guide](docs/guide.md) ·
[Configuration](docs/configuration.md) ·
[Benchmarks](docs/benchmark.md) ·
[API reference](https://docs.rs/partitionline) ·
[All docs](docs/index.md)

- **Complete.** Producer, consumer, consumer groups, share groups,
  transactions and the Admin API.
- **Fast.** In our latest comparisons it read 1.4× to 2.7× and wrote 1.1× to
  1.2× as many records per second as the faster of Java and librdkafka.
  [See every result](docs/benchmark.md), including the ones we lose.
- **Compatible.** Tested against Apache Kafka 4.1, 4.2 and 4.3.
- **Secure.** TLS, mutual TLS, SASL PLAIN, SCRAM, OAUTHBEARER and OIDC.

## Install

```toml
[dependencies]
partitionline = "0.3"
tokio = { version = "1", features = ["macros", "rt-multi-thread"] }
```

You need Rust 1.99 or newer and a C compiler, which the TLS library uses at
build time.

| Feature | Default | Adds |
|---|---|---|
| `zlib-rs` | on | Faster gzip. Turn it off to use `miniz_oxide`. |
| `zstd` | off | zstd compression |
| `tracing` | off | Spans for send, fetch, poll and transactions |

## Quick start

Produce a record and wait for its offset:

```rust,no_run
use partitionline::{ProduceRecord, Producer};

#[tokio::main]
async fn main() -> partitionline::Result<()> {
    let producer = Producer::connect("127.0.0.1:9092").await?;
    let sent = producer
        .send(ProduceRecord::to("events").key(&b"user-1"[..]).value(&b"hello"[..]))
        .await?;
    println!("{}-{} @ {}", sent.topic, sent.partition, sent.offset);
    producer.close().await
}
```

Read records as part of a consumer group:

```rust,no_run
use partitionline::{ConsumerConfig, ConsumerGroup};

#[tokio::main]
async fn main() -> partitionline::Result<()> {
    let config = ConsumerConfig::bootstrap(["127.0.0.1:9092"]);
    let mut group = ConsumerGroup::join_topics(config, "workers", ["events"]).await?;
    loop {
        let records = group.poll().await?;
        for record in &records {
            println!("{}-{} @ {}", record.topic, record.partition, record.offset);
        }
        group.commit_with_metadata(records.next_offsets()).await?;
    }
}
```

The [guide](docs/guide.md) covers batching, manual assignment, share groups,
transactions, Admin, TLS and SASL.

**Coming from another client?** A few defaults differ. Consumers start at the
earliest offset, auto-commit is off, and producers use `acks=1` without
idempotence. See [every default next to Java's](docs/configuration.md) or the
[rust-rdkafka migration guide](docs/migrate-from-rdkafka.md).

## Try it without Kafka

This repository includes an experimental single-node broker. From a checkout,
start it in one terminal:

```sh
cargo run --release --manifest-path partitionline-broker/Cargo.toml --bin operator -- \
  serve --data ./broker-data --listen 127.0.0.1:9092 \
  --advertise-host 127.0.0.1 --cluster local --broker-id 0
```

When it prints `ready`, run these in another terminal:

```sh
cargo run --example admin       # creates the topic "partitionline"
cargo run --example roundtrip   # prints: ok partitionline-0@0 bytes=14
```

The [examples](https://github.com/mingley/partitionline/tree/main/examples)
read `KAFKA_BOOTSTRAP` and `KAFKA_TOPIC`, so they also work with your own
cluster.

## What's in this repository

| Crate | What it is | Status |
|---|---|---|
| `partitionline` | The Kafka client | 0.x: usable, API still settling |
| [`partitionline-broker`](https://github.com/mingley/partitionline/tree/main/partitionline-broker) | A single-node Kafka broker | Experimental, not for production |
| [`partitionline-schema`](https://github.com/mingley/partitionline/tree/main/partitionline-schema) | Schema Registry client and Avro, Protobuf and JSON Schema framing | Early |

Kerberos is not supported. [Compatibility](docs/support.md) lists what is
tested and what is missing.

## Contributing

See [CONTRIBUTING.md](https://github.com/mingley/partitionline/blob/main/CONTRIBUTING.md).
Report security problems [privately](SECURITY.md).

## License

MIT or Apache-2.0, at your option.
