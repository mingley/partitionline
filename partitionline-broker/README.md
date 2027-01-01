# partitionline-broker

An experimental Kafka broker in Rust, and the storage and replication parts it
is built from.

> **Not for production.** The server is a single node that keeps one copy of
> your data, without authentication or encryption.

## Start a broker

From this directory:

```sh
cargo run --release --bin operator -- \
  serve --data ./broker-data --listen 127.0.0.1:9092 \
  --advertise-host 127.0.0.1 --cluster local-cluster --broker-id 0
```

Then connect any Kafka client to `127.0.0.1:9092`.

## What works

| | Status |
|---|---|
| Create and delete topics | Yes |
| Produce and fetch, saved to disk before acknowledgment by default | Yes |
| Look up earliest and latest offsets | Yes |
| Recovery after a crash, and verified backups | Yes |
| Consumer groups, transactions, idempotent producers | Not in the server |
| Replication, TLS, SASL | Not in the server |

The crate also has group, transaction, Raft and TLS components that the server
does not use yet. Treat their APIs as unstable.

## Learn more

- [Operations](https://github.com/mingley/partitionline/blob/main/docs/broker-operations.md):
  options, limits, backups and quotas
- [Compatibility](https://github.com/mingley/partitionline/blob/main/docs/support.md#the-experimental-broker):
  API versions
- [Benchmarks](https://github.com/mingley/partitionline/blob/main/docs/benchmark.md#experimental-broker):
  how it compares with Apache Kafka
- [Embedding notes](https://github.com/mingley/partitionline/blob/main/docs/internal/broker-embedding.md):
  using the parts as a library

## Metadata quorum preview

`operator serve-quorum` runs three controllers that agree on metadata. It
stores no records, does not authenticate peers and is not compatible with
Kafka's KRaft. The
[embedding notes](https://github.com/mingley/partitionline/blob/main/docs/internal/broker-embedding.md)
show how to start it.

## License

MIT or Apache-2.0, at your choice.
