# Documentation

**New here?** Start with the [quick start](../README.md#quick-start), then the
[guide](guide.md).

## Use the client

| Page | What it covers |
|---|---|
| [Guide](guide.md) | How to produce, consume, use groups and transactions, and manage a cluster |
| [Configuration](configuration.md) | Every setting, its default, and how it differs from Java |
| [Security](security.md) | TLS, SASL and how secrets are protected |
| [Compression](compression.md) | Codecs, gzip backends and zstd |
| [Compatibility](support.md) | Kafka versions, platforms and missing features |
| [Migrate from rdkafka](migrate-from-rdkafka.md) | Moving from rust-rdkafka, librdkafka or Java |
| [API reference](https://docs.rs/partitionline) | Every type and method |

## Measure it

| Page | What it covers |
|---|---|
| [Benchmarks](benchmark.md) | Results, limits and how to run your own |

## Run the experimental broker

| Page | What it covers |
|---|---|
| [Broker operations](broker-operations.md) | Start, limit, back up and restore |

## Understand the details

| Page | What it covers |
|---|---|
| [How it works](design.md) | What happens to a record on its way to and from the broker |
| [Memory and delivery](resource-contract.md) | What the buffers limit, and what each outcome means |
| [Token lifecycle](auth-refresh.md) | When OIDC tokens and SASL sessions renew |
| [API stability](api-stability.md) | What may change before 1.0, and the error contract |
| [Wire versions](wire-versions.md) | Kafka API versions and field layouts |
| [Releases](RELEASE.md) | How versions are cut |

Working on the project itself? See
[Contributing](https://github.com/mingley/partitionline/blob/main/CONTRIBUTING.md).
