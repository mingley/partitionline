# Compatibility

## Kafka versions

| Apache Kafka | How it is tested |
|---|---|
| 4.3.1, 4.2.1, 4.1.2 | On every change to `main` |
| 4.4.0 | By hand, in December 2026 |
| 4.1.0, 3.9.1 | Basic produce and consume checks |
| Older | Not tested. The client needs Produce version 3 and Fetch version 4, or later. |

The CI checks use a single broker. They cover Admin, produce, direct
consumption, all the group protocols, share groups and transactions. Java tools
then read back the records and offsets.

Other brokers that speak the Kafka protocol may work but are not tested.

## Platforms

| System | Tested on | Notes |
|---|---|---|
| Linux | x86_64 | Includes live broker tests |
| macOS | Apple silicon | Mock broker tests only |
| Windows | x86_64 MSVC | Mock broker tests only |

You need the latest stable Rust (1.99 or newer) and a C compiler, which `ring`
uses to build.

## Features

| Area | Supported |
|---|---|
| Producing | Batching, retries, idempotence, transactions, custom partitioners |
| Consuming | Direct assignment, seek, pause, read committed, incremental fetch, fetching from the nearest replica |
| Groups | Range, sticky and cooperative assignment, static membership, KIP-848 |
| Share groups | KIP-932, with accept, release, reject and renew |
| Admin | Topics, configuration, groups, offsets, ACLs, quotas, transactions, reassignment and quorum |
| Compression | gzip, Snappy, LZ4, optional zstd |
| Security | TLS, mutual TLS, PLAIN, SCRAM, OAUTHBEARER, OIDC |
| Quotas | Waits when a broker asks it to slow down, on Produce 6 or later and Fetch 8 or later |

## Not supported

| Feature | Instead |
|---|---|
| Kerberos (GSSAPI) | Use SCRAM, OIDC or mutual TLS |
| Automatic SASL session renewal | Reconnect. See [Security](security.md#session-lifetime). |
| Schema Registry | Use the separate [schema crate](https://github.com/mingley/partitionline/tree/main/partitionline-schema) |
| Running Kafka Streams or Connect | Out of scope |
| librdkafka's C API | [Port the calls](migrate-from-rdkafka.md) |

## Not yet proven

These exist in the code but lack live tests: long-running production use,
failover in large clusters, tiered storage, changes to quorum membership, and
unclean leader election.

## The experimental broker

The broker in this repository is a single node with no replication. It answers
these requests:

| API | Broker versions | Client versions |
|---|---|---|
| Produce | 3–13 | 3–13 |
| Fetch | 4–6 | 4–18 |
| ListOffsets | 1–3 | 1–11 |
| Metadata | 0–13 | 0–13 |
| ApiVersions | 0–5 | 0–4 |
| CreateTopics | 2–4 | 0–7 |
| DeleteTopics | 1–6 | 0–6 |
| DescribeCluster | 0–2 | 0–2 |

It has no consumer groups, transactions, idempotent producers, TLS or SASL.
See [Broker operations](broker-operations.md).

For every API version the client speaks, see [Wire versions](wire-versions.md).
