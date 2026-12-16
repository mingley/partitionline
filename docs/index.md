# Partitionline documentation

Partitionline is a Rust client for Apache Kafka. This repository also contains
an experimental Kafka server and a Schema Registry companion. Start with
the [working local example](../README.md#run-the-client-and-broker-locally),
the [client and broker support matrix](support.md) or the
[current work plan](https://github.com/mingley/partitionline/blob/544c387337aa073e6ae0b5ea3b502346f18b14fe/docs/plan/next-work.md).

## Use the Rust Kafka client

| I want to | Start here |
| --- | --- |
| Discover a broker without writing a topic | [Read-only cluster discovery](guide.md#admin) and [RF1 API versions](support.md#what-the-standalone-broker-accepts) |
| Compare Kafka reader speed, RF1 throughput or scheduled p99 | [Results and raw data](https://github.com/mingley/partitionline/blob/0429837cff4cef8408db4f1c7af3e2312666b7bf/docs/evidence/perf/short-records-20261216/README.md) and [offline benchmark report](benchmark.md#competitive-target) |
| Debug RF1 Fetch error 42 on interleaved partitions | [Java requests, byte limits and long polls](https://github.com/mingley/partitionline/blob/0429837cff4cef8408db4f1c7af3e2312666b7bf/docs/evidence/perf/rf1-split-fetch-20261216/README.md) |
| Monitor transactions or diagnose Admin retries | [Transaction listing options](guide.md#admin) and [Java and Rust latency, authentication and shutdown](https://github.com/mingley/partitionline/blob/26116e72e4819679a431a8bdd1a18e41002b3a5f/docs/evidence/perf/admin-list-transactions-20261216/README.md) |
| Choose a server-side assignor with Kafka 4.x | [KIP-848 Rust and CLI options](guide.md#consumer-groups) |
| Produce, fetch or join a consumer group | [Examples](../README.md#produce) and [published API reference](https://docs.rs/partitionline) |
| Inspect committed group offsets and benchmark a lag monitor | [Public Admin methods, measured throughput and latency](https://github.com/mingley/partitionline/blob/221ccabd7cb122c2fc4ae36a560528a77d908e37/docs/evidence/perf/admin-live-coordinator-20261204/README.md) |
| Benchmark a Kafka Admin lag monitor after SASL or TLS reconnect | [Authenticated offset listing, TCP connections, p99 and raw attempts](https://github.com/mingley/partitionline/blob/85d1dd0c8343b47b6d527677f8b13f0457154ec3/docs/evidence/perf/admin-sasl-renewal-20261204/README.md) |
| Compare Rust, Apache Java and librdkafka consumer throughput and first-poll latency | [Kafka 4.4.0 and RF1 rates, p99, code and raw data](https://github.com/mingley/partitionline/blob/93ed934b8bcd63b4c580763c5671abd8c36704b0/docs/evidence/perf/poll-window-20261204/README.md) |
| Investigate a producer benchmark failure | [Producer drain checks, command logs and acknowledgement counters](https://github.com/mingley/partitionline/blob/d4f44525e486f6b9c29b958d9ec726a759f036b5/docs/evidence/perf/producer-full-drain-20261103/hosted/README.md) |
| Configure batching, commits, transactions or retries | [Configuration and troubleshooting](guide.md) |
| Diagnose slow classic consumer group joins or rebalances | [Rust and Java subscription benchmarks, coordinator wire data and committed offsets](https://github.com/mingley/partitionline/blob/3501f9538f9b48bf6f506fc1d3917309d44bde89/docs/evidence/perf/group-subscription-20261204/README.md) |
| Port an existing application | [rust-rdkafka migration](migrate-from-rdkafka.md) or [Java client API crosswalk](https://github.com/mingley/partitionline/blob/518531792adc25a909727f7d08c036f0c6cf8460/src/lib.rs#L165) |
| Understand delivery, memory and cancellation | [Resource contract](resource-contract.md), [error categories](api-stability.md) and [client design](design.md) |
| Configure TLS, SASL or token refresh | [Security](security.md) and [token lifecycle](auth-refresh.md) |
| Choose versions for an application rollout | [Release notes and checks](RELEASE.md), [adoption guide](ADOPTION.md) and [rollout exercise](adopter-exercise.md) |

For classic Kafka consumer groups, compare cooperative-sticky assignment,
mixed Rust/Java partition ownership, committed offsets after coordinator
movement and the independent RF1 readback target.
[Client and broker results with runnable examples](https://github.com/mingley/partitionline/blob/aaaf371819b96c72d7060667de5fff94ec87b3be/docs/evidence/perf/sticky-balance-20261205/README.md)

## Run a Kafka server or check compatibility

| I want to | Start here |
| --- | --- |
| Start the single-node server and verify an acknowledged record | [Run the client and broker locally](../README.md#run-the-client-and-broker-locally) |
| Increase RF1 partition capacity or diagnose Kafka storage error 56 | [Store count, index limits, file descriptors and restart options](broker-operations.md#capacity) |
| Diagnose CreateTopics policy error 44 | [RF1 batch sizing](support.md#what-the-standalone-broker-accepts) and [Apache 4.4.0 wire frames](https://github.com/mingley/partitionline/blob/26116e72e4819679a431a8bdd1a18e41002b3a5f/docs/evidence/perf/rf1-create-topics-20261216/README.md) |
| Verify a stopped RF1 backup, detect missing journals or roll back an upgrade | [Snapshot checksum and recovery](broker-operations.md#back-up-and-verify-a-stopped-kafka-server) and [broker crate README](https://github.com/mingley/partitionline/blob/7dad1e1a2d12dc13020b5af6dacf33913f1adaa7/partitionline-broker/README.md) |
| Check a Kafka API before choosing a deployment | [Client, Apache and RF1 wire matrix](support.md#what-the-standalone-broker-accepts), [wire versions](wire-versions.md) and [capability gaps](gaps.md) |
| Use Avro, JSON Schema or Protobuf | [Schema Registry companion](schema-companion.md) |

## Find active engineering work and evidence

In a checkout, `docs/plan/next-work.md` names the next client and broker
milestones. `docs/plan/tasks.json` supplies task IDs, dependencies and
acceptance criteria. `tests/conformance/features.json` records behavior by
feature. Follow an evidence link for the source, version, peer and test
profile behind a result. Readers using a published crate can find newer work
through `AGENTS.md` on the [repository's default branch](https://github.com/mingley/partitionline).
[Work plan](https://github.com/mingley/partitionline/blob/544c387337aa073e6ae0b5ea3b502346f18b14fe/docs/plan/next-work.md) · [Task registry](https://github.com/mingley/partitionline/blob/aaaf371819b96c72d7060667de5fff94ec87b3be/docs/plan/tasks.json) · [Feature registry](../tests/conformance/features.json)

- **Current results and open production gates.** [Status](STATUS.md) and [roadmap](ROADMAP.md)
- **Compare Kafka performance.** Find Rust 0.2.2, Java and librdkafka consumer throughput on Apache and RF1, repeated scan tails, verified RF1 readback, group-offset Admin calls and acknowledged producer comparisons. [Client and broker benchmarks](benchmark.md#reproduce-the-client-and-broker-comparisons) · [Measurement rules](benchmark-contract.md)
- **Choose a contribution and run the relevant checks.** [Contributor guide](https://github.com/mingley/partitionline/blob/b7d32571e61ffc5a2e95b187327108e933c706e0/CONTRIBUTING.md), [coding-agent guide](https://github.com/mingley/partitionline/blob/26116e72e4819679a431a8bdd1a18e41002b3a5f/AGENTS.md) and [task workflow](https://github.com/mingley/partitionline/blob/e235c6aed1a5ec6c4ed8759adc62af55f11c1c92/docs/plan/README.md)
- **Track design history.** [Long-term plan](CIVILIZATION.md) and [broker implementation plan](https://github.com/mingley/partitionline/blob/e235c6aed1a5ec6c4ed8759adc62af55f11c1c92/docs/plan/broker-implementation.md)
