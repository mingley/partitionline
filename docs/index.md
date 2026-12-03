# Partitionline documentation

Partitionline is a Rust client for Apache Kafka. This repository also contains
an experimental Kafka server and a Schema Registry companion. Start with
the [working local example](../README.md#run-the-client-and-broker-locally),
the [client and broker support matrix](support.md) or the
[current work plan](https://github.com/mingley/partitionline/blob/c093c9936945ec2fa1b16ac28fea9ff7937cac31/docs/plan/next-work.md).

## Use the Rust Kafka client

| I want to | Start here |
| --- | --- |
| Produce, fetch or join a consumer group | [Examples](../README.md#produce) and [published API reference](https://docs.rs/partitionline) |
| Configure batching, commits, transactions or retries | [Configuration and troubleshooting](guide.md) |
| Port an existing application | [rust-rdkafka migration](migrate-from-rdkafka.md) or [Java client API crosswalk](https://github.com/mingley/partitionline/blob/518531792adc25a909727f7d08c036f0c6cf8460/src/lib.rs#L165) |
| Understand delivery, memory and cancellation | [Resource contract](resource-contract.md), [error categories](api-stability.md) and [client design](design.md) |
| Configure TLS, SASL or token refresh | [Security](security.md) and [token lifecycle](auth-refresh.md) |
| Choose versions for an application rollout | [Release notes and checks](RELEASE.md), [adoption guide](ADOPTION.md) and [rollout exercise](adopter-exercise.md) |

## Run a Kafka server or check compatibility

| I want to | Start here |
| --- | --- |
| Start the single-node server and verify an acknowledged record | [Run the client and broker locally](../README.md#run-the-client-and-broker-locally) |
| Verify a stopped RF1 backup, detect missing journals or roll back an upgrade | [Snapshot checksum and recovery](broker-operations.md#back-up-and-verify-a-stopped-kafka-server) and [broker crate README](https://github.com/mingley/partitionline/blob/dbe876365c21185a846216787dcb663f58998e42/partitionline-broker/README.md) |
| Check a Kafka API before choosing a deployment | [Client, Apache and RF1 wire matrix](support.md#what-the-standalone-broker-accepts), [wire versions](wire-versions.md) and [capability gaps](gaps.md) |
| Use Avro, JSON Schema or Protobuf | [Schema Registry companion](schema-companion.md) |

## Find active engineering work and evidence

In a checkout, `docs/plan/next-work.md` names the next client and broker
milestones. `docs/plan/tasks.json` supplies task IDs, dependencies and
acceptance criteria. `tests/conformance/features.json` records behavior by
feature. Follow an evidence link for the source, version, peer and test
profile behind a result. Readers using a published crate can find newer work
through `AGENTS.md` on the [repository's default branch](https://github.com/mingley/partitionline).
[Work plan](https://github.com/mingley/partitionline/blob/c093c9936945ec2fa1b16ac28fea9ff7937cac31/docs/plan/next-work.md) · [Task registry](https://github.com/mingley/partitionline/blob/e235c6aed1a5ec6c4ed8759adc62af55f11c1c92/docs/plan/tasks.json) · [Feature registry](../tests/conformance/features.json)

- **Current results and open production gates.** [Status](STATUS.md) and [roadmap](ROADMAP.md)
- **Reproduce a performance comparison.** [Benchmark commands](benchmark.md), [measurement rules](benchmark-contract.md) and [fixed-client and fixed-broker results](https://github.com/mingley/partitionline/blob/985529e72bcbb8996f1667979f77989247682bd1/docs/evidence/perf/rf1-client-broker-20261203/README.md)
- **Choose a contribution and run the relevant checks.** [Contributor guide](https://github.com/mingley/partitionline/blob/b7d32571e61ffc5a2e95b187327108e933c706e0/CONTRIBUTING.md), [coding-agent guide](https://github.com/mingley/partitionline/blob/b7d32571e61ffc5a2e95b187327108e933c706e0/AGENTS.md) and [task workflow](https://github.com/mingley/partitionline/blob/e235c6aed1a5ec6c4ed8759adc62af55f11c1c92/docs/plan/README.md)
- **Track design history.** [Long-term plan](CIVILIZATION.md) and [broker implementation plan](https://github.com/mingley/partitionline/blob/e235c6aed1a5ec6c4ed8759adc62af55f11c1c92/docs/plan/broker-implementation.md)
