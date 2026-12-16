# CreateTopics v2–4 on RF1 and Apache Kafka 4.4.0

On 16 December 2026 the ordinary RF1 listener at `7a2e660b` matched all
36 request and response pairs from a fresh Kafka 4.4.0 KRaft broker.
Both ran on Linux x86-64 over loopback PLAINTEXT with broker ID 7 and
one default partition. These checks cover API 19 and ordinary RF1 topics
without config overrides. They measure correctness only.

## How to size a batch

Kafka has two limits. First, the
[controller](https://github.com/apache/kafka/blob/4.4.0/core/src/main/scala/kafka/server/ControllerApis.scala#L381-L408)
removes duplicate and reserved names. The
[partition check](https://github.com/apache/kafka/blob/4.4.0/metadata/src/main/java/org/apache/kafka/controller/ReplicationControlManager.java#L1151-L1167)
counts explicit assignments, requested partitions or the configured default.
The second limit is [10,000 controller records](https://github.com/apache/kafka/blob/4.4.0/metadata/src/main/java/org/apache/kafka/controller/QuorumController.java#L174-L180).
Each successful topic in this profile needs
[one topic record plus one per partition](https://github.com/apache/kafka/blob/4.4.0/metadata/src/main/java/org/apache/kafka/controller/ReplicationControlManager.java#L797-L809).
Both checks apply to validation and creation. Lower local resource limits still apply.

| New RF1 partitions | Result on both brokers |
| --- | --- |
| 6,000 + 3,998 | Validation succeeds with exactly 10,000 records |
| 6,000 + 3,999 or 4,000 | Error 44, controller record limit |
| 6,000 + 4,001 | Error 44, partition limit |

For a policy failure, split the batch before retrying. The response includes
every original row, even repeated names. The probes require the distinct
[batch](https://github.com/apache/kafka/blob/4.4.0/metadata/src/main/java/org/apache/kafka/controller/errors/EventHandlerExceptionInfo.java#L78-L83)
and partition messages. They also cover manual assignments, the v4 default
and a reserved name. Each version attempts two rejected writes, then creates
the same names with one partition each to check for partial creation.

At `6b0debfa` a 6,000 + 4,001 request created both topics in the operator
regression test. The [old wire run](before.json) therefore uses validation
only. The previous binary came from `48d0bef5` with identical broker sources,
manifest and lockfile. The [new RF1](after.json) and [Apache](apache.json)
files contain identical hex frames, including length prefixes. The
[operator regression](../../../../partitionline-broker/tests/operator_server.rs)
also checks that the catalog journal stays byte-identical across rejected
writes, successful dry runs and a bad topic name. These cases do not
qualify replicated writes, ACL filtering, other Kafka versions or flexible
CreateTopics versions. RF1 still rejects configuration overrides.

## Reproduce

From the repository root run the first command offline. For a fresh live
comparison use the second with Rust 1.100.1, JDK 21.0.12.1 and the
[Apache installation used for discovery](../rf1-discovery-20261216/README.md).
The script builds both revisions, starts isolated brokers and compares
each frame to the retained bytes. It prints the working directory.

```sh
bash docs/evidence/perf/rf1-create-topics-20261216/replay.sh verify
K=/path/to/kafka_2.13-4.4.0 bash docs/evidence/perf/rf1-create-topics-20261216/replay.sh live
cargo test --locked --manifest-path partitionline-broker/Cargo.toml --test operator_server rf1_create_topics_checks_the_partition_limit_before_any_mutation
python3 -B scripts/check-broker-api-matrix.py
```

The SHA-256 of `kafka-metadata-4.4.0.jar` was
`26ba6ebbf022a19e9420e18fa1d382fff1c007828b6bf32032c854dd00e81079`.
The RF1 operator hashes were
`77173eadb2cc679b79679d9f6f209dd582592666ad1775cf90c34a510aaeaae8`
and `fef1d21ee4c158bfdc4907c1afc674bdbe7a7009d19074f663c1612fd7ae8fbd`.
