# Cluster discovery and KIP-848 assignment

On 16 December 2026, the [Rust client and RF1 source](https://github.com/mingley/partitionline/commit/8308ef5ad08adb291f419e81c8b2de81fbeb87ae)
ran on x86-64 Linux with stable Rust 1.100.1, JDK 21, Apache Kafka 4.4.0
and confluent-kafka 2.16.2 (librdkafka 2.16.0). The tests use disposable
plaintext listeners. The [support matrix](../../../support.md#what-the-standalone-broker-accepts)
distinguishes the APIs available on each server.

## Inspecting an RF1 server

The [read-only example](../../../../examples/describe_cluster.rs) and Java Admin
looked up cluster `local` and found controller ID 0, one unfenced broker and
its advertised loopback address. A loopback TCP relay recorded request keys
and versions. Java and librdkafka requested authorized operations. The
returned mask agreed with Metadata. The operation set is not an inventory
of implemented handlers.

| Client | Observed requests during discovery |
| --- | --- |
| Partitionline `Admin::describe_cluster_timeout` | ApiVersions v4, DescribeCluster v2 |
| Java Admin 4.1.2, 4.2.1, 4.3.1 | ApiVersions v4, Metadata v13 and DescribeCluster v2 |
| Java Admin 4.4.0 | ApiVersions v5 followed by v4, Metadata v13 and DescribeCluster v2 |
| librdkafka `describe_cluster` | ApiVersions v3, Metadata v13 and v10. No request for key 60. |

ApiVersions v0 reported exactly
`0:3–13, 1:4–6, 2:1–3, 3:0–13, 18:0–4, 19:2–4, 20:1–6, 60:0–2`.
The [Java serializer check](DiscoveryOracle.java) independently constructs
26 request and response pairs per SDK. All 104 pairs passed on the four
Java client versions above. It checks flexible headers, signed
correlation IDs, byte equality, decoding to end of frame, the optional
operations mask, fenced-broker flag and errors 114 and 115.
[Apache request](https://github.com/apache/kafka/blob/4.3.1/clients/src/main/resources/common/message/DescribeClusterRequest.json) ·
[Response](https://github.com/apache/kafka/blob/4.3.1/clients/src/main/resources/common/message/DescribeClusterResponse.json) ·
[Endpoint checks](https://github.com/apache/kafka/blob/4.3.1/core/src/main/scala/kafka/server/AuthHelper.scala).

Run from the repository root, using a new data directory. The Java example
expects the configured ID, host, port and cluster below.

```sh
cargo run --locked --manifest-path partitionline-broker/Cargo.toml --bin operator -- \
  serve --data "$(mktemp -d)" --cluster oracle-rf1 --broker-id 11 \
  --listen 127.0.0.1:29817 --advertise-host 127.0.0.1
```

In another shell set `JARS` to a directory containing the corresponding client
jars and `slf4j-api-1.7.36.jar`. The three earlier client digests are in the
[SDK manifest](../../../../scripts/client-capability-java.py). Use the 4.4.0
jar from the [verified distribution](../apache-4.4.0-20261203/receipt.json).

```sh
E=docs/evidence/client/discovery-assignor-20261216
KAFKA_BOOTSTRAP=127.0.0.1:29817 cargo run --locked --example describe_cluster
for version in 4.1.2 4.2.1 4.3.1 4.4.0; do
  java -cp "$JARS/kafka-clients-$version.jar:$JARS/slf4j-api-1.7.36.jar" \
    "$E/DiscoveryOracle.java" 29817 "$version"
done
```

Stop the listener with Ctrl-C. The [quickstart](../../../../README.md#run-the-client-and-broker-locally)
also exercises topic creation and acknowledged Produce/Fetch. Its round trip
returned 14 bytes at offset 0 here and against Apache 4.4.0.

## Asking Apache Kafka for a server-side assignor

Before the startup change the first CLI join on a fresh broker failed with
`NOT_COORDINATOR` (16). The same binary passed five assignments after
coordinator initialization. A new first join with bounded retries succeeded
on a second fresh cluster. The retained script repeated all five cases on
a third fresh cluster with independent offset reads. The [client tests](../../../../tests/client_api.rs)
inject repeated 14, 15 and 16 replies, check the original deadline and
member identity, and exercise rejoin and terminal errors. The real broker
check does not force coordinator loss or count retries.

| Configuration | Assignor reported by Apache Kafka |
| --- | --- |
| CLI `range` or `uniform` | `range` or `uniform` respectively |
| No preference | `uniform` on the tested default configuration |
| File `group.remote.assignor=range` | `range` |
| File `range` and CLI `uniform` | `uniform` |
| Unknown CLI name | Error 112, `UNSUPPORTED_ASSIGNOR` |

Run [groups.py](groups.py) against a fresh, disposable
[Apache 4.4.0 single-node broker](../apache-4.4.0-20261203/README.md#reproduce).
It creates five one-partition topics and fresh groups on localhost, observes
the assignment through librdkafka Admin, writes one record per topic and
verifies the Rust consumer's record and the saved next offset. This requires
a group coordinator. RF1 does not serve these requests.

```sh
E=docs/evidence/client/discovery-assignor-20261216
work=$(mktemp -d)
python3 -m venv "$work/peer"
"$work/peer/bin/pip" install confluent-kafka==2.16.2
cargo build --locked --example verifiable_consumer
"$work/peer/bin/python" "$E/groups.py" "${CARGO_TARGET_DIR:-target}/debug/examples/verifiable_consumer"
```

This covers a single member and one partition per group. Mixed membership,
authenticated joins, abrupt coordinator loss and durable multi-node recovery
need separate runs. [Apache heartbeat schema](https://github.com/apache/kafka/blob/4.4.0/clients/src/main/resources/common/message/ConsumerGroupHeartbeatRequest.json).
