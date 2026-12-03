# Apache Kafka 4.4.0 client smoke test

On 3 December 2026, the Rust Admin example created a single-partition topic
on a fresh Apache Kafka 4.4.0 KRaft broker. The round-trip example wrote and
fetched `live-roundtrip` at offset 0. The transaction example acknowledged
and committed `hello from a transaction` at offset 1. An independent
librdkafka producer then aborted a third record at offset 3.

| Independent manual reader | Low / high offsets | Visible data offsets |
| --- | --- | --- |
| librdkafka `read_committed` | 0 / 5 | 0, 1 |
| librdkafka `read_uncommitted` | 0 / 5 | 0, 1, 3 |

Both readers checked the full payloads and reached end-of-partition.
The Rust toolchain was 1.100.1 on Linux x86_64. Kafka ran on OpenJDK
21.0.12.1 with a 256 MiB heap, plaintext, RF1, minimum ISR 1 and a journal
flush interval of one message. The Python binding was 2.16.2 with
librdkafka 2.16.0. The distribution SHA-512 and exact client source are
in the receipt. This run covers ordinary I/O and selected transaction
behavior. Group rebalances, auth, fault recovery and throughput need their
own checks. The existing three digest-pinned release profiles remain separate.
[Receipt and raw ApiVersions response triples](receipt.json) ·
[Apache distribution checksum](https://downloads.apache.org/kafka/4.4.0/kafka_2.13-4.4.0.tgz.sha512)

The 4.4.0 listener advertised 77 keys. Compared with the previous 4.3.1
capture, five ranges grew and two keys appeared. The CSV joins all observed
keys from both Apache runs and the RF1 operator. Names come from the Apache
4.4.0 client jar. A blank cell means the listener omitted that key.
[Wire ranges for all three listeners](wire-ranges.csv) ·
[Earlier live capture](../../perf/rf1-client-broker-20261203/api-versions.json) ·
[Apache 4.4 protocol](https://kafka.apache.org/44/design/protocol/)

## Reproduce

Use the Apache 4.4.0 binary distribution, JDK 21 and the committed
[single-node settings](../../perf/rf1-client-broker-20261203/server.properties).
From the repository root, set `KAFKA_DIST` to the extracted distribution.
Run the following in a new temporary directory with those settings copied
to `server.properties`. The configured ports are 28932 and 28933.

```sh
export KAFKA_HEAP_OPTS="-Xms192m -Xmx256m"
cluster_id=$("$KAFKA_DIST/bin/kafka-storage.sh" random-uuid)
"$KAFKA_DIST/bin/kafka-storage.sh" format --standalone --config server.properties --cluster-id "$cluster_id"
"$KAFKA_DIST/bin/kafka-server-start.sh" server.properties
```

In another shell at the repository root, use a fresh topic for each run.
The probe takes the directory containing the built examples. Adjust that
argument if you set `CARGO_TARGET_DIR`.

```sh
cargo build --locked --example admin --example roundtrip --example txn
python3 -m venv /tmp/partitionline-440-peer
/tmp/partitionline-440-peer/bin/pip install confluent-kafka==2.16.2
/tmp/partitionline-440-peer/bin/python docs/evidence/client/apache-4.4.0-20261203/smoke.py 127.0.0.1:28932 target/debug/examples
```
