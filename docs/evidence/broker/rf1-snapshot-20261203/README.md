# RF1 stopped snapshot and independent readback

On main `e5f31225`, librdkafka received offset 0 for `original`. Removing
just the journal of its partition from the stopped directory allowed
`replacement` to receive the same offset. This case left the catalog,
identity and partition directory intact. The new operator refused that
directory before binding a listener. After restoring the journal, librdkafka
fetched `original` at offset 0 and the next Produce received offset 1.

The independent probe copies the stopped directory, verifies its checksum
at the new path and checks refusal of a missing individual journal. It
also tries a valid journal from the older generation after the second
write. The latest snapshot checksum rejects that copy. The second topic
partition receives no writes during the test.
[Probe](readback.py) · [Operator procedure](../../../broker-operations.md#back-up-and-verify-a-stopped-kafka-server)

From the repository root, run the process regression and point the independent
probe at a built or installed operator. The probe creates its own temporary
directory. It uses a plaintext `acks=1` producer, direct partition assignment
and disabled auto-commit.

```sh
cargo test --locked --manifest-path partitionline-broker/Cargo.toml --test operator_server
cargo build --locked --manifest-path partitionline-broker/Cargo.toml --bin operator
python3 -m venv /tmp/partitionline-rf1-peer
/tmp/partitionline-rf1-peer/bin/pip install confluent-kafka==2.16.2
/tmp/partitionline-rf1-peer/bin/python docs/evidence/broker/rf1-snapshot-20261203/readback.py partitionline-broker/target/debug/operator
```

The process regression additionally covers an abrupt exit after an ack,
unused partitions during legacy migration, an interrupted identity
upgrade, a truncated catalog and joint loss of the journal and its marker.
The checks were run on Linux. Power loss, network filesystems and RF3
replication have separate qualification requirements.
