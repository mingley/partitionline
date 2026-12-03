"""Probe a fresh plaintext broker using the built Rust examples and librdkafka."""

import argparse
import json
import os
import socket
import struct
import subprocess
import time
from pathlib import Path

from confluent_kafka import Consumer, KafkaError, Producer, TopicPartition, libversion


def api_versions(address):
    host, port = address.rsplit(":", 1)
    request = struct.pack(">hhih", 18, 0, 47, 0)
    with socket.create_connection((host, int(port)), timeout=5) as peer:
        peer.sendall(struct.pack(">i", len(request)) + request)
        with peer.makefile("rb") as stream:
            size, = struct.unpack(">i", stream.read(4))
            assert 10 <= size <= 65536, size
            body = stream.read(size)
    correlation, error, count = struct.unpack_from(">ihi", body)
    assert (correlation, error, len(body)) == (47, 0, 10 + 6 * count)
    return sorted(list(row) for row in struct.iter_unpack(">hhh", body[10:]))


def read_history(bootstrap, topic, isolation):
    consumer = Consumer({"bootstrap.servers": bootstrap, "group.id": "pl-manual-readback",
                         "enable.auto.commit": False, "enable.partition.eof": True,
                         "isolation.level": isolation})
    records = []
    try:
        part = TopicPartition(topic, 0, 0)
        low, high = consumer.get_watermark_offsets(part, timeout=10)
        consumer.assign([part])
        deadline = time.monotonic() + 20
        while time.monotonic() < deadline:
            message = consumer.poll(1)
            if message is None:
                continue
            if message.error():
                if message.error().code() == KafkaError._PARTITION_EOF and message.offset() == high:
                    return {"watermarks": [low, high], "records": records}
                raise RuntimeError(message.error())
            records.append([message.offset(), message.value().decode()])
        raise TimeoutError(f"{isolation} did not reach {high}: {records}")
    finally:
        consumer.close()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("bootstrap")
    parser.add_argument("example_dir", type=Path)
    parser.add_argument("--topic", default="pl-440-receipts")
    args = parser.parse_args()
    env = dict(os.environ, KAFKA_BOOTSTRAP=args.bootstrap, KAFKA_TOPIC=args.topic,
               KAFKA_TRANSACTIONAL_ID=args.topic + "-rust")
    report = {"librdkafka": libversion()[0], "api_versions_v0": api_versions(args.bootstrap)}
    outputs = {}
    for name in ("admin", "roundtrip", "txn"):
        result = subprocess.run([args.example_dir.resolve() / name], env=env,
                                text=True, stdout=subprocess.PIPE, check=True, timeout=60)
        outputs[name] = result.stdout.splitlines()
    assert f"{args.topic} error=0" in outputs["admin"], outputs
    assert outputs["roundtrip"] == [f"ok {args.topic}-0@0 bytes=14"], outputs
    assert outputs["txn"] == [f"{args.topic}-0@1"], outputs
    report["rust_examples"] = outputs
    producer = Producer({"bootstrap.servers": args.bootstrap,
                         "transactional.id": args.topic + "-independent"})
    producer.init_transactions(20)
    producer.begin_transaction()
    producer.produce(args.topic, partition=0, value=b"aborted-by-librdkafka")
    assert producer.flush(10) == 0
    producer.abort_transaction(20)
    committed = [[0, "live-roundtrip"], [1, "hello from a transaction"]]
    for isolation in ("read_committed", "read_uncommitted"):
        history = read_history(args.bootstrap, args.topic, isolation)
        expected = committed if isolation == "read_committed" else committed + [[3, "aborted-by-librdkafka"]]
        assert history == {"watermarks": [0, 5], "records": expected}, history
        report[isolation] = history
    print(json.dumps(report, indent=2))


if __name__ == "__main__":
    main()
