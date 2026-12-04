"""Four-partition, 1 KiB RF1 control with independent delivery and offset verification."""

import struct
import time

from confluent_kafka import Consumer, Producer, TopicPartition
from confluent_kafka.admin import AdminClient, NewTopic

TOPIC = "pl-batched-readback"
PARTITIONS = 4
PER_PARTITION = 4096
BATCH_RECORDS = 64
RECORD_BYTES = 1024


def values():
    # Unique partition and offset in every value. Materialize expected bytes outside the clock.
    return [[struct.pack(">II", p, offset) + bytes([p + 65]) * (RECORD_BYTES - 8)
             for offset in range(PER_PARTITION)] for p in range(PARTITIONS)]


def populate(address, expected):
    admin = AdminClient({"bootstrap.servers": address})
    admin.create_topics([NewTopic(TOPIC, PARTITIONS, 1)], request_timeout=10)[TOPIC].result(12)
    producer = Producer({"bootstrap.servers": address, "enable.idempotence": False, "acks": 1,
                         "retries": 0, "batch.num.messages": BATCH_RECORDS, "batch.size": 131072,
                         "max.in.flight.requests.per.connection": 1, "linger.ms": 20,
                         "compression.type": "none"})
    delivered = [0] * PARTITIONS

    def receipt(error, message):
        assert not error, error
        p = message.partition()
        offset = delivered[p]
        assert message.offset() == offset and message.value() == expected[p][offset]
        delivered[p] += 1

    for start in range(0, PER_PARTITION, BATCH_RECORDS):
        for p in range(PARTITIONS):
            for value in expected[p][start:start + BATCH_RECORDS]:
                producer.produce(TOPIC, value=value, partition=p, on_delivery=receipt)
        assert producer.flush(10) == 0
    assert delivered == [PER_PARTITION] * PARTITIONS
    return delivered


def readback(address, page, expected):
    reader = Consumer({"bootstrap.servers": address, "group.id": "wide-scan",
                       "enable.auto.commit": False, "fetch.wait.max.ms": 10, "fetch.min.bytes": 1,
                       "message.max.bytes": 262144, "fetch.max.bytes": page * PARTITIONS, "max.partition.fetch.bytes": page})
    try:
        parts = [TopicPartition(TOPIC, p, 0) for p in range(PARTITIONS)]
        for tp in parts:
            assert reader.get_watermark_offsets(tp, timeout=5) == (0, PER_PARTITION)
        positions = [0] * PARTITIONS
        seen = 0
        total = PER_PARTITION * PARTITIONS
        first = None
        start = time.monotonic_ns()
        reader.assign(parts)
        while seen < total:
            batch = reader.consume(min(256, total - seen), timeout=5)
            if not batch:
                raise TimeoutError(f"scan stalled at {positions}")
            if first is None:
                first = time.monotonic_ns() - start
            for message in batch:
                assert not message.error(), message.error()
                p = message.partition()
                offset = positions[p]
                assert message.offset() == offset and message.value() == expected[p][offset]
                positions[p] += 1
            seen += len(batch)
        elapsed = time.monotonic_ns() - start
        assert positions == [PER_PARTITION] * PARTITIONS
        return {"records": seen, "scan_ns": elapsed, "first_batch_ns": first}
    finally:
        reader.close()
