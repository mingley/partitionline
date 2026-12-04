"""Write two matched single-partition histories through the public Kafka protocol."""
import argparse
import collections
import contextlib
import hashlib
import json
import os
from pathlib import Path
import struct
import subprocess
import sys
import time

from confluent_kafka import Producer
from confluent_kafka.admin import AdminClient, NewTopic

EVIDENCE = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(EVIDENCE / "rf1-fetch-readback-20261203"))
from compare import CONFIG, broker, free_ports, server, wait_ready

HISTORIES = {1: 49_152, 64: 262_144}


def save(path, value):
    path.write_text(json.dumps(value, indent=2, sort_keys=True) + "\n")


def populate(address, first_timestamp):
    admin = AdminClient({"bootstrap.servers": address})
    receipts = {}
    for batch, count in HISTORIES.items():
        topic = f"catchup-b{batch}"
        admin.create_topics([NewTopic(topic, 1, 1)])[topic].result(20)
        producer = Producer({
            "bootstrap.servers": address, "acks": 1, "enable.idempotence": False,
            "max.in.flight.requests.per.connection": 1, "retries": 0, "linger.ms": 100,
            "compression.type": "none", "batch.size": 131072, "batch.num.messages": batch,
        })
        seen = 0

        def receipt(error, message):
            nonlocal seen
            if (error or message.partition() != 0 or message.offset() != seen
                    or message.value() != str(seen).encode("ascii")):
                raise ValueError(f"delivery at {topic}/{seen}: {error}")
            seen += 1

        for pos in range(count):
            producer.produce(topic, partition=0, value=str(pos).encode("ascii"),
                             timestamp=first_timestamp + pos // 64, on_delivery=receipt)
            if batch > 1 and (pos + 1) % batch == 0 and producer.flush(10):
                raise TimeoutError(f"unfinished batch at {topic}/{pos}")
        if producer.flush(120) or seen != count:
            raise ValueError(f"incomplete history for {topic}: {seen} receipts")
        receipts[topic] = {"records": seen, "first_offset": 0, "last_offset": seen - 1}
        print(f"{address} verified {seen} acknowledged {topic} values", flush=True)
    return receipts


def layout(payloads):
    count = 0
    batch_sizes = collections.Counter()
    epochs = collections.Counter()
    raw_hash, canonical_hash = hashlib.sha256(), hashlib.sha256()
    byte_count = 0
    for payload in payloads:
        data = memoryview(payload)
        pos = 0
        while pos < len(data):
            base, length, epoch = struct.unpack_from(">qii", data, pos)
            end = pos + 12 + length
            if length < 49 or end > len(data) or data[pos + 16] != 2 or base != count:
                raise ValueError(f"invalid assigned Kafka batch at {base}, expected {count}")
            delta, = struct.unpack_from(">i", data, pos + 23)
            records, = struct.unpack_from(">i", data, pos + 57)
            if records < 1 or delta != records - 1:
                raise ValueError(f"invalid logical range at {base}")
            batch_sizes[records] += 1
            epochs[epoch] += 1
            raw_hash.update(data[pos:end])
            # The broker assigns partition leader epoch outside the Kafka batch CRC.
            canonical_hash.update(data[pos:pos + 12])
            canonical_hash.update(b"\0" * 4)
            canonical_hash.update(data[pos + 16:end])
            byte_count += end - pos
            count += records
            pos = end
    return {"records": count, "bytes": byte_count, "batch_sizes": dict(batch_sizes),
            "leader_epochs": dict(epochs), "sha256": raw_hash.hexdigest(),
            "epoch_normalized_sha256": canonical_hash.hexdigest()}


def entries(path):
    data = memoryview(path.read_bytes())
    if data[:8] != b"PLJRNL01":
        raise ValueError(f"invalid file header in {path}")
    pos = 24
    while pos < len(data):
        if data[pos:pos + 8] != b"PLENTRY1":
            raise ValueError(f"invalid entry header in {path} at {pos}")
        size, = struct.unpack_from(">I", data, pos + 8)
        pos += 32
        if not size or pos + size > len(data):
            raise ValueError(f"invalid entry length at {pos}")
        yield data[pos:pos + size]
        pos += size


def verify_stopped(work):
    result = {"rf1": {}, "apache": {}}
    for journal in sorted((work / "rf1-data/partitions").glob("*.journal")):
        row = layout(entries(journal))
        batch, = row["batch_sizes"]
        topic = f"catchup-b{batch}"
        if topic in result["rf1"]:
            raise ValueError("ambiguous journal history")
        result["rf1"][topic] = row
    for batch, count in HISTORIES.items():
        topic = f"catchup-b{batch}"
        files = sorted((work / "apache-data" / f"{topic}-0").glob("*.log"))
        row = layout(p.read_bytes() for p in files)
        rf1 = result["rf1"][topic]
        if (rf1["records"] != count or row["records"] != count
                or row["batch_sizes"] != {batch: count // batch}
                or rf1["batch_sizes"] != row["batch_sizes"]
                or row["sha256"] != rf1["sha256"]):
            raise ValueError(f"stopped datasets differ for {topic}: {rf1}, {row}")
        result["apache"][topic] = row
    return result


def prepare(args):
    out = args.output.resolve()
    out.mkdir(parents=True, exist_ok=False)
    kafka, operator = args.kafka.resolve(), args.operator.resolve()
    ports = free_ports()
    apache, rf1 = (f"127.0.0.1:{p}" for p in (ports[0], ports[2]))
    text = CONFIG.read_text().replace("28932", str(ports[0])).replace("28933", str(ports[1]))
    props = out / "server.properties"
    props.write_text(text.replace("./apache-data", str(out / "apache-data")))
    os.environ.update(KAFKA_HEAP_OPTS="-Xms192m -Xmx256m", TOKIO_WORKER_THREADS="1")
    os.sched_setaffinity(0, {args.client_cpu})
    storage = kafka / "bin/kafka-storage.sh"
    cluster = subprocess.check_output([storage, "random-uuid"], text=True).strip()
    subprocess.run([storage, "format", "--standalone", "--config", props, "--cluster-id", cluster],
                   check=True, stdout=subprocess.DEVNULL)
    timestamp = int(time.time() * 1000) - 60_000
    with contextlib.ExitStack() as stack:
        stock = stack.enter_context(server([kafka / "bin/kafka-server-start.sh", props], out / "apache.log", args.broker_cpu))
        subprocess.run([kafka / "bin/kafka-topics.sh", "--bootstrap-server", apache, "--list"],
                       check=True, timeout=45, stdout=subprocess.DEVNULL)
        op = stack.enter_context(broker(operator, out / "rf1-data", rf1, args.broker_cpu, out / "rf1.log"))
        wait_ready(rf1, op)
        receipts = {name: populate(address, timestamp) for name, address in (("rf1", rf1), ("apache", apache))}
        if any(p.poll() is not None for p in (stock, op)):
            raise RuntimeError("server exited during setup")
    save(out / "receipts.json", {"first_timestamp_ms": timestamp, "brokers": receipts})
    save(out / "layout.json", verify_stopped(out))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    for arg in ("kafka", "operator", "output"):
        parser.add_argument("--" + arg, type=Path, required=True)
    parser.add_argument("--broker-cpu", type=int, required=True)
    parser.add_argument("--client-cpu", type=int, required=True)
    args = parser.parse_args()
    if not __debug__ or args.broker_cpu == args.client_cpu or not {args.broker_cpu, args.client_cpu} <= os.sched_getaffinity(0):
        parser.error("enable assertions and select two available CPUs")
    prepare(args)
