"""Check real classic rebalances, coordinator-owned metadata and committed offsets on Apache Kafka."""

import argparse
from contextlib import ExitStack
from io import BytesIO
import json
import os
from pathlib import Path
import select
import struct
import subprocess
import sys

from confluent_kafka import ConsumerGroupTopicPartitions, Producer, TopicPartition, libversion, version
from confluent_kafka.admin import AdminClient, NewTopic

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent / "rf1-fetch-readback-20261203"))
from compare import CONFIG, free_ports, server, wait_ready  # noqa: E402

TOPICS = ("owned-a", "owned-b")


def subscription(data):
    buf = BytesIO(data)

    def number(fmt):
        return struct.unpack(fmt, buf.read(struct.calcsize(fmt)))[0]

    def field(size):
        if size == -1:
            return None
        if size < 0:
            raise ValueError("invalid field length")
        result = buf.read(size)
        if len(result) != size:
            raise ValueError("truncated subscription")
        return result

    def string():
        value = field(number(">h"))
        return None if value is None else value.decode("utf-8")

    version = number(">h")
    if version != 3:
        raise ValueError(f"expected a v3 subscription, saw {version}")
    topics = [string() for _ in range(number(">i"))]
    user = field(number(">i"))
    owned = [(string(), [number(">i") for _ in range(number(">i"))]) for _ in range(number(">i"))]
    generation, rack = number(">i"), string()
    if buf.read(1):
        raise ValueError("trailing metadata")
    return dict(
        version=version,
        topics=topics,
        owned=owned,
        generation=generation,
        rack=rack,
        user_data=None if user is None else user.hex(),
        hex=data.hex(),
    )


def line(process):
    if not select.select([process.stdout], [], [], 40)[0]:
        raise TimeoutError("classic group workflow timed out")
    result = process.stdout.readline().strip()
    if not result:
        raise RuntimeError(f"classic group workflow exited {process.poll()}")
    return result


def committed(admin, group, topics):
    expected = [(t, p, 4) for t in topics for p in range(4)]
    result = admin.list_consumer_group_offsets(
        [ConsumerGroupTopicPartitions(group, [TopicPartition(t, p) for t, p, _ in expected])],
        request_timeout=10,
    )[group].result()
    observed = sorted((p.topic, p.partition, p.offset) for p in result.topic_partitions)
    if observed != sorted(expected):
        raise ValueError(f"committed offsets differ: {observed}")
    return observed


def run(args):
    work = args.output.resolve()
    work.mkdir(parents=True, exist_ok=False)
    kafka = args.kafka.resolve()
    port, control, *_ = free_ports()
    addr = f"127.0.0.1:{port}"
    props = work / "server.properties"
    props.write_text(
        CONFIG.read_text()
        .replace("28932", str(port))
        .replace("28933", str(control))
        .replace("./apache-data", str(work / "data"))
        + "\noffsets.topic.num.partitions=1\ngroup.initial.rebalance.delay.ms=0\nlog.index.size.max.bytes=1048576\n"
    )
    os.environ["KAFKA_HEAP_OPTS"] = "-Xms160m -Xmx256m"
    storage = kafka / "bin/kafka-storage.sh"
    cid = subprocess.check_output([storage, "random-uuid"], text=True).strip()
    subprocess.run(
        [storage, "format", "--standalone", "--config", props, "--cluster-id", cid],
        check=True,
        stdout=subprocess.DEVNULL,
    )
    java = [
        "java",
        "-Xms32m",
        "-Xmx128m",
        "-XX:ActiveProcessorCount=1",
        "-cp",
        f"{args.java.resolve()}:{kafka}/libs/*",
        "LiveGroup",
    ]
    programs = {"before": [args.before.resolve()], "candidate": [args.candidate.resolve()], "java": java}
    receipts = []
    with server(
        [kafka / "bin/kafka-server-start.sh", props], work / "apache.log", args.broker_cpu
    ) as broker:
        wait_ready(addr, broker)
        admin = AdminClient({"bootstrap.servers": addr})
        for future in admin.create_topics([NewTopic(t, 4, 1) for t in TOPICS], request_timeout=20).values():
            future.result()
        producer = Producer({"bootstrap.servers": addr, "acks": "all", "enable.idempotence": True})
        written = []

        def delivered(error, msg):
            written.append((msg.topic(), msg.partition(), msg.offset(), str(error) if error else None))

        for topic in TOPICS:
            for p in range(4):
                for offset in range(4):
                    key = f"{p}/{offset}"
                    producer.produce(
                        topic,
                        partition=p,
                        key=key.encode(),
                        value=f"{topic}/{key}".encode(),
                        on_delivery=delivered,
                    )
        if producer.flush(15) or sorted(written) != [
            (t, p, i, None) for t in TOPICS for p in range(4) for i in range(4)
        ]:
            raise ValueError("seed offset or acknowledgement mismatch")
        for index in range(6):
            peer = list(programs)[(index + args.phase) % 3]
            group = f"pl-owned-{args.phase}-{index}-{peer}"
            cmd = ["taskset", "-c", str(args.client_cpu), *programs[peer], addr, group]
            with ExitStack() as stack:
                log = stack.enter_context((work / (group + ".log")).open("w"))
                proc = subprocess.Popen(
                    cmd, stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=log, text=True, bufsize=1
                )
                stack.callback(proc.wait)
                stack.callback(proc.kill)
                stack.callback(proc.stdout.close)
                stack.callback(proc.stdin.close)
                label, first, second = line(proc).split()
                if label != "OWN" or int(second) <= int(first):
                    raise ValueError("forced rebalance did not advance generation")
                entries = admin.list_groups(group=group, timeout=10)
                if (
                    len(entries) != 1
                    or entries[0].id != group
                    or entries[0].state != "Stable"
                    or entries[0].protocol != "cooperative-sticky"
                    or len(entries[0].members) != 1
                ):
                    raise ValueError(f"unexpected classic group state {entries}")
                wire = subscription(entries[0].members[0].metadata)
                if (
                    wire["owned"] != [(TOPICS[0], list(range(4)))]
                    or wire["topics"] != [TOPICS[0]]
                    or wire["generation"] != int(first)
                ):
                    raise ValueError(f"real owned subscription differs for {peer}: {wire}")
                initial = committed(admin, group, TOPICS[:1])
                proc.stdin.write("extend\n")
                proc.stdin.flush()
                if line(proc) != "DONE" or proc.wait(timeout=10) != 0:
                    raise RuntimeError("incomplete expanded subscription")
                final = committed(admin, group, TOPICS)
                receipts.append(
                    dict(
                        peer=peer,
                        group=group,
                        generations=[int(first), int(second)],
                        wire=wire,
                        initial_commits=initial,
                        final_commits=final,
                        verified_records=32,
                    )
                )
                (work / "receipts.json").write_text(
                    json.dumps(
                        dict(
                            phase=args.phase,
                            librdkafka=libversion()[0],
                            python_binding=version(),
                            client_cpu=args.client_cpu,
                            broker_cpu=args.broker_cpu,
                            workflows=receipts,
                        ),
                        indent=2,
                    )
                    + "\n"
                )
        if broker.poll() is not None:
            raise RuntimeError("broker exited before verification")


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    for k in ("before", "candidate", "output", "kafka", "java"):
        p.add_argument("--" + k, type=Path, required=True)
    for k in ("phase", "client-cpu", "broker-cpu"):
        p.add_argument("--" + k, type=int, required=True)
    args = p.parse_args()
    if not __debug__ or args.client_cpu == args.broker_cpu:
        p.error("use separate CPUs with assertions enabled")
    run(args)
