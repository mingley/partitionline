"""Run verified public share-consumer windows on a fresh Apache Kafka 4.4.0 broker."""

import argparse
import contextlib
import hashlib
import json
import os
from pathlib import Path
import select
import subprocess
import sys
import time

from confluent_kafka import (
    Consumer,
    KafkaError,
    KafkaException,
    Producer,
    TopicPartition,
    libversion,
    version,
)
from confluent_kafka.admin import AdminClient, NewTopic

COMMON = Path.cwd() / "docs/evidence/perf/rf1-fetch-readback-20261203"
sys.path.insert(0, str(COMMON))
from compare import CONFIG, free_ports, server, wait_ready

SIZES = (1, 64, 1024)
ORDER = ((0, 1, 3, 2), (1, 2, 0, 3), (2, 3, 1, 0), (3, 0, 2, 1))


def store(path, value):
    path.write_text(json.dumps(value, indent=2) + "\n")


def digest(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def line(proc):
    if not select.select([proc.stdout], [], [], 35)[0]:
        raise TimeoutError("reader deadline")
    result = proc.stdout.readline().strip()
    if not result:
        raise RuntimeError(f"reader exited {proc.poll()}")
    return result


@contextlib.contextmanager
def reader(command, log, cpu):
    with log.open("w") as output:
        proc = subprocess.Popen(
            ["taskset", "-c", str(cpu), *map(str, command)],
            text=True,
            bufsize=1,
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=output,
        )
        try:
            assert line(proc) == "READY"
            yield proc
            proc.stdin.close()
            if proc.wait(timeout=20):
                raise RuntimeError(f"reader close {proc.returncode}")
        finally:
            if proc.poll() is None:
                proc.kill()
            proc.wait()
            if not proc.stdin.closed:
                proc.stdin.close()
            proc.stdout.close()


def seed(writer, topic, start, count, stamp):
    receipts = []

    def record(error, msg):
        receipts.append((str(error) if error else None, msg.partition(), msg.offset()))

    for seq in range(start, start + count):
        key = seq.to_bytes(8, "big", signed=True)
        writer.produce(
            topic,
            partition=0,
            key=key,
            value=b"share-check:" + key,
            timestamp=stamp + seq,
            on_delivery=record,
        )
    assert writer.flush(10) == 0
    assert receipts == [(None, 0, offset) for offset in range(start, start + count)]


def recovered_watermarks(inspector, tp):
    deadline = time.monotonic() + 30
    while True:
        try:
            return inspector.get_watermark_offsets(tp, timeout=5)
        except KafkaException as exc:
            err = exc.args[0]
            if time.monotonic() > deadline or (
                not err.retriable()
                and err.code()
                not in {
                    KafkaError._UNKNOWN_PARTITION,
                    KafkaError.UNKNOWN_TOPIC_OR_PART,
                    KafkaError.LEADER_NOT_AVAILABLE,
                    KafkaError._TRANSPORT,
                    KafkaError._TIMED_OUT,
                }
            ):
                raise
            time.sleep(0.1)


def run(args):
    out, kafka = args.out.resolve(), args.kafka.resolve()
    out.mkdir(parents=True, exist_ok=False)
    addr_port, control_port, *_ = free_ports()
    addr = f"127.0.0.1:{addr_port}"
    cfg = (
        CONFIG.read_text()
        .replace("28932", str(addr_port))
        .replace("28933", str(control_port))
    )
    cfg = cfg.replace("./apache-data", str(out / "data"))
    cfg += (
        "offsets.topic.num.partitions=1\ngroup.initial.rebalance.delay.ms=0\n"
        "share.coordinator.state.topic.replication.factor=1\nshare.coordinator.state.topic.min.isr=1\n"
        "share.coordinator.state.topic.num.partitions=1\n"
    )
    props = out / "server.properties"
    props.write_text(cfg)
    os.environ.update(KAFKA_HEAP_OPTS="-Xms160m -Xmx256m", TOKIO_WORKER_THREADS="1")
    os.sched_setaffinity(0, {args.client_cpu})
    storage = kafka / "bin/kafka-storage.sh"
    cid = subprocess.check_output([storage, "random-uuid"], text=True).strip()
    subprocess.run(
        [storage, "format", "--standalone", "--config", props, "--cluster-id", cid],
        check=True,
        stdout=subprocess.DEVNULL,
    )
    common = args.build.resolve()
    java = [
        "java",
        "-Xms32m",
        "-Xmx128m",
        "-XX:ActiveProcessorCount=1",
        "-cp",
        str(common / "java") + ":" + str(kafka / "libs/*"),
        "ShareReader",
    ]
    sizes = (1025,) if args.fragment else (1024,) if args.tail else SIZES
    warm = 0 if args.fragment else 4
    if args.fragment:
        names = ["fragment"]
    elif args.pin:
        names = ["published", "control1", "control2", "control3"]
    elif args.smoke:
        names = ["candidate", "java"]
    else:
        names = ["published", "before", "candidate", "java"]
    paths = {
        name: common / "bin" / ("published" if args.pin else name)
        for name in names
        if name != "java"
    }
    stamp, cursor = int(time.time() * 1000), 0
    topic = "pl-share-confirmed"
    groups = {name: "pl-share-" + name for name in names}
    if args.tail:
        groups = {
            name: f"pl-share-slot-{(index + args.shift * 2) % len(names)}"
            for index, name in enumerate(names)
        }
    metadata = dict(
        apache="4.4.0",
        cluster_id=cid,
        mode=(
            "fragment"
            if args.fragment
            else "pin" if args.pin else "smoke" if args.smoke else "comparison"
        ),
        rounds=args.rounds,
        shift=args.shift,
        sizes=sizes,
        warm_rounds=warm,
        names=names,
        stamp=stamp,
        client_cpu=args.client_cpu,
        broker_cpu=args.broker_cpu,
        group_ids=groups,
        driver_sha256={k: digest(p) for k, p in paths.items()},
        java_class_sha256=digest(common / "java/ShareReader.class"),
        jar_sha256=digest(kafka / "libs/kafka-clients-4.4.0.jar"),
        python_library=version()[0],
        native_library=libversion()[0],
    )
    store(out / "run.json", metadata)
    with contextlib.ExitStack() as cluster:

        def start_broker(log):
            proc = cluster.enter_context(
                server(
                    [kafka / "bin/kafka-server-start.sh", props],
                    out / log,
                    args.broker_cpu,
                )
            )
            wait_ready(addr, proc)

        start_broker("apache.log")
        features = subprocess.check_output(
            [kafka / "bin/kafka-features.sh", "--bootstrap-server", addr, "describe"],
            text=True,
            timeout=45,
        )
        (out / "features.txt").write_text(features)
        admin = AdminClient({"bootstrap.servers": addr, "log_level": 0})
        admin.create_topics([NewTopic(topic, 1, 1)], request_timeout=15)[topic].result()
        writer = Producer(
            {
                "bootstrap.servers": addr,
                "log_level": 0,
                "acks": "all",
                "enable.idempotence": True,
                "linger.ms": 0,
                "compression.type": "none",
                "batch.num.messages": 1024,
            }
        )
        inspector = Consumer(
            {
                "bootstrap.servers": addr,
                "log_level": 0,
                "group.id": "pl-independent-watermark",
                "enable.auto.commit": False,
            }
        )
        tp = TopicPartition(topic, 0)
        state = {
            "before": inspector.get_watermark_offsets(tp, timeout=10),
            "verified_receipts": 0,
        }
        assert state["before"] == (0, 0)
        try:
            for name in names:
                subprocess.run(
                    [*java, addr, groups[name], topic, "setup"],
                    check=True,
                    timeout=30,
                    stdout=subprocess.DEVNULL,
                )
            with contextlib.ExitStack() as stack, (out / "windows.jsonl").open(
                "w", buffering=1
            ) as rows:
                order = names[::-1] if args.shift % 2 else names
                workers = {
                    name: stack.enter_context(
                        reader(
                            ([paths[name]] if name != "java" else java)
                            + [addr, groups[name], topic, str(stamp)],
                            out / (name + ".log"),
                            args.client_cpu,
                        )
                    )
                    for name in order
                }
                for repeat in range(-warm, args.rounds):
                    for step in range(len(sizes)):
                        count = sizes[(step + repeat + args.shift) % len(sizes)]
                        seed(writer, topic, cursor, count, stamp)
                        state["verified_receipts"] += count
                        if len(names) == 4:
                            indices = ORDER[(repeat + step + args.shift) % 4]
                        else:
                            indices = tuple(range(len(names)))[
                                :: 1 if (repeat + step + args.shift) % 2 == 0 else -1
                            ]
                        for position, index in enumerate(indices):
                            name = names[index]
                            response = {
                                "peer": name,
                                "repeat": repeat,
                                "position": position,
                                "start": cursor,
                                "count": count,
                            }
                            try:
                                active = workers[name]
                                active.stdin.write(f"{cursor} {count}\n")
                                active.stdin.flush()
                                fields = line(active).split()
                                assert len(fields) == 5 and fields[0] == "OK", fields
                                verified, batches, ack_ns, overall_ns = map(
                                    int, fields[1:]
                                )
                                assert (
                                    verified == count
                                    and 0 < batches <= count
                                    and 0 < ack_ns <= overall_ns
                                )
                                response.update(
                                    verified=verified,
                                    batches=batches,
                                    confirmed_ack_ns=ack_ns,
                                    poll_verify_ack_ns=overall_ns,
                                    ok=True,
                                )
                            except Exception as exc:
                                response.update(ok=False, error=str(exc))
                                raise
                            finally:
                                rows.write(json.dumps(response) + "\n")
                        cursor += count
            state["after"] = inspector.get_watermark_offsets(tp, timeout=10)
            assert state["after"] == (0, cursor)
            cluster.close()
            start_broker("apache-restart.log")
            inspector.close()
            inspector = Consumer(
                {
                    "bootstrap.servers": addr,
                    "log_level": 0,
                    "group.id": "pl-recovered-watermark",
                    "enable.auto.commit": False,
                }
            )
            state["recovered"] = recovered_watermarks(inspector, tp)
            assert state["recovered"] == (0, cursor)
            seed(writer, topic, cursor, 1, stamp)
            # An independent Java application rejoins each group after restart. The first
            # available record must be the fence, and the old history must be terminal.
            state["fence_offset"] = cursor
            state["groups"] = {}
            for name in names:
                with reader(
                    [*java, addr, groups[name], topic, str(stamp)],
                    out / (name + "-fence.log"),
                    args.client_cpu,
                ) as probe:
                    probe.stdin.write(f"{cursor} 1\n")
                    probe.stdin.flush()
                    fields = line(probe).split()
                    assert fields[:3] == ["OK", "1", "1"], fields
                value = int(
                    subprocess.check_output(
                        [*java, addr, groups[name], topic, "offset"],
                        text=True,
                        timeout=30,
                    ).strip()
                )
                state["groups"][name] = value
                assert cursor <= value <= cursor + 1, (name, value, cursor)
            state["after_fence"] = inspector.get_watermark_offsets(tp, timeout=10)
            assert state["after_fence"] == (0, cursor + 1)
        finally:
            store(out / "verification.json", state)
            inspector.close()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    for key in ("kafka", "build", "out"):
        parser.add_argument("--" + key, type=Path, required=True)
    parser.add_argument("--rounds", type=int, default=48)
    parser.add_argument("--shift", type=int, default=0)
    parser.add_argument("--client-cpu", type=int, default=4)
    parser.add_argument("--broker-cpu", default="2,3")
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--pin", action="store_true")
    mode.add_argument("--smoke", action="store_true")
    mode.add_argument(
        "--fragment",
        action="store_true",
        help="verify alternating first deliveries and reacquisitions",
    )
    mode.add_argument(
        "--tail",
        action="store_true",
        help="repeat only 1024-record windows and rotate group identities across phases",
    )
    run(parser.parse_args())
