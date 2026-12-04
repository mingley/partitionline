"""Check open, aborted and committed Kafka records on one Apache 4.4.0 partition."""

import argparse
import contextlib
import hashlib
import json
import runpy
import select
import subprocess
import time
from pathlib import Path
from confluent_kafka import Consumer, IsolationLevel, KafkaError, Producer, TopicPartition, libversion
from confluent_kafka.admin import AdminClient, NewTopic, OffsetSpec

TOPIC = "partitionline-committed-window"
MODES = ("read_committed", "read_uncommitted")


def sha(path):
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def write_batch(producer, labels):
    delivered = []
    errors = []

    def ack(error, message):
        if error or message.partition() != 0:
            errors.append(str(error or message.partition()))
        else:
            delivered.append((message.offset(), message.value().decode()))

    for label in labels:
        producer.produce(TOPIC, partition=0, value=label.encode(), on_delivery=ack)
    if producer.flush(15) or errors or [v for _, v in delivered] != labels:
        raise ValueError((errors, delivered, labels))
    return delivered


def wait_for_marker(admin, expected_end):
    # EndTxn can acknowledge before the partition appends its control batch.
    partition = TopicPartition(TOPIC, 0)
    deadline = time.monotonic() + 15
    while time.monotonic() < deadline:
        future = admin.list_offsets(
            {partition: OffsetSpec.latest()},
            isolation_level=IsolationLevel.READ_COMMITTED,
            request_timeout=5,
        )[partition]
        observed = future.result(6).offset
        if observed == expected_end:
            return
        if observed > expected_end:
            raise ValueError((observed, expected_end))
        time.sleep(0.025)
    raise TimeoutError(f"partition did not make marker at {expected_end - 1} stable")


def read_line(process, timeout=20):
    if not select.select([process.stdout], [], [], timeout)[0]:
        raise TimeoutError("Rust reader exceeded its stage deadline")
    line = process.stdout.readline().strip()
    if not line:
        raise RuntimeError(f"Rust reader exited {process.poll()}")
    return line


def close_reader(process):
    try:
        process.stdin.close()
        process.wait(timeout=8)
    except (BrokenPipeError, subprocess.TimeoutExpired):
        process.kill()
        process.wait()
    finally:
        process.stdout.close()


def librdkafka_snapshot(addr, mode, end, expected):
    reader = Consumer(
        {
            "bootstrap.servers": addr,
            "group.id": "pl-committed-window",
            "isolation.level": mode,
            "enable.auto.commit": False,
            "enable.partition.eof": True,
            "fetch.wait.max.ms": 20,
        }
    )
    received = []
    try:
        tp = TopicPartition(TOPIC, 0, 0)
        watermarks = reader.get_watermark_offsets(tp, timeout=10)
        reader.assign([tp])
        deadline = time.monotonic() + 15
        while time.monotonic() < deadline:
            msg = reader.poll(0.5)
            if msg is None:
                continue
            if msg.error():
                if msg.error().code() != KafkaError._PARTITION_EOF:
                    raise RuntimeError(msg.error())
                if msg.offset() == end:
                    if received != expected:
                        raise ValueError((mode, received, expected))
                    return {"visible_end": end, "records": received, "watermarks": watermarks}
                continue
            if msg.partition() != 0:
                raise ValueError(msg.partition())
            received.append((msg.offset(), msg.value().decode()))
        raise TimeoutError((mode, end, received))
    finally:
        reader.close()


def run(args):
    source = runpy.run_path("docs/evidence/perf/consumer-drain-20261204/measure.py")
    load = source["single"]["verify_stopped"](args.results)
    if json.loads(json.dumps(load)) != json.loads((args.results / "layout.json").read_text()):
        raise ValueError("unexpected stopped history")
    result = {
        "librdkafka": libversion()[0],
        "rust_reader_sha256": sha(args.reader),
        "java_class_sha256": sha(args.java / "TransactionWindow.class"),
        "kafka_clients_sha256": sha(args.kafka / "libs/kafka-clients-4.4.0.jar"),
        "phases": [],
    }
    with source["serve_copies"](args) as (addrs, _), contextlib.ExitStack() as stack:
        addr = addrs["apache"]
        admin = AdminClient({"bootstrap.servers": addr})
        admin.create_topics([NewTopic(TOPIC, 1, 1)])[TOPIC].result(20)
        cfg = {"bootstrap.servers": addr, "acks": "all", "enable.idempotence": True, "linger.ms": 5}
        plain = Producer(cfg)
        txn = Producer(
            dict(cfg, **{"transactional.id": "pl-visibility-window", "transaction.timeout.ms": 120000})
        )
        txn.init_transactions(30)
        start = write_batch(plain, [f"before-{i}" for i in range(6)])
        txn.begin_transaction()
        aborted = write_batch(txn, ["abort-A", "abort-B"])
        after_open = write_batch(plain, ["after-open"])
        open_all = start + aborted + after_open
        assert [o for o, _ in open_all] == list(range(9))
        result["api_versions"] = runpy.run_path("docs/evidence/client/apache-4.4.0-20261203/smoke.py")[
            "api_versions"
        ](addr)
        rust = {}
        for level in MODES:
            log = stack.enter_context((args.output / (level + "-rust.log")).open("w"))
            proc = subprocess.Popen(
                [args.reader, addr, TOPIC, level],
                stdin=subprocess.PIPE,
                stdout=subprocess.PIPE,
                stderr=log,
                text=True,
            )
            stack.callback(close_reader, proc)
            if read_line(proc) != "READY":
                raise ValueError("unexpected Rust startup")
            rust[level] = proc

        def phase(name, windows):
            for level, (end, full, added) in windows.items():
                proc = rust[level]
                fields = lambda items: [f"{o}={v}" for o, v in items]
                proc.stdin.write(" ".join([str(end), *fields(added)]) + "\n")
                proc.stdin.flush()
                rust_receipt = json.loads(read_line(proc))
                assert (
                    rust_receipt["end"],
                    rust_receipt["verified"],
                    rust_receipt["buffered_bytes"],
                ) == (end, len(added), 0)
                java = subprocess.run(
                    [
                        "java",
                        "-Xms48m",
                        "-Xmx80m",
                        "-cp",
                        f"{args.java}:{args.kafka}/libs/*",
                        "TransactionWindow",
                        addr,
                        TOPIC,
                        level,
                        str(end),
                        *fields(full),
                    ],
                    capture_output=True,
                    text=True,
                    timeout=25,
                )
                if java.returncode:
                    raise RuntimeError(java.stderr[-1500:])
                java_receipt = json.loads(java.stdout)
                assert java_receipt == {"end": end, "verified": len(full)}
                c = librdkafka_snapshot(addr, level, end, full)
                result["phases"].append(
                    {
                        "name": name,
                        "isolation": level,
                        "expected": full,
                        "incremental": added,
                        "rust": rust_receipt,
                        "java": java_receipt,
                        "librdkafka": c,
                    }
                )
                print(name, level, "verified", len(full), flush=True)

        phase(
            "transaction_open",
            {"read_committed": (6, start, start), "read_uncommitted": (9, open_all, open_all)},
        )
        txn.abort_transaction(20)
        wait_for_marker(admin, 10)
        after_abort = write_batch(plain, ["after-abort"])
        txn.begin_transaction()
        committed = write_batch(txn, ["commit-A", "commit-B"])
        txn.commit_transaction(20)
        wait_for_marker(admin, 14)
        end = write_batch(plain, ["final"])
        later = after_abort + committed + end
        assert [o for o, _ in later] == [10, 11, 12, 14]
        phase(
            "aborted_then_committed",
            {
                "read_committed": (15, start + after_open + later, after_open + later),
                "read_uncommitted": (15, open_all + later, later),
            },
        )
        for proc in rust.values():
            proc.stdin.close()
            if proc.wait(timeout=10):
                raise ValueError("Rust reader failed to close")
    (args.output / "transaction-receipt.json").write_text(json.dumps(result, indent=2) + "\n")


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    for key in ("results", "output", "kafka", "operator", "reader", "java"):
        p.add_argument("--" + key, type=lambda arg: Path(arg).resolve(), required=True)
    for key in ("broker-cpu", "client-cpu"):
        p.add_argument("--" + key, type=int, required=True)
    if not __debug__:
        raise RuntimeError("verification requires Python assertions")
    run(p.parse_args())
