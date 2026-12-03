"""Compare two prepared RF1 brokers with the same Kafka performance tool and reader."""

import argparse
import json
import os
import subprocess
import time
from pathlib import Path

from confluent_kafka import Consumer, TopicPartition, libversion
from confluent_kafka.admin import AdminClient, NewTopic


def readback(address, topic, count):
    reader = Consumer({"bootstrap.servers": address, "group.id": "pl-perf-readback",
                       "enable.auto.commit": False, "fetch.wait.max.ms": 10,
                       "fetch.min.bytes": 1, "max.partition.fetch.bytes": 1048576})
    try:
        part = TopicPartition(topic, 0, 0)
        assert reader.get_watermark_offsets(part, timeout=10) == (0, count)
        started = time.monotonic_ns()
        reader.assign([part])
        seen = 0
        first_batch_ns = None
        while seen < count:
            messages = reader.consume(min(256, count - seen), timeout=5)
            if not messages:
                raise TimeoutError(f"readback stopped at {seen}/{count}")
            if first_batch_ns is None:
                first_batch_ns = time.monotonic_ns() - started
            for message in messages:
                assert not message.error(), message.error()
                assert message.offset() == seen and message.value() == str(seen).encode(), (message.offset(), message.value(), seen)
                seen += 1
        return {"records": seen, "scan_ns": time.monotonic_ns() - started,
                "first_batch_ns": first_batch_ns}
    finally:
        reader.close()


def process_usage(pid):
    fields = Path(f"/proc/{pid}/stat").read_text().rsplit(")", 1)[1].split()
    ticks = int(fields[11]) + int(fields[12])
    status = Path(f"/proc/{pid}/status").read_text().splitlines()
    rss_kib = int(next(line for line in status if line.startswith("VmRSS:")).split()[1])
    return ticks, rss_kib


def main():
    if not __debug__:
        raise RuntimeError("Run without python -O so every offset and value is checked")
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("kafka_dist", type=Path)
    parser.add_argument("apache")
    parser.add_argument("rf1")
    parser.add_argument("output", type=Path)
    parser.add_argument("--apache-pid", type=int)
    parser.add_argument("--rf1-pid", type=int)
    parser.add_argument("--count", type=int, default=4500)
    parser.add_argument("--warmup", type=int, default=500)
    parser.add_argument("--pilot", action="store_true")
    args = parser.parse_args()
    args.output.mkdir(parents=True, exist_ok=False)
    rows = []
    pairs = [["apache", "rf1"], ["rf1", "apache"], ["rf1", "apache"], ["apache", "rf1"]]
    for repeat, pair in enumerate(pairs[:1] if args.pilot else pairs, start=1):
        for peer in pair:
            address = getattr(args, peer)
            topic = f"pl-java-perf-{args.output.name}-{repeat}-{peer}"
            admin = AdminClient({"bootstrap.servers": address})
            admin.create_topics([NewTopic(topic, 1, 1)], request_timeout=10)[topic].result(12)
            del admin
            command = [str(args.kafka_dist / "bin/kafka-producer-perf-test.sh"),
                       "--bootstrap-server", address, "--topic", topic,
                       "--num-records", str(args.count), "--warmup-records", str(args.warmup),
                       "--throughput", "1000", "--payload-monotonic", "--reporting-interval", "60000",
                       "--command-property", "acks=1", "enable.idempotence=false", "batch.size=0",
                       "linger.ms=0", "compression.type=none", "max.in.flight.requests.per.connection=1",
                       "retries=0", "delivery.timeout.ms=30000"]
            pid = args.apache_pid if peer == "apache" else args.rf1_pid
            before = process_usage(pid) if pid else None
            start = time.monotonic()
            result = subprocess.run(command, text=True, capture_output=True, timeout=75)
            seconds = time.monotonic() - start
            after = process_usage(pid) if pid else None
            (args.output / f"{repeat}-{peer}.log").write_text(result.stdout + result.stderr)
            if result.returncode:
                raise RuntimeError(f"Java producer failed for {topic}; see its log")
            history = readback(address, topic, args.count)
            usage = {}
            if before and after:
                usage = {"broker_produce_cpu_s": (after[0] - before[0]) / os.sysconf("SC_CLK_TCK"),
                         "broker_rss_after_produce_kib": after[1]}
            rows.append({"repeat": repeat, "peer": peer, "tool_output": result.stdout.splitlines(),
                         "producer_process_s": round(seconds, 3), **usage,
                         "librdkafka": libversion()[0], **history})
            (args.output / "trials.json").write_text(json.dumps(rows, indent=2) + "\n")


if __name__ == "__main__":
    main()
