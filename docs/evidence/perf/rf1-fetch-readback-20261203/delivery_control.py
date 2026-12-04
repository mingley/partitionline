"""Time librdkafka delivery and Python verification after the first record, with the test broker stopped."""

import argparse
import os
import shutil
import signal
import time
from pathlib import Path

from confluent_kafka import Consumer, TopicPartition
from compare import broker, free_ports, save, wait_ready


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("operator", type=Path)
    p.add_argument("seed", type=Path)
    p.add_argument("output", type=Path)
    p.add_argument("--broker-cpu", type=int, required=True)
    p.add_argument("--client-cpu", type=int, required=True)
    args = p.parse_args()
    work = args.output
    work.mkdir(parents=True, exist_ok=False)
    shutil.copytree(args.seed, work / "data")
    os.environ["TOKIO_WORKER_THREADS"] = "1"
    os.sched_setaffinity(0, {args.client_cpu})
    address = f"127.0.0.1:{free_ports()[0]}"
    rows = []
    # This context owns the disposable test process. Wait for its actual stop
    # before timing, then always resume it before teardown.
    with broker(args.operator.resolve(), work / "data", address, args.broker_cpu, work / "operator.log") as proc:
        wait_ready(address, proc)
        for repeat in range(-1, 32):
            topic = f"pl-java-perf-paired-{repeat % 4 + 1}-rf1"
            reader = Consumer({"bootstrap.servers": address, "group.id": "delivery-control",
                               "enable.auto.commit": False, "fetch.wait.max.ms": 10,
                               "fetch.min.bytes": 1, "max.partition.fetch.bytes": 1048576})
            try:
                tp = TopicPartition(topic, 0, 0)
                assert reader.get_watermark_offsets(tp, timeout=5) == (0, 4500)
                reader.assign([tp])
                first = reader.consume(1, timeout=5)
                assert len(first) == 1 and not first[0].error()
                assert first[0].offset() == 0 and first[0].value() == b"0"
                os.kill(proc.pid, signal.SIGSTOP)
                try:
                    pid, status = os.waitpid(proc.pid, os.WUNTRACED)
                    assert pid == proc.pid and os.WIFSTOPPED(status)
                    seen = 1
                    start = time.monotonic_ns()
                    while seen < 4500:
                        batch = reader.consume(min(256, 4500 - seen), timeout=1)
                        if not batch:
                            raise TimeoutError(f"response unavailable with broker stopped at {seen}")
                        for message in batch:
                            assert not message.error(), message.error()
                            assert message.offset() == seen and message.value() == str(seen).encode()
                            seen += 1
                    elapsed = time.monotonic_ns() - start
                finally:
                    os.kill(proc.pid, signal.SIGCONT)
                rows.append({"repeat": repeat, "topic": topic, "records": seen - 1, "drain_ns": elapsed})
            finally:
                reader.close()
        save(work / "trials.json", rows)


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("validation requires assertions")
    main()
