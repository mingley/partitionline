"""Exercise repair, rejection and acknowledged writes across process death on private RF1 copies."""
import argparse
import hashlib
import os
from pathlib import Path
import shutil
import struct
import sys
import tempfile

from confluent_kafka import Producer

from prepare import EVIDENCE, HISTORIES, broker, free_ports, save, wait_ready
sys.path.insert(0, str(EVIDENCE / "capped-consumer-20261204"))
from wire import study


def crc32c(data):
    value = 0xffffffff
    for byte in data:
        value ^= byte
        for _ in range(8):
            value = (value >> 1) ^ (0x82f63b78 if value & 1 else 0)
    return value ^ 0xffffffff


def last_entry(data):
    at = 24
    last = None
    while at < len(data):
        if data[at:at + 8] != b"PLENTRY1":
            raise ValueError("invalid source entry")
        last = at
        at += 32 + struct.unpack_from(">I", data, at + 8)[0]
    if at != len(data) or last is None:
        raise ValueError("incomplete source journal")
    return last


def check_all(build, kafka, work, address, process, counts):
    cmd = ["java", "-Xms96m", "-Xmx128m", "-cp", f"{build}/java:{kafka}/libs/*", "Readback", address]
    reader = study["Reader"](cmd, work / "java.log")
    try:
        scans = {}
        for batch, count in counts.items():
            row = study["scan"](reader, process.pid, f"catchup-b{batch}", 1_048_576,
                                count=count, limit=256, lifecycle_timeout=20)
            if row["outcome"] != "verified":
                raise ValueError(f"post-recovery Java scan failed: {row['outcome']}")
            scans[batch] = row["records"]
        return scans
    finally:
        reader.stop(False)
        reader.log.close()


def run(args):
    root = args.output.resolve()
    root.mkdir(parents=True, exist_ok=False)
    os.sched_setaffinity(0, {args.client_cpu})
    os.environ["TOKIO_WORKER_THREADS"] = "1"
    source = args.results.resolve() / "rf1-data"
    # Both input histories are matched by the batch's declared record count.
    journal, = [p for p in (source / "partitions").glob("*.journal")
                if struct.unpack_from(">i", p.read_bytes(), 24 + 32 + 57)[0] == 1]
    raw = journal.read_bytes()
    last = last_entry(raw)
    if struct.unpack_from(">I", raw, last + 24)[0] != crc32c(raw[last + 32:]):
        raise ValueError("source journal checksum mismatch")
    results = {}
    for control in ("torn_final_header", "damaged_payload", "wrong_base_and_torn_tail", "acknowledged_process_kill"):
        dest = root / control
        dest.mkdir()
        with tempfile.TemporaryDirectory(dir=dest) as temp:
            data = Path(temp) / "data"
            shutil.copytree(source, data)
            path = data / journal.relative_to(source)
            expected = bytearray(raw)
            if control == "damaged_payload":
                expected[-1] ^= 1
            if control == "wrong_base_and_torn_tail":
                base, = struct.unpack_from(">q", expected, last + 32)
                struct.pack_into(">q", expected, last + 32, base + 1)
                struct.pack_into(">I", expected, last + 24, crc32c(expected[last + 32:]))
                struct.pack_into(">I", expected, last + 28, crc32c(expected[last:last + 28]))
            if control != "acknowledged_process_kill":
                tail = b"PLEN" if control != "damaged_payload" else b""
                path.write_bytes(expected + tail)
            addr = f"127.0.0.1:{free_ports()[0]}"
            def start(name):
                return broker(args.operator.resolve(), data, addr, args.broker_cpu, dest / name)
            counts = HISTORIES.copy()
            with start("first.log") as proc:
                if control in ("damaged_payload", "wrong_base_and_torn_tail"):
                    code = proc.wait(timeout=15)
                    message = (dest / "first.log").read_text()
                    expected_error = "PayloadChecksum" if control == "damaged_payload" else "CorruptPayload"
                    if code == 0 or expected_error not in message or path.read_bytes() != expected:
                        raise ValueError(f"rejection or preserved bytes disagree: {message}")
                    result = {"exit_code": code, "error": expected_error, "complete_file_sha256": hashlib.sha256(expected).hexdigest()}
                elif control == "torn_final_header":
                    wait_ready(addr, proc)
                    scans = check_all(args.build.resolve(), args.kafka.resolve(), dest, addr, proc, counts)
                    if path.read_bytes() != raw:
                        raise ValueError("repair altered acknowledged bytes")
                    result = {"removed_tail_bytes": 4, "java_verified": scans,
                              "complete_file_sha256": hashlib.sha256(raw).hexdigest()}
                else:
                    wait_ready(addr, proc)
                    producer = Producer({"bootstrap.servers": addr, "acks": 1, "enable.idempotence": False,
                                         "retries": 0, "max.in.flight.requests.per.connection": 1,
                                         "compression.type": "none", "linger.ms": 0})
                    receipts = {}
                    def receipt(error, msg):
                        count = HISTORIES[int(msg.topic().rsplit("b", 1)[1])]
                        if error or msg.partition() != 0 or msg.offset() != count or msg.value() != str(count).encode():
                            raise ValueError("bad fence receipt")
                        receipts[msg.topic()] = count
                    for batch, count in counts.items():
                        producer.produce(f"catchup-b{batch}", value=str(count).encode(), partition=0, on_delivery=receipt)
                    if producer.flush(15) or len(receipts) != len(counts):
                        raise ValueError("missing acknowledged fence")
                    proc.kill()
                    if proc.wait(timeout=5) != -9:
                        raise ValueError("the broker did not exit on SIGKILL")
                    del producer
            if control == "acknowledged_process_kill":
                with start("restart.log") as recovered:
                    wait_ready(addr, recovered)
                    scans = check_all(args.build.resolve(), args.kafka.resolve(), dest, addr, recovered,
                                      {batch: count + 1 for batch, count in counts.items()})
                result = {"terminated_by": "SIGKILL", "confirmed_fence_offsets": receipts, "java_verified": scans}
            results[control] = result
    save(root / "checks.json", results)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("kafka", "operator", "build", "results", "output"):
        parser.add_argument("--" + name, type=Path, required=True)
    parser.add_argument("--broker-cpu", type=int, required=True)
    parser.add_argument("--client-cpu", type=int, required=True)
    args = parser.parse_args()
    if not __debug__ or args.broker_cpu == args.client_cpu or not {args.broker_cpu, args.client_cpu} <= os.sched_getaffinity(0):
        parser.error("enable assertions and select two available CPUs")
    run(args)
