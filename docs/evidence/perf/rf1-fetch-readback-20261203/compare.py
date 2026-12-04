"""Reproduce the original Java study, then run balanced reads of identical saved RF1 logs."""

import argparse
import contextlib
import hashlib
import importlib.util
import json
import os
import shutil
import socket
import subprocess
import sys
import time
from pathlib import Path

from confluent_kafka import Consumer, TopicPartition, version, libversion
from fetch_v6 import scan
import multipart

HERE = Path(__file__).resolve().parent
ORIGINAL = HERE.parent / "fixed-java-rf1-20261203" / "run.py"
CONFIG = HERE.parent / "rf1-client-broker-20261203" / "server.properties"
spec = importlib.util.spec_from_file_location("original", ORIGINAL)
original = importlib.util.module_from_spec(spec)
spec.loader.exec_module(original)


def save(path, data):
    path.write_text(json.dumps(data, indent=2) + "\n")


def free_ports():
    with contextlib.ExitStack() as stack:
        sockets = [stack.enter_context(socket.socket()) for _ in range(5)]
        for sock in sockets:
            sock.bind(("127.0.0.1", 0))
        return [sock.getsockname()[1] for sock in sockets]


@contextlib.contextmanager
def server(command, log, cpu):
    with log.open("w") as output:
        proc = subprocess.Popen(["taskset", "-c", str(cpu), *command], stdout=output, stderr=output)
        try:
            yield proc
        finally:
            if proc.poll() is None:
                proc.terminate()
            try:
                proc.wait(timeout=30)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait()


def wait_ready(address, process):
    for _ in range(250):
        if process.poll() is not None:
            raise RuntimeError(f"server exited {process.returncode} before opening {address}")
        try:
            host, port = address.split(":")
            with socket.create_connection((host, int(port)), timeout=.2):
                return
        except OSError:
            time.sleep(.05)
    raise TimeoutError(f"{address} did not open")


def broker(binary, data, address, cpu, log):
    return server([binary, "serve", "--data", data, "--listen", address, "--advertise-host",
                   "127.0.0.1", "--cluster", "scan-study"], log, cpu)


def io_counts(process):
    # Linux counts all read-like calls, including sockets. This is a process delta.
    data = Path(f"/proc/{process.pid}/io").read_text()
    return {key: int(value) for key, value in (line.split(": ") for line in data.splitlines())}


def compare(args):
    work = args.output.resolve()
    work.mkdir(parents=True, exist_ok=False)
    distro = args.kafka_dist.resolve()
    paths = {name: getattr(args, name).resolve() for name in ("base", "nodelay", "candidate")}
    binary_hashes = {name: hashlib.sha256(p.read_bytes()).hexdigest() for name, p in paths.items()}
    if len(set(binary_hashes.values())) != len(paths):
        raise ValueError("the three operator builds must be distinct")
    save(work / "binaries.json", binary_hashes)
    wide = args.profile == "multipart"
    expected = multipart.values() if wide else None
    ports = free_ports()
    peers = ["apache", "base", "nodelay", "candidate"]
    addresses = {name: f"127.0.0.1:{port}" for name, port in zip(peers, ports)}
    cfg = CONFIG.read_text().replace("28932", str(ports[0])).replace("28933", str(ports[4]))
    (work / "server.properties").write_text(cfg.replace("./apache-data", str(work / "apache-data")))
    os.environ.update(KAFKA_HEAP_OPTS="-Xms192m -Xmx256m", TOKIO_WORKER_THREADS="1")
    os.sched_setaffinity(0, {args.client_cpu})
    storage = distro / "bin/kafka-storage.sh"
    cluster = subprocess.check_output([storage, "random-uuid"], text=True).strip()
    subprocess.run([storage, "format", "--standalone", "--config", work / "server.properties",
                    "--cluster-id", cluster], check=True, stdout=subprocess.DEVNULL)
    processes = {}
    with contextlib.ExitStack() as stack:
        processes["apache"] = stack.enter_context(server(
            [distro / "bin/kafka-server-start.sh", work / "server.properties"],
            work / "apache.log", args.broker_cpu))
        subprocess.run([distro / "bin/kafka-topics.sh", "--bootstrap-server", addresses["apache"],
                        "--list"], check=True, timeout=45, stdout=subprocess.DEVNULL)
        seed = work / "seed"
        with broker(paths["candidate"], seed, addresses["candidate"], args.broker_cpu,
                    work / "candidate-seed.log") as active:
            wait_ready(addresses["candidate"], active)
            if wide:
                receipts = {peer: multipart.populate(addresses[peer], expected) for peer in ("apache", "candidate")}
                save(work / "receipts.json", receipts)
            else:
                command = [sys.executable, ORIGINAL, distro, addresses["apache"], addresses["candidate"]]
                # Keep the original pilot, pair ordering, Java command, verifier and scan clock.
                for stage, flags in [("pilot", ["--pilot", "--count", "300", "--warmup", "50"]), ("paired", [])]:
                    subprocess.run([*command, work / stage, "--apache-pid", str(processes["apache"].pid),
                                    "--rf1-pid", str(active.pid), *flags], check=True)
        for name, path in paths.items():
            data = work / (name + "-data")
            shutil.copytree(seed, data)
            processes[name] = stack.enter_context(broker(path, data, addresses[name], args.broker_cpu,
                                                        work / (name + ".log")))
            wait_ready(addresses[name], processes[name])

        # Each broker occupies each order position equally. Warm all four histories first.
        orders = [(0, 1, 3, 2), (1, 2, 0, 3), (2, 3, 1, 0), (3, 0, 2, 1)]
        rows = []
        digests = {}
        for repeat in range(-4, args.blocks * 4):
            # Shift the topic independently of the order across four-round blocks.
            topic_id = (repeat + repeat // 4) % 4 + 1
            for n in orders[repeat % 4]:
                peer = peers[n]
                addr = addresses[peer]
                if wide:
                    pages = [65536, 1048576]
                    if repeat % 2:
                        pages.reverse()
                    for page in pages:
                        before = io_counts(processes[peer])
                        trial = multipart.readback(addr, page, expected)
                        after = io_counts(processes[peer])
                        rows.append({"repeat": repeat, "peer": peer, "partition_page_bytes": page, **trial,
                                     "process_read_calls": after["syscr"] - before["syscr"],
                                     "process_write_calls": after["syscw"] - before["syscw"]})
                    continue
                name = "apache" if peer == "apache" else "rf1"
                topic = f"pl-java-perf-paired-{topic_id}-{name}"
                counts = io_counts(processes[peer])
                delivered = original.readback(addr, topic, 4500)
                after = io_counts(processes[peer])
                row = {"repeat": repeat, "peer": peer, "topic": topic, **delivered,
                       "process_read_calls": after["syscr"] - counts["syscr"],
                       "process_write_calls": after["syscw"] - counts["syscw"], "wire": {}}
                for page in (8192, 1048576):
                    wire = scan(addr, topic, 4500, page)
                    key = (name, topic)
                    if key in digests:
                        assert wire["batch_sha256"] == digests[key]
                    digests[key] = wire["batch_sha256"]
                    row["wire"][str(page)] = wire
                rows.append(row)
            save(work / "scans.json", rows)
        if wide:
            return
        # Independently time just the same Python byte/offset checks over
        # native message objects already delivered by librdkafka.
        consumer = Consumer({"bootstrap.servers": addresses["candidate"], "group.id": "verifier-control",
                             "enable.auto.commit": False})
        try:
            consumer.assign([TopicPartition("pl-java-perf-paired-1-rf1", 0, 0)])
            messages = []
            while len(messages) < 4500:
                part = consumer.consume(min(256, 4500 - len(messages)), timeout=5)
                if not part:
                    raise TimeoutError("reader control did not fill")
                messages.extend(part)
            checks = []
            for _ in range(33):
                seen = 0
                start = time.monotonic_ns()
                for message in messages:
                    assert not message.error(), message.error()
                    assert message.offset() == seen and message.value() == str(seen).encode()
                    seen += 1
                checks.append(time.monotonic_ns() - start)
        finally:
            consumer.close()
        save(work / "verifier.json", {"records": 4500, "ns": checks, "warmups": 1,
             "binding": version()[0], "librdkafka": libversion()[0]})


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("validation requires python assertions")
    p = argparse.ArgumentParser(description=__doc__)
    for key in ("kafka_dist", "base", "nodelay", "candidate", "output"):
        p.add_argument(key, type=Path)
    p.add_argument("--broker-cpu", type=int, required=True)
    p.add_argument("--client-cpu", type=int, required=True)
    p.add_argument("--blocks", type=int, default=8)
    p.add_argument("--profile", choices=["short", "multipart"], default="short")
    args = p.parse_args()
    if args.blocks < 1 or args.broker_cpu == args.client_cpu:
        p.error("choose at least one block and two distinct CPUs")
    compare(args)
