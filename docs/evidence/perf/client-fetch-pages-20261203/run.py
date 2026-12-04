"""Compare five real consumers on matched Apache and Partitionline single-node histories."""
import argparse
import collections
import contextlib
import gzip
import hashlib
import json
import os
from pathlib import Path
import platform
import select
import shutil
import subprocess
import sys
import time

from importlib.metadata import version
from confluent_kafka import Producer, libversion
from confluent_kafka.admin import AdminClient, NewTopic

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent / "rf1-fetch-readback-20261203"))
from batch_layout import count_batches, report as stored_batches
from compare import CONFIG, broker as serve_rf1, free_ports, server, wait_ready

CLIENTS = ["published", "before", "candidate", "java", "librdkafka"]
CASES = [(b, p) for p in (65_536, 1_048_576) for b in (1, 64)]
COUNT = 4500
POLL = 256


def save(path, data):
    path.write_text(json.dumps(data, indent=2) + "\n")


def populate(address):
    admin = AdminClient({"bootstrap.servers": address})
    expected = [str(n).encode() for n in range(COUNT)]
    receipts = {}
    for batch in (1, 64):
        topic = f"scan-b{batch}"
        admin.create_topics([NewTopic(topic, 1, 1)])[topic].result(15)
        producer = Producer({"bootstrap.servers": address, "acks": 1, "enable.idempotence": False,
                             "max.in.flight.requests.per.connection": 1, "retries": 0,
                             "batch.num.messages": batch, "batch.size": 131072, "linger.ms": 100,
                             "compression.type": "none"})
        delivered = 0

        def receipt(error, message):
            nonlocal delivered
            if (error is not None or message.partition() != 0 or message.offset() != delivered
                    or message.value() != expected[delivered]):
                raise ValueError(f"wrong producer receipt at {topic} offset {delivered}: {error}")
            delivered += 1

        for start in range(0, COUNT, batch):
            for value in expected[start:start + batch]:
                producer.produce(topic, value=value, partition=0, on_delivery=receipt)
            if batch > 1 and producer.flush(10):
                raise TimeoutError(f"batch {start} still pending for {topic}")
        if producer.flush(30) or delivered != COUNT:
            raise ValueError(f"only {delivered}/{COUNT} receipts for {topic}")
        receipts[topic] = {"verified": delivered, "first": 0, "last": delivered - 1}
    return receipts


def layout(data):
    result = {}
    for batch in (1, 64):
        topic = f"scan-b{batch}"
        counts = collections.Counter()
        digest = hashlib.sha256()
        log_bytes = 0
        for segment in sorted((data / f"{topic}-0").glob("*.log")):
            raw = segment.read_bytes()
            count_batches(raw, counts)
            digest.update(raw)
            log_bytes += len(raw)
        full, tail = divmod(COUNT, batch)
        expected = {batch: full}
        if tail:
            expected[tail] = expected.get(tail, 0) + 1
        if counts != expected:
            raise ValueError(f"{topic} expected {expected} stored batches, found {counts}")
        result[topic] = {"records_per_batch": dict(sorted(counts.items())), "log_sha256": digest.hexdigest(), "log_bytes": log_bytes}
    return result


def process_ticks(pid):
    # Includes watermarks, assignment, scan, validation and close. Tick resolution is coarser than the scan clock.
    fields = Path(f"/proc/{pid}/stat").read_text().rsplit(") ", 1)[1].split()
    return int(fields[11]) + int(fields[12])


class Reader:
    def __init__(self, command, log_path):
        self.command = command
        self.log_path = log_path
        self.log = log_path.open("w")
        self.process = self.start()

    def start(self):
        return subprocess.Popen(self.command, stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                                stderr=self.log, text=True, bufsize=1)

    def stop(self, interrupted):
        if interrupted and self.process.poll() is None:
            self.process.kill()
        try:
            self.process.stdin.close()
        except BrokenPipeError:
            pass
        try:
            code = self.process.wait(timeout=8)
        except subprocess.TimeoutExpired:
            self.process.kill()
            code = self.process.wait()
        self.process.stdout.close()
        return code

    def restart(self):
        self.stop(interrupted=True)
        self.process = self.start()


@contextlib.contextmanager
def workers(build, kafka, address, cpu, work):
    commands = {name: [build / "bin" / name] for name in CLIENTS if name != "java"}
    commands["java"] = ["java", "-Xms96m", "-Xmx128m", "-cp", f"{build}/java:{kafka}/libs/*", "Readback"]
    readers = {}
    try:
        for name in CLIENTS:
            readers[name] = Reader(["taskset", "-c", str(cpu), *commands[name], address], work / f"{name}.log")
        yield readers
    finally:
        codes = {}
        for name, reader in readers.items():
            codes[name] = reader.stop(interrupted=False)
            reader.log.close()
        if sys.exc_info()[0] is None and any(codes.values()):
            raise RuntimeError(f"worker exits: {codes}")


def scan(reader, broker_pid, topic, page, *, count=COUNT, limit=POLL, lifecycle_timeout=5):
    proc = reader.process
    log_at = reader.log_path.stat().st_size
    before = process_ticks(proc.pid), process_ticks(broker_pid)
    start = time.monotonic_ns()
    proc.stdin.write(f"{topic} {count} {page} {limit}\n")
    proc.stdin.flush()
    # Identical lifecycle watchdog includes watermarks and close in addition to the scan.
    # Keep every failed round at its original position. The next round uses a fresh process.
    if not select.select([proc.stdout], [], [], lifecycle_timeout)[0]:
        elapsed = time.monotonic_ns() - start
        reader.restart()
        return {"outcome": "lifecycle_timeout", "lifecycle_ns": elapsed, "verified_scans": 0}
    line = proc.stdout.readline()
    if not line:
        with reader.log_path.open() as log:
            log.seek(log_at)
            error = log.read()[-1024:]
        if "Error: Timeout" not in error and "TimeoutException" not in error and "timed out" not in error.lower():
            raise RuntimeError(f"reader PID {proc.pid} exited at {topic}: {error}")
        elapsed = time.monotonic_ns() - start
        reader.restart()
        return {"outcome": "client_timeout", "lifecycle_ns": elapsed, "verified_scans": 0, "detail": error.strip()}
    after = process_ticks(proc.pid), process_ticks(broker_pid)
    row = json.loads(line)
    if (row["records"] != count or sum(row["poll_records"]) != count
            or max(row["poll_records"]) > limit or min(row["poll_records"]) < 0
            or len(row["poll_ns"]) != len(row["poll_records"])
            or not 0 < row["first_ns"] <= row["scan_ns"] or not 0 <= row["assign_ns"] <= row["first_ns"]):
        raise ValueError(f"inconsistent reader result for {topic}")
    row.update(outcome="verified", verified_scans=1, lifecycle_ns=time.monotonic_ns() - start,
               client_lifecycle_cpu_ticks=after[0] - before[0], broker_lifecycle_cpu_ticks=after[1] - before[1])
    return row


def trace_connections(build, address, cpu, work):
    """Trace only the two Rust builds after timing. Count real TCP connects to this broker."""
    port = int(address.split(":")[1])
    results = {}
    for name in ("before", "candidate"):
        path = work / f"connect-{name}.log"
        program = ["taskset", "-c", str(cpu), "strace", "-f", "-qq", "-e", "trace=connect,shutdown",
                   "-o", str(path), str(build / "bin" / name), address]
        output = subprocess.run(program, input=f"scan-b1 {COUNT} 65536 {POLL}\n" * 32,
                                check=True, timeout=120, capture_output=True, text=True)
        scans = [json.loads(line) for line in output.stdout.splitlines()]
        if len(scans) != 32 or any(row["records"] != COUNT for row in scans):
            raise ValueError(f"incomplete traced history for {name}")
        attempts = [l for l in path.read_text().splitlines() if "connect(" in l and f"htons({port})" in l]
        if not attempts:
            raise ValueError(f"no traced connections to the broker for {name}")
        results[name] = {"connections_to_broker": len(attempts), "records_per_scan": COUNT,
                         "trace_scan_ns": [row["scan_ns"] for row in scans]}
    save(work / "connections.json", results)


def run(args):
    work, build, kafka = (p.resolve() for p in (args.output, args.build, args.kafka))
    work.mkdir(parents=True, exist_ok=False)
    if libversion()[0] != "2.16.0" or version("confluent-kafka") != "2.16.2":
        raise ValueError("use confluent-kafka 2.16.2 with librdkafka 2.16.0")
    if not {args.broker_cpu, args.client_cpu}.issubset(os.sched_getaffinity(0)):
        raise ValueError("choose available broker and client CPUs")
    ports = free_ports()
    addresses = {"apache": f"127.0.0.1:{ports[0]}", "rf1": f"127.0.0.1:{ports[2]}"}
    cfg = CONFIG.read_text().replace("28932", str(ports[0])).replace("28933", str(ports[1]))
    cfg = cfg.replace("./apache-data", str(work / "apache-data"))
    (work / "server.properties").write_text(cfg)
    os.environ.update(KAFKA_HEAP_OPTS="-Xms192m -Xmx256m", TOKIO_WORKER_THREADS="1")
    storage = kafka / "bin/kafka-storage.sh"
    cluster = subprocess.check_output([storage, "random-uuid"], text=True).strip()
    subprocess.run([storage, "format", "--standalone", "--config", work / "server.properties",
                    "--cluster-id", cluster], check=True, stdout=subprocess.DEVNULL)
    shutil.copy(build / "builds.json", work / "builds.json")
    cpuinfo = Path("/proc/cpuinfo").read_text().splitlines()
    save(work / "host.json", {"kernel": platform.release(), "machine": platform.machine(),
         "cpu_model": next(line.split(":", 1)[1].strip() for line in cpuinfo if line.startswith("model name")),
         "cpu_quota": Path("/sys/fs/cgroup/cpu.max").read_text().strip(), "clock_ticks_per_second": os.sysconf("SC_CLK_TCK"),
         "client_cpu": args.client_cpu, "broker_cpu": args.broker_cpu, "reader_processes": CLIENTS,
         "python_binding": version("confluent-kafka"), "librdkafka": libversion()[0], "rounds": args.rounds, "warmup_rounds": args.warmups, "lifecycle_timeout_seconds": 5})
    operator = args.operator.resolve()
    operator_hash = hashlib.sha256(operator.read_bytes()).hexdigest()
    save(work / "operator.json", {"reference_source": "ac90a1b9855874161caa7ac977234a8ab1863f7d",
         "binary_sha256": operator_hash, "matches_previous_installed_binary":
         operator_hash == "c51183f8e7985a829a9d4d897b2fc47acab727dc9c4fdcfa289b7fa0f97503df"})
    with contextlib.ExitStack() as servers:
        apache = servers.enter_context(server([kafka / "bin/kafka-server-start.sh", work / "server.properties"],
                                              work / "apache.log", args.broker_cpu))
        subprocess.run([kafka / "bin/kafka-topics.sh", "--bootstrap-server", addresses["apache"], "--list"],
                       check=True, timeout=45, stdout=subprocess.DEVNULL)
        rf1 = servers.enter_context(serve_rf1(operator, work / "rf1-data", addresses["rf1"], args.broker_cpu, work / "rf1.log"))
        wait_ready(addresses["rf1"], rf1)
        brokers = {"apache": apache, "rf1": rf1}
        save(work / "receipts.json", {peer: populate(addresses[peer]) for peer in brokers})
        with contextlib.ExitStack() as clients, (work / "scans.jsonl.gz").open("xb") as raw:
            readers = {}
            for peer in brokers:
                logs = work / peer
                logs.mkdir()
                readers[peer] = clients.enter_context(workers(build, kafka, addresses[peer], args.client_cpu, logs))
            with gzip.GzipFile(filename="", mode="wb", fileobj=raw, mtime=0) as out:
                for repeat in range(-args.warmups, args.rounds):
                    for slot in range(len(CASES)):
                        case = (slot + repeat) % len(CASES)
                        batch, page = CASES[case]
                        # Five rounds balance client position. Reversing the next five balances adjacency.
                        order = [(i + repeat + case) % 5 for i in (0, 1, 4, 2, 3)]
                        if repeat // 5 % 2:
                            order.reverse()
                        for position, index in enumerate(order):
                            name = CLIENTS[index]
                            # Alternate the first server for each client/workload across the ten-round block.
                            peers = ("apache", "rf1") if (repeat + index + case) % 2 == 0 else ("rf1", "apache")
                            for server_order, peer in enumerate(peers):
                                row = scan(readers[peer][name], brokers[peer].pid, f"scan-b{batch}", page)
                                row.update(repeat=repeat, order=position, server_order=server_order, server=peer,
                                           client=name, batch=batch, page=page)
                                out.write((json.dumps(row, separators=(",", ":")) + "\n").encode())
                    if (repeat + 1) % 10 == 0:
                        print(f"completed round {repeat + 1}", flush=True)
        if args.trace_connections:
            trace_connections(build, addresses["apache"], args.client_cpu, work / "apache")
    counts = stored_batches(work / "rf1-data", work / "apache-data", "scan-b")
    if sorted(counts["rf1"].values(), key=sorted) != sorted(counts["apache"].values(), key=sorted):
        raise ValueError(f"stored batch layouts differ across servers: {counts}")
    save(work / "layout.json", {"apache": layout(work / "apache-data"), "rf1": counts["rf1"]})


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("stored batch verification requires Python assertions")
    parser = argparse.ArgumentParser(description=__doc__)
    for argument in ("kafka", "build", "operator", "output"):
        parser.add_argument(argument, type=Path)
    parser.add_argument("--broker-cpu", required=True, type=int)
    parser.add_argument("--client-cpu", required=True, type=int)
    parser.add_argument("--trace-connections", action="store_true", help="use strace after measured scans")
    parser.add_argument("--rounds", default=30, type=int)
    parser.add_argument("--warmups", default=10, type=int)
    args = parser.parse_args()
    if args.broker_cpu == args.client_cpu or args.rounds < 10 or args.rounds % 10 or args.warmups < 0:
        parser.error("choose separate CPUs, whole ten-round measurement blocks, and nonnegative warmups")
    run(args)
