"""Compare each public Admin client on the same persistent Apache 4.4.0 coordinator."""

import argparse, contextlib, gzip, json, os, select, subprocess, sys, time
from pathlib import Path
from confluent_kafka import Consumer, TopicPartition, libversion
from confluent_kafka.admin import AdminClient, NewTopic

repo = Path(__file__).resolve().parents[4]
study = repo / "docs/evidence/perf/rf1-fetch-readback-20261203"
sys.path.insert(0, str(study))
from compare import server, free_ports, CONFIG, wait_ready
from offset_wire import readback

topic = "pl-offset-study"
counts = (1, 16, 64)
clients = ("before", "candidate", "java", "published")
args = argparse.ArgumentParser()
args.add_argument("out", type=Path)
args.add_argument("--rounds", type=int, default=64)
args.add_argument("--warmups", type=int, default=12)
args.add_argument("--phase", type=int, default=0)
args.add_argument("--seed-only", action="store_true")
args.add_argument("--trace", action="store_true")
args.add_argument(
    "--early-java-timeouts",
    action="store_true",
    help="replay early runs with 10 s API and 8 s request limits for Java",
)
args.add_argument(
    "--projection", action="store_true", help="include the projection-only Rust build"
)
args.add_argument("--build", type=Path, required=True)
args.add_argument("--kafka", type=Path, required=True)
args.add_argument("--broker-cpu", type=int, default=3)
args.add_argument("--client-cpu", type=int, default=4)
a = args.parse_args()
if not __debug__:
    args.error("enable Python assertions to verify every seeded offset")
if a.client_cpu == a.broker_cpu or a.rounds < 1 or a.warmups < 0:
    args.error("use separate CPUs, positive rounds and nonnegative warmups")
if a.projection:
    clients = ("before", "candidate", "java", "published", "projection")
kafka = a.kafka.resolve()
out = a.out.resolve()
out.mkdir(parents=True, exist_ok=False)
assert libversion()[0] == "2.16.0"
os.environ.update(KAFKA_HEAP_OPTS="-Xms160m -Xmx256m")


def save(p, x):
    p.write_text(json.dumps(x, indent=2) + "\n")


def wait_topic(admin):
    end = time.monotonic() + 20
    while time.monotonic() < end:
        md = admin.list_topics(topic=topic, timeout=4)
        t = md.topics.get(topic)
        if (
            t
            and not t.error
            and len(t.partitions) == max(counts)
            and all(p.leader in md.brokers for p in t.partitions.values())
        ):
            return
        time.sleep(0.1)
    raise RuntimeError("not all leaders are available")


def seed(addr):
    admin = AdminClient({"bootstrap.servers": addr})
    admin.create_topics(
        [NewTopic(topic, num_partitions=max(counts), replication_factor=1)],
        request_timeout=15,
    )[topic].result(18)
    wait_topic(admin)
    result = {}
    for n in counts:
        group = f"pl-offsets-{n}"
        consumer = Consumer(
            {
                "bootstrap.servers": addr,
                "group.id": group,
                "enable.auto.commit": False,
                "socket.timeout.ms": 10000,
            }
        )
        try:
            offsets = [
                TopicPartition(
                    topic,
                    i,
                    40000 + 3 * i,
                    metadata=f"meta-{i}-" + "x" * 32,
                    leader_epoch=2 + i % 7,
                )
                for i in range(n)
            ]
            confirmed = consumer.commit(offsets=offsets, asynchronous=False)
            assert len(confirmed) == n and all(not v.error for v in confirmed)
            checked = consumer.committed(
                [TopicPartition(topic, i) for i in range(n)], timeout=10
            )

            def projection(v):
                return (v.topic, v.partition, v.offset, v.leader_epoch, v.metadata)

            assert list(map(projection, offsets)) == list(map(projection, checked))
            wire = readback(addr, group)
            expected = {
                (topic, i): (
                    40000 + 3 * i,
                    2 + i % 7,
                    (f"meta-{i}-" + "x" * 32).encode() + b"\0",
                )
                for i in range(n)
            }
            assert wire == expected, (group, wire, expected)
            result[group] = [
                dict(
                    topic=k[0],
                    partition=k[1],
                    offset=v[0],
                    epoch=v[1],
                    metadata_hex=v[2].hex(),
                )
                for k, v in sorted(wire.items())
            ]
        finally:
            consumer.close()
    save(out / "receipts.json", result)


class Worker:
    def __init__(self, name, addr):
        self.name = name
        self.addr = addr
        self.log = (out / (name + ".log")).open("w")
        self.start()

    def start(self):
        cmd = (
            [a.build / "bin" / self.name]
            if self.name != "java"
            else [
                "java",
                "-Xms96m",
                "-Xmx160m",
                f"-Dpartitionline.earlyStudyTimeouts={str(a.early_java_timeouts).lower()}",
                "-cp",
                f"{a.build}/java:{kafka}/libs/*",
                "OffsetRead",
            ]
        )
        self.p = subprocess.Popen(
            ["taskset", "-c", str(a.client_cpu), *cmd, self.addr],
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=self.log,
            text=True,
            bufsize=1,
        )

    def close(self):
        if self.p.poll() is None:
            self.p.stdin.close()
            try:
                self.p.wait(timeout=5)
            except subprocess.TimeoutExpired:
                self.p.kill()
                self.p.wait()
        self.p.stdout.close()
        self.log.close()

    def call(self, n):
        self.p.stdin.write(f"pl-offsets-{n} {n}\n")
        self.p.stdin.flush()
        if not select.select([self.p.stdout], [], [], 15)[0]:
            self.p.kill()
            self.p.wait()
            self.p.stdout.close()
            self.p.stdin.close()
            self.start()
            return {"status": "timeout"}
        line = self.p.stdout.readline().strip()
        if not line:
            code = self.p.wait(timeout=3)
            self.p.stdin.close()
            self.p.stdout.close()
            self.start()
            return {
                "status": "error",
                "message": f"client exited {code} before replying",
            }
        if not line.startswith("OK "):
            return {"status": "error", "message": line[:800]}
        cnt, op, verified = map(int, line.split()[1:])
        assert cnt == n and 0 < op <= verified
        return {"status": "verified", "request_ns": op, "verified_ns": verified}


ps = free_ports()
addr = f"127.0.0.1:{ps[0]}"
cfg = (
    CONFIG.read_text()
    .replace("28932", str(ps[0]))
    .replace("28933", str(ps[1]))
    .replace("./apache-data", str(out / "apache-data"))
)
(out / "server.properties").write_text(
    cfg + "\noffsets.topic.num.partitions=1\nlog.index.size.max.bytes=1048576\n"
)
storage = kafka / "bin/kafka-storage.sh"
uid = subprocess.check_output([storage, "random-uuid"], text=True).strip()
subprocess.run(
    [storage, "format", "--standalone", "-t", uid, "-c", out / "server.properties"],
    check=True,
    stdout=subprocess.DEVNULL,
)
with contextlib.ExitStack() as stack:
    if a.trace:
        public = f"127.0.0.1:{ps[2]}"
        path = out / "server.properties"
        path.write_text(
            path.read_text().replace(
                "advertised.listeners=PLAINTEXT://" + addr,
                "advertised.listeners=PLAINTEXT://" + public,
            )
        )
        addr = public
        proxy = stack.enter_context(
            subprocess.Popen(
                [
                    sys.executable,
                    Path(__file__).with_name("trace_proxy.py"),
                    str(ps[2]),
                    str(ps[0]),
                    out / "trace.jsonl",
                ],
                stdout=subprocess.PIPE,
                text=True,
            )
        )
        stack.callback(proxy.terminate)
        assert proxy.stdout.readline().strip() == "ready"
    proc = stack.enter_context(
        server(
            [kafka / "bin/kafka-server-start.sh", out / "server.properties"],
            out / "apache.log",
            a.broker_cpu,
        )
    )
    wait_ready(addr, proc)
    cmd = [kafka / "bin/kafka-topics.sh", "--bootstrap-server", addr, "--list"]
    subprocess.run(
        cmd,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
        timeout=30,
        check=True,
    )
    seed(addr)
    if a.seed_only:
        sys.exit(0)
    with (
        contextlib.ExitStack() as stack,
        gzip.open(out / "calls.jsonl.gz", "wt") as rows,
    ):
        order = clients if a.phase % 2 == 0 else tuple(reversed(clients))
        workers = {
            n: stack.enter_context(contextlib.closing(Worker(n, addr))) for n in order
        }
        for rep in range(-a.warmups, a.rounds):
            for i in range(len(counts)):
                n = counts[(i + rep + a.phase) % len(counts)]
                names = (
                    clients
                    if (rep // len(clients) + i + a.phase) % 2 == 0
                    else tuple(reversed(clients))
                )
                k = (rep + i + a.phase) % len(clients)
                for position, name in enumerate(names[k:] + names[:k]):
                    begun = time.monotonic_ns()
                    v = workers[name].call(n)
                    if a.trace:
                        v.update(call_start_ns=begun, call_end_ns=time.monotonic_ns())
                    row = {
                        "phase": a.phase,
                        "round": rep,
                        "count": n,
                        "client": name,
                        "position": position,
                        **v,
                    }
                    rows.write(json.dumps(row) + "\n")
                    if v["status"] != "verified" and rep < 0:
                        print("warmup", repr(row), flush=True)
            if rep % 16 == 0:
                print("round", rep, flush=True)
