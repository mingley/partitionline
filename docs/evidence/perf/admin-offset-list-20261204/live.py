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
args.add_argument(
    "--remote-broker-cpu",
    type=int,
    help="run a second Apache broker on this CPU, RF2/minISR2, and bootstrap away from the offset coordinator",
)
args.add_argument(
    "--published-only",
    action="store_true",
    help="measure a new workload baseline with published 0.2.0 alone",
)
args.add_argument(
    "--extra-reader",
    metavar="NAME",
    help="include another public Rust reader from the build's bin directory",
)
args.add_argument(
    "--verify-coordinator-move",
    action="store_true",
    help="elect each offsets replica as leader after timing the owned two-broker cluster",
)
a = args.parse_args()
replicated = a.remote_broker_cpu is not None
if a.verify_coordinator_move and (not replicated or a.seed_only):
    args.error(
        "coordinator movement requires the owned two-broker workload and live readers"
    )
if replicated and a.remote_broker_cpu in (a.broker_cpu, a.client_cpu):
    args.error("use three separate CPUs for the two-broker run")

if not __debug__:
    args.error("enable Python assertions to verify every seeded offset")
if a.client_cpu == a.broker_cpu or a.rounds < 1 or a.warmups < 0:
    args.error("use separate CPUs, positive rounds and nonnegative warmups")
if a.projection:
    clients = ("before", "candidate", "java", "published", "projection")
if a.extra_reader:
    if (
        a.extra_reader in {*clients, ".", ".."}
        or Path(a.extra_reader).name != a.extra_reader
        or a.published_only
    ):
        args.error(
            "use a distinct binary name for the additional reader in a comparative run"
        )
    clients += (a.extra_reader,)
if a.published_only:
    clients = ("published",)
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
            and (
                not replicated
                or all(sorted(p.isrs) == [1, 2] for p in t.partitions.values())
            )
        ):
            return
        time.sleep(0.1)
    raise RuntimeError("not all leaders are available")


def group_coordinator(admin, group):
    description = admin.describe_consumer_groups([group], request_timeout=10)[
        group
    ].result(12)
    node = description.coordinator
    return {"id": node.id, "address": f"{node.host}:{node.port}"}


def placement(addr):
    admin = AdminClient({"bootstrap.servers": addr})
    md = admin.list_topics(timeout=10)
    partition = md.topics["__consumer_offsets"].partitions[0]
    groups = {
        f"pl-offsets-{n}": group_coordinator(admin, f"pl-offsets-{n}") for n in counts
    }
    members = {n: f"{b.host}:{b.port}" for n, b in md.brokers.items()}
    assert set(members) == {1, 2} and set(partition.replicas) == set(
        partition.isrs
    ) == {1, 2}
    assert all(
        g["id"] == partition.leader and g["address"] == members[partition.leader]
        for g in groups.values()
    )
    other = next(n for n in members if n != partition.leader)
    return {
        "bootstrap": members[other],
        "bootstrap_id": other,
        "coordinators": groups,
        "offsets_leader": partition.leader,
        "replicas": sorted(partition.replicas),
        "isrs": sorted(partition.isrs),
    }


def verify_coordinator_moves(addr, workers, initial):
    """Move the offsets leader twice and re-read every seeded group on the same client processes."""
    admin = AdminClient({"bootstrap.servers": addr})
    pids = {name: worker.p.pid for name, worker in workers.items()}
    expected = json.loads((out / "receipts.json").read_text())
    current = initial
    results = []
    for step in range(2):
        old_leader = current["offsets_leader"]
        new_leader = current["bootstrap_id"]
        plan = out / f"reassign-{step}.json"
        save(
            plan,
            {
                "version": 1,
                "partitions": [
                    {
                        "topic": "__consumer_offsets",
                        "partition": 0,
                        "replicas": [new_leader, old_leader],
                    }
                ],
            },
        )
        with (out / f"move-{step}.log").open("w") as log:
            subprocess.run(
                [
                    kafka / "bin/kafka-reassign-partitions.sh",
                    "--bootstrap-server",
                    addr,
                    "--reassignment-json-file",
                    plan,
                    "--execute",
                ],
                check=True,
                timeout=40,
                stdout=log,
                stderr=subprocess.STDOUT,
            )
            deadline = time.monotonic() + 25
            while True:
                part = (
                    admin.list_topics(topic="__consumer_offsets", timeout=5)
                    .topics["__consumer_offsets"]
                    .partitions[0]
                )
                if list(part.replicas) == [new_leader, old_leader] and set(
                    part.isrs
                ) == {1, 2}:
                    break
                if time.monotonic() >= deadline:
                    raise TimeoutError(
                        "new preferred offsets replica or full ISR was not visible"
                    )
                time.sleep(0.1)
            subprocess.run(
                [
                    kafka / "bin/kafka-leader-election.sh",
                    "--bootstrap-server",
                    addr,
                    "--election-type",
                    "preferred",
                    "--topic",
                    "__consumer_offsets",
                    "--partition",
                    "0",
                ],
                check=True,
                timeout=40,
                stdout=log,
                stderr=subprocess.STDOUT,
            )
        deadline = time.monotonic() + 25
        while (
            admin.list_topics(topic="__consumer_offsets", timeout=5)
            .topics["__consumer_offsets"]
            .partitions[0]
            .leader
            != new_leader
        ):
            if time.monotonic() >= deadline:
                raise TimeoutError("preferred leader was not elected")
            time.sleep(0.1)
        calls = []
        for name, worker in workers.items():
            for n in counts:
                started = time.monotonic_ns()
                row = worker.call(n)
                row.update(
                    client=name,
                    count=n,
                    call_start_ns=started,
                    call_end_ns=time.monotonic_ns(),
                )
                if row["status"] != "verified" or worker.p.pid != pids[name]:
                    raise RuntimeError(
                        f"reader failed after moving the coordinator: {row}"
                    )
                calls.append(row)
        current = placement(addr)
        assert current["offsets_leader"] == new_leader
        raw_count = 0
        for group, target in current["coordinators"].items():
            raw = readback(target["address"], group)
            want = {
                (o["topic"], o["partition"]): (
                    o["offset"],
                    o["epoch"],
                    bytes.fromhex(o["metadata_hex"]),
                )
                for o in expected[group]
            }
            assert raw == want
            raw_count += len(raw)
        results.append(
            {
                "previous_leader": old_leader,
                "placement": current,
                "verified_raw_offsets": raw_count,
                "calls": calls,
            }
        )
    save(out / "movement.json", {"initial": initial, "pids": pids, "moves": results})


def seed(addr):
    admin = AdminClient({"bootstrap.servers": addr})
    if replicated:
        end = time.monotonic() + 30
        while set(admin.list_topics(timeout=5).brokers) != {1, 2}:
            if time.monotonic() >= end:
                raise TimeoutError("both Apache brokers must register before seeding")
            time.sleep(0.1)
    admin.create_topics(
        [
            NewTopic(
                topic,
                num_partitions=max(counts),
                replication_factor=2 if replicated else 1,
            )
        ],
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
            wire_addr = (
                group_coordinator(admin, group)["address"] if replicated else addr
            )
            wire = readback(wire_addr, group)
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
cfg += "\noffsets.topic.num.partitions=1\nlog.index.size.max.bytes=1048576\n"
if replicated:
    cfg = (
        cfg.replace("replication.factor=1", "replication.factor=2")
        .replace("min.insync.replicas=1", "min.insync.replicas=2")
        .replace("transaction.state.log.min.isr=1", "transaction.state.log.min.isr=2")
    )
(out / "server.properties").write_text(cfg)
storage = kafka / "bin/kafka-storage.sh"
uid = subprocess.check_output([storage, "random-uuid"], text=True).strip()
subprocess.run(
    [storage, "format", "--standalone", "-t", uid, "-c", out / "server.properties"],
    check=True,
    stdout=subprocess.DEVNULL,
)
if replicated:
    other_addr = f"127.0.0.1:{ps[3]}"
    peer_config = dict(line.split("=", 1) for line in cfg.splitlines() if line)
    peer_config.update(
        {
            "process.roles": "broker",
            "node.id": "2",
            "listeners": "PLAINTEXT://" + other_addr,
            "advertised.listeners": "PLAINTEXT://" + other_addr,
            "log.dirs": str(out / "apache-peer-data"),
        }
    )
    (out / "peer.properties").write_text(
        "".join(f"{k}={v}\n" for k, v in peer_config.items())
    )
    subprocess.run(
        [storage, "format", "-t", uid, "-c", out / "peer.properties"],
        check=True,
        stdout=subprocess.DEVNULL,
    )
with contextlib.ExitStack() as stack:
    if a.trace:
        endpoints = [("server.properties", ps[0], ps[2], "trace.jsonl")]
        if replicated:
            endpoints.append(("peer.properties", ps[3], ps[4], "peer-trace.jsonl"))
        for config, upstream, public_port, trace_file in endpoints:
            path = out / config
            path.write_text(
                path.read_text().replace(
                    f"advertised.listeners=PLAINTEXT://127.0.0.1:{upstream}",
                    f"advertised.listeners=PLAINTEXT://127.0.0.1:{public_port}",
                )
            )
            proxy = stack.enter_context(
                subprocess.Popen(
                    [
                        sys.executable,
                        Path(__file__).with_name("trace_proxy.py"),
                        str(public_port),
                        str(upstream),
                        out / trace_file,
                    ],
                    stdout=subprocess.PIPE,
                    text=True,
                )
            )
            stack.callback(proxy.terminate)
            assert proxy.stdout.readline().strip() == "ready"
        addr = f"127.0.0.1:{ps[2]}"
    proc = stack.enter_context(
        server(
            [kafka / "bin/kafka-server-start.sh", out / "server.properties"],
            out / "apache.log",
            a.broker_cpu,
        )
    )
    if replicated:
        peer = stack.enter_context(
            server(
                [kafka / "bin/kafka-server-start.sh", out / "peer.properties"],
                out / "apache-peer.log",
                a.remote_broker_cpu,
            )
        )
        wait_ready(other_addr, peer)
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
    if replicated:
        start_placement = placement(addr)
        addr = start_placement["bootstrap"]
        save(out / "placement-start.json", start_placement)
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
        if replicated:
            end_placement = placement(addr)
            save(out / "placement-end.json", end_placement)
            assert start_placement == end_placement, (
                "group placement or replicas changed during the timed calls"
            )
            if a.verify_coordinator_move:
                verify_coordinator_moves(addr, workers, end_placement)
