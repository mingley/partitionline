"""Time an unmodified Kafka short-scan verifier with optional librdkafka socket callbacks."""

import argparse
import ctypes
import gzip
import hashlib
import json
import os
import platform
import re
import runpy
import shutil
import socket
import subprocess
import sys
import time
from collections import Counter
from contextlib import ExitStack
from pathlib import Path
from types import SimpleNamespace

from confluent_kafka import Consumer, libversion

COUNT = 4500
CONDITIONS = (("rf1", "plain"), ("apache", "probed"), ("rf1", "probed"), ("apache", "plain"))
ORDERS = ((0, 1, 3, 2), (1, 2, 0, 3), (2, 3, 1, 0), (3, 0, 2, 1))


class Event(ctypes.Structure):
    _fields_ = [
        (k, ctypes.c_int64)
        for k in ("nanos", "kind", "broker", "version", "correlation", "bytes", "error", "rtt_us")
    ]


def scan(args):
    original = args.repo / "docs/evidence/perf/fixed-java-rf1-20261203/run.py"
    readback = runpy.run_path(str(original))["readback"]
    if args.mode == "plain":
        return {**readback(args.address, args.topic, COUNT), "librdkafka": libversion()[0]}
    plugin = ctypes.CDLL(str(args.plugin))
    plugin.fetch_probe_count.argtypes = []
    plugin.fetch_probe_count.restype = ctypes.c_uint
    plugin.fetch_probe_get.argtypes = [ctypes.c_uint, ctypes.POINTER(Event)]
    plugin.fetch_probe_get.restype = ctypes.c_int
    ticks = []

    def timestamp():
        now = time.monotonic_ns()
        ticks.append(now)
        return now

    def with_probe(config):
        return Consumer({**config, "plugin.library.paths": str(args.plugin)})

    # A private function namespace preserves the exact assignment, poll cap,
    # byte and offset assertions, and start/finish lines of the original.
    readback.__globals__.update(Consumer=with_probe, time=SimpleNamespace(monotonic_ns=timestamp))
    row = readback(args.address, args.topic, COUNT)
    started, first, finished = ticks
    if row["first_batch_ns"] != first - started or row["scan_ns"] != finished - started:
        raise ValueError("clock does not agree with the original scan")
    events = []
    for index in range(plugin.fetch_probe_count()):
        event = Event()
        if not plugin.fetch_probe_get(index, ctypes.byref(event)):
            raise ValueError("incomplete native event or exceeded probe capacity")
        entry = {name: getattr(event, name) for name, _ in Event._fields_}
        entry["nanos"] -= started
        events.append(entry)
    return {**row, "events": events, "librdkafka": libversion()[0]}


def sha(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def run(args):
    work = args.output.resolve()
    work.mkdir(parents=True, exist_ok=False)
    seed = args.seed.resolve()
    if not (seed / "layout.json").is_file():
        raise ValueError("need stopped fresh.py histories and layout.json")
    study = args.repo / "docs/evidence/perf"
    sys.path.insert(0, str(study / "rf1-fetch-readback-20261203"))
    peers = runpy.run_path(str(study / "rf1-fetch-readback-20261203/compare.py"))
    disk = runpy.run_path(str(study / "rf1-release-profile-20261204/check_disk.py"))
    topics = [f"fresh-rf1-{i}" for i in range(6)]
    cfg = (seed / "server.properties").read_text()
    apache = re.search(r"^advertised.listeners=PLAINTEXT://(127\.0\.0\.1:\d+)$", cfg, re.MULTILINE)[
        1
    ]
    controller = re.search(
        r"^controller.quorum.bootstrap.servers=(127\.0\.0\.1:\d+)$", cfg, re.MULTILINE
    )[1]
    identity = {
        "host": platform.uname()._asdict(),
        "broker_cpu": args.broker_cpu,
        "client_cpu": args.client_cpu,
        "rounds": args.rounds,
        "warmups": args.warmups,
        "operator": sha(args.operator),
        "probe": sha(args.plugin),
        "verifier": sha(study / "fixed-java-rf1-20261203/run.py"),
        "layout": json.loads((seed / "layout.json").read_text()),
        "kafka_clients_jar_sha256": sha(args.kafka / "libs/kafka-clients-4.4.0.jar"),
        "phases": [],
    }
    os.environ.update(KAFKA_HEAP_OPTS="-Xms192m -Xmx256m", TOKIO_WORKER_THREADS="1")
    with gzip.open(work / "scans.jsonl.gz", "wt") as out:
        for phase, startup in enumerate((("apache", "rf1"), ("rf1", "apache"))):
            data = work / f"phase-{phase}"
            data.mkdir()
            for name in ("apache-data", "candidate-data"):
                shutil.copytree(seed / name, data / name)
            for address in (apache, controller):
                ip, port = address.split(":")
                with socket.socket() as sock:
                    sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
                    sock.bind((ip, int(port)))
            addresses = {"apache": apache, "rf1": "127.0.0.1:" + str(peers["free_ports"]()[0])}
            if cfg.count(str(seed / "apache-data")) != 1:
                raise ValueError(
                    "seed path in server.properties must be absolute and match the stopped history"
                )
            props = data / "server.properties"
            props.write_text(cfg.replace(str(seed / "apache-data"), str(data / "apache-data")))
            with ExitStack() as stack:
                processes = []
                for name in startup:
                    if name == "apache":
                        proc = stack.enter_context(
                            peers["server"](
                                [args.kafka / "bin/kafka-server-start.sh", props],
                                data / "apache.log",
                                args.broker_cpu,
                            )
                        )
                        subprocess.run(
                            [
                                args.kafka / "bin/kafka-topics.sh",
                                "--bootstrap-server",
                                apache,
                                "--list",
                            ],
                            check=True,
                            capture_output=True,
                            timeout=45,
                        )
                    else:
                        proc = stack.enter_context(
                            peers["broker"](
                                args.operator,
                                data / "candidate-data",
                                addresses[name],
                                args.broker_cpu,
                                data / "rf1.log",
                            )
                        )
                        peers["wait_ready"](addresses[name], proc)
                    processes.append(proc)
                digests = {}
                for name, address in addresses.items():
                    digests[name] = {
                        topic: peers["scan"](address, topic, COUNT, 1048576)["batch_sha256"]
                        for topic in topics
                    }
                if Counter(digests["rf1"].values()) != disk["rf1_histories"](
                    seed / "candidate-data"
                ):
                    raise ValueError("RF1 reply disagrees with stopped journal")
                for topic, digest in digests["apache"].items():
                    segments = sorted((seed / "apache-data" / (topic + "-0")).glob("*.log"))
                    if (
                        hashlib.sha256(b"".join(p.read_bytes() for p in segments)).hexdigest()
                        != digest
                    ):
                        raise ValueError("Apache reply disagrees with stopped segments")
                identity["phases"].append({"startup": startup, "digests": digests})
                for rep in range(-args.warmups, args.rounds):
                    topic = topics[rep % 6]
                    order = ORDERS[(rep // 6 + rep % 6 + phase) % 4]
                    for position, ci in enumerate(order):
                        peer, mode = CONDITIONS[ci]
                        cmd = [
                            "taskset",
                            "-c",
                            str(args.client_cpu),
                            sys.executable,
                            str(Path(__file__).resolve()),
                            "scan",
                            str(args.repo),
                            str(args.plugin),
                            addresses[peer],
                            topic,
                            mode,
                        ]
                        result = subprocess.run(
                            cmd, capture_output=True, timeout=22, text=True, check=False
                        )
                        if result.returncode:
                            raise RuntimeError(
                                f"{phase}/{rep}/{peer}/{mode}: {result.stderr[-1600:]}"
                            )
                        row = json.loads(result.stdout)
                        if row["records"] != COUNT:
                            raise ValueError("invalid record count")
                        row.update(
                            phase=phase,
                            repeat=rep,
                            position=position,
                            peer=peer,
                            mode=mode,
                            topic=topic,
                        )
                        out.write(json.dumps(row, separators=(",", ":")) + "\n")
                    if rep % 24 == 0:
                        out.flush()
                        print("phase", phase, "round", rep, flush=True)
                if any(p.poll() is not None for p in processes):
                    raise RuntimeError("peer exited during study")
    (work / "identity.json").write_text(json.dumps(identity, indent=2) + "\n")


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    subs = p.add_subparsers(dest="command", required=True)
    s = subs.add_parser("scan")
    s.add_argument("repo", type=Path)
    s.add_argument("plugin", type=Path)
    s.add_argument("address")
    s.add_argument("topic")
    s.add_argument("mode", choices=("plain", "probed"))
    r = subs.add_parser("run")
    for name in ("repo", "plugin", "kafka", "operator", "seed", "output"):
        r.add_argument("--" + name, type=lambda v: Path(v).resolve(), required=True)
    for name, default in (("rounds", 120), ("warmups", 12), ("broker-cpu", 3), ("client-cpu", 4)):
        r.add_argument("--" + name, type=int, default=default)
    args = p.parse_args()
    if not __debug__:
        p.error("assertions required for the original byte and offset verifier")
    if args.command == "scan":
        print(json.dumps(scan(args), separators=(",", ":")))
    else:
        if (
            args.rounds <= 0
            or args.rounds % 24
            or args.warmups < 0
            or args.broker_cpu == args.client_cpu
        ):
            p.error(
                "use complete 24-round blocks, nonnegative warmups and separate broker and client CPUs"
            )
        run(args)
