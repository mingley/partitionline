"""Compare public clients on identical, stopped RF1 and Apache Kafka 4.4.0 histories."""
import argparse
import contextlib
import gzip
import hashlib
import itertools
import json
import os
from pathlib import Path
import random
import runpy
import subprocess

HERE = Path(__file__).resolve().parent
multi = runpy.run_path(str(HERE / "prepare_multipart.py"))
single = multi["single"]
serve_copies = multi["serve_copies"]
study = runpy.run_path(str(HERE.parent / "client-fetch-pages-20261203/run.py"))
PAGE = 1048576


def sha(path):
    with path.open("rb") as file:
        return hashlib.file_digest(file, "sha256").hexdigest()


def measure(args, *, repeat_cases=((1, 256), (64, 8192))):
    many = args.history == "multi"
    verify = multi["verify"] if many else single["verify_stopped"]
    if json.loads(json.dumps(verify(args.results))) != json.loads((args.results / "layout.json").read_text()):
        raise ValueError("stopped history differs from its verified identity")
    files = {"operator": args.operator, "layout": args.results / "layout.json",
             "rust_driver": HERE / "multipart.rs" if many else HERE.parent / "client-fetch-pages-20261203/readback.rs"}
    clients = ["published", "before"] if args.mode == "pin" else ["before", "candidate", "java"]
    if args.mode == "compare":
        if not many:
            clients.append("librdkafka")
    if args.mode == "repeat":
        clients = ["before", "candidate", "candidate_copy"]
    if args.mode == "confirm":
        clients = ["published", "candidate"]
    commands = {}
    for name in clients:
        if name == "java":
            project = args.clients if many else args.build
            classname = "Multipart" if many else "Readback"
            commands[name] = ["java", "-Xms96m", "-Xmx128m", "-cp",
                              f"{project}/java:{args.kafka}/libs/*", classname]
            files["java"] = project / "java" / (classname + ".class")
            files["java_jar"] = args.kafka / "libs/kafka-clients-4.4.0.jar"
        else:
            project = args.build if name == "librdkafka" else args.clients
            binary = "candidate" if name == "candidate_copy" else name
            files[name] = project / "bin" / (("multi-" if many else "") + binary)
            commands[name] = [str(files[name].resolve())]
    if many:
        cases = [(multi["TOPIC"], multi["PARTITIONS"] * multi["DEPTH"], cap) for cap in (8, 256)]
    else:
        cases = [(f"catchup-b{batch}", count, cap)
                 for batch, count in single["HISTORIES"].items() for cap in (256, 8192)]
    if args.mode == "repeat" and not many:
        cases = [(f"catchup-b{batch}", single["HISTORIES"][batch], cap) for batch, cap in repeat_cases]
    with serve_copies(args) as (addresses, brokers), contextlib.ExitStack() as workers:
        identity = {"sha256": {n: sha(path) for n, path in files.items()}, "broker_cpu": args.broker_cpu,
                    "client_cpu": args.client_cpu, "phase": args.phase, "rounds": args.rounds,
                    "warmups": args.warmups, "mode": args.mode, "history": args.history, "page": PAGE,
                    "cpu_quota": Path("/sys/fs/cgroup/cpu.max").read_text().strip(),
                    "cpu": next(s.split(":", 1)[1].strip() for s in Path("/proc/cpuinfo").read_text().splitlines() if s.startswith("model name"))}
        (args.output / "identity.json").write_text(json.dumps(identity, indent=2) + "\n")
        readers = {}
        for peer, address in addresses.items():
            for name, command in commands.items():
                r = study["Reader"](["taskset", "-c", str(args.client_cpu), *command, address], args.output / f"{peer}-{name}.log")
                readers[peer, name] = r
                workers.callback(r.log.close)
                workers.callback(r.stop, False)
        peers = ["apache"] if args.mode == "confirm" and not many else addresses
        cells = list(itertools.product(cases, peers))
        with gzip.open(args.output / "scans.jsonl.gz", "wt") as results:
            for repeat in range(-args.warmups, args.rounds):
                for slot in range(len(cells)):
                    cell = (slot + repeat + args.phase) % len(cells)
                    (topic, count, cap), peer = cells[cell]
                    order = clients.copy()
                    random.Random(81239 + args.phase * 1000 + cell + 199 * (repeat // len(order))).shuffle(order)
                    first = (repeat + args.phase) % len(order)
                    for pos, name in enumerate(order[first:] + order[:first]):
                        row = study["scan"](readers[peer, name], brokers[peer].pid, topic, PAGE,
                                            count=count, limit=cap, lifecycle_timeout=35)
                        sample = dict(mode=args.mode, phase=args.phase, repeat=repeat, position=pos,
                                      client=name, broker=peer, topic=topic, cap=cap, result=row)
                        results.write(json.dumps(sample, separators=(",", ":")) + "\n")
                        results.flush()
                print(f"completed {args.history} {args.mode} round {repeat}", flush=True)
        if args.mode == "compare":
            smoke = runpy.run_path(str(HERE.parent.parent / "client/apache-4.4.0-20261203/smoke.py"))
            versions = {peer: smoke["api_versions"](address) for peer, address in addresses.items()}
            (args.output / "api-versions.json").write_text(json.dumps(versions, indent=2) + "\n")
        if many and args.mode == "compare":
            pause = args.clients / "bin/pause"
            checks = {}
            for peer, address in addresses.items():
                run = subprocess.run(["taskset", "-c", str(args.client_cpu), str(pause), address],
                                     capture_output=True, text=True, timeout=45)
                checks[peer] = {"exit": run.returncode, "stdout": run.stdout.strip(), "stderr": run.stderr.strip()}
            (args.output / "pause-checks.json").write_text(json.dumps({"sha256": sha(pause), "checks": checks}, indent=2) + "\n")
            if any(result["exit"] for result in checks.values()):
                raise RuntimeError("pause/resume correctness checks failed")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("results", "output", "kafka", "operator", "build", "clients"):
        parser.add_argument("--" + name, required=True, type=Path)
    parser.add_argument("--history", choices=("single", "multi"), required=True)
    parser.add_argument("--mode", choices=("pin", "compare", "repeat", "confirm"), required=True)
    for name in ("phase", "rounds", "client-cpu", "broker-cpu"):
        parser.add_argument("--" + name, type=int, required=True)
    parser.add_argument("--warmups", type=int, default=2)
    args = parser.parse_args()
    if not __debug__ or args.rounds < 1 or args.warmups < 0 or args.client_cpu == args.broker_cpu or not {args.client_cpu, args.broker_cpu} <= os.sched_getaffinity(0):
        parser.error("enable assertions and use positive rounds and two available CPUs")
    measure(args)
