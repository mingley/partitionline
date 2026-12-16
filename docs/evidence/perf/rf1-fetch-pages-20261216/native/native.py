"""Isolate the four data Fetch exchanges on a fresh native assigned reader per scan."""
import argparse
from contextlib import ExitStack
import gzip
import itertools
import json
import os
from pathlib import Path
import random
import runpy

PERF = Path("docs/evidence/perf")
BROKERS = ("rf1", "apache")
CLIENTS = ("plain", "traced")
TOPIC = "catchup-b1"
COUNT = 49152
PAGE = 1048576
SEED = 47312
WARMUPS = 2


def plan():
    orders = list(itertools.permutations(itertools.product(BROKERS, CLIENTS)))
    random.Random(SEED).shuffle(orders)
    for block in range(-WARMUPS, len(orders)):
        for cap in ((256, 8192) if block % 2 == 0 else (8192, 256)):
            for position, (broker, reader) in enumerate(orders[block]):
                yield dict(block=block, cap=cap, position=position, broker=broker, reader=reader)


def run(args):
    study = runpy.run_path(str(PERF / "consumer-drain-20261204/measure.py"))
    layout = json.loads((args.results / "layout.json").read_text())
    assert json.loads(json.dumps(study["single"]["verify_stopped"](args.results))) == layout
    assert layout["apache"] == layout["rf1"] and layout["rf1"][TOPIC]["records"] == COUNT
    assert "log.retention.ms=-1" in (args.results / "server.properties").read_text().splitlines()
    files = dict(plain=args.plain, traced=args.traced, operator=args.operator,
                 library=args.library, header=args.header,
                 apache=args.kafka / "libs/kafka_2.13-4.4.0.jar")
    identity = dict(sha256={k: study["sha"](p) for k, p in files.items()},
                    layout=layout["rf1"][TOPIC], topic=TOPIC, page=PAGE,
                    seed=SEED, warmups=WARMUPS, isolation="read_committed",
                    broker_cpu=args.broker_cpu, client_cpu=args.client_cpu,
                    quota=Path("/sys/fs/cgroup/cpu.max").read_text().strip())
    os.environ["PL_READER_ISOLATION"] = identity["isolation"]
    with study["serve_copies"](args) as (addresses, servers), ExitStack() as stack:
        (args.output / "identity.json").write_text(json.dumps(identity, indent=2) + "\n")
        readers = {}
        for broker, reader in itertools.product(BROKERS, CLIENTS):
            command = ["taskset", "-c", str(args.client_cpu), files[reader], addresses[broker]]
            proc = study["study"]["Reader"](command, args.output / f"{broker}-{reader}.log")
            readers[broker, reader] = proc
            stack.callback(proc.log.close)
            stack.callback(proc.stop, False)
        log = stack.enter_context(gzip.open(args.output / "scans.jsonl.gz", "xt"))
        for case in plan():
            broker, reader = case["broker"], case["reader"]
            row = study["study"]["scan"](readers[broker, reader], servers[broker].pid,
                                         TOPIC, PAGE, count=COUNT, limit=case["cap"], lifecycle_timeout=35)
            print(json.dumps({**case, **row}, separators=(",", ":")), file=log)
            log.flush()
            if row["outcome"] != "verified":
                raise RuntimeError(case)
        print("Verified 208 scans including 16 warmups", flush=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    for flag in ("results", "output", "operator", "plain", "traced", "kafka", "header", "library"):
        parser.add_argument("--" + flag, type=lambda s: Path(s).resolve(), required=True)
    for flag in ("broker-cpu", "client-cpu"):
        parser.add_argument("--" + flag, type=int, required=True)
    args = parser.parse_args()
    cpus = {args.client_cpu, args.broker_cpu}
    if not __debug__ or len(cpus) != 2 or not cpus <= os.sched_getaffinity(0):
        parser.error("enable assertions and choose two distinct available CPUs")
    run(args)
