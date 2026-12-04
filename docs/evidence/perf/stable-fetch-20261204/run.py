"""Replay the public stopped-broker workload with an explicit Kafka isolation level."""

import argparse, json, os, runpy
from pathlib import Path

if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    for flag in ("results", "output", "kafka", "operator", "readers"):
        p.add_argument("--" + flag, required=True, type=lambda arg: Path(arg).resolve())
    p.add_argument("--isolation", required=True, choices=("read_committed", "read_uncommitted"))
    p.add_argument("--mode", required=True, choices=("pin", "compare", "repeat", "confirm"))
    for flag in ("phase", "rounds", "client-cpu", "broker-cpu"):
        p.add_argument("--" + flag, required=True, type=int)
    p.add_argument("--warmups", type=int, default=2)
    p.add_argument(
        "--batched-repeat", action="store_true", help="repeat both poll caps with 64 records per batch"
    )
    args = p.parse_args()
    if (
        not __debug__
        or args.rounds < 1
        or args.warmups < 0
        or args.client_cpu == args.broker_cpu
        or not {args.client_cpu, args.broker_cpu} <= os.sched_getaffinity(0)
    ):
        p.error("positive rounds and two available CPUs are required")
    args.build = args.clients = args.readers
    args.history = "single"
    os.environ["PL_READER_ISOLATION"] = args.isolation
    measure = runpy.run_path("docs/evidence/perf/consumer-drain-20261204/measure.py")
    if args.batched_repeat and args.mode != "repeat":
        p.error("--batched-repeat requires --mode repeat")
    if args.batched_repeat:
        measure["measure"](args, repeat_cases=((64, 256), (64, 8192)))
    else:
        measure["measure"](args)
    identity = json.loads((args.output / "identity.json").read_text())
    identity["isolation"] = args.isolation
    if args.batched_repeat:
        identity["repeat_cases"] = [[64, 256], [64, 8192]]
    identity["driver_builds"] = {
        name: json.loads((args.readers / (name + ".json")).read_text())
        for name in ("published", "before", "candidate", "peers")
        if (args.readers / (name + ".json")).exists()
    }
    (args.output / "identity.json").write_text(json.dumps(identity, indent=2) + "\n")
