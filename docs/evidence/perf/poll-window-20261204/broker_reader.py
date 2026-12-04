"""Time one native librdkafka reader on the six stopped, Java-written RF1 and Apache histories."""

import argparse
import contextlib
import gzip
import hashlib
import json
import os
from pathlib import Path
import runpy
import tempfile


HERE = Path(__file__).resolve().parent
WIRE = runpy.run_path(str(HERE.parent / "capped-consumer-20261204/wire.py"))
STUDY = WIRE["study"]
WIRE_SCAN = runpy.run_path(str(HERE.parent / "rf1-fetch-readback-20261203/compare.py"))["scan"]
TOPICS = [f"fresh-rf1-{i}" for i in range(6)]


def sha(path):
    with path.open("rb") as file:
        return hashlib.file_digest(file, "sha256").hexdigest()


def run(args):
    fresh = args.fresh.resolve()
    layouts = json.loads((fresh / "layout.json").read_text())
    rows = json.loads((fresh / "fresh-trials.json").read_text())
    if len(rows) != 18 or any(row["records"] != 4500 for row in rows):
        raise ValueError("expected six complete fresh histories per broker process")
    if (
        args.rounds < 1
        or args.warmups < 0
        or args.broker_cpu == args.client_cpu
        or not {args.broker_cpu, args.client_cpu} <= os.sched_getaffinity(0)
    ):
        raise ValueError("positive rounds and two available CPUs are required")
    os.environ["PL_READER_ISOLATION"] = "read_uncommitted"
    args.output = args.output.resolve()
    args.output.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(dir=args.output.parent, prefix="broker-reader-input-") as tmp:
        args.results = Path(tmp)
        for src, name in (
            ("candidate-data", "rf1-data"),
            ("apache-data", "apache-data"),
            ("server.properties", "server.properties"),
            ("layout.json", "layout.json"),
        ):
            (args.results / name).symlink_to(fresh / src)
        with WIRE["serve_copies"](args) as (addresses, processes), contextlib.ExitStack() as stack:
            readers = {}
            identity = {
                "phase": args.phase,
                "rounds": args.rounds,
                "warmups": args.warmups,
                "broker_cpu": args.broker_cpu,
                "client_cpu": args.client_cpu,
                "operator": sha(args.operator),
                "reader": sha(args.reader),
                "layout": layouts,
                "fresh_trials_sha256": sha(fresh / "fresh-trials.json"),
                "batches": {},
            }
            for peer, address in addresses.items():
                identity["batches"][peer] = {
                    topic: WIRE_SCAN(address, topic, 4500, 1048576)["batch_sha256"] for topic in TOPICS
                }
                reader = STUDY["Reader"](
                    ["taskset", "-c", str(args.client_cpu), str(args.reader.resolve()), address],
                    args.output / f"{peer}-native.log",
                )
                readers[peer] = reader
                stack.callback(reader.log.close)
                stack.callback(reader.stop, False)
            (args.output / "identity.json").write_text(json.dumps(identity, indent=2) + "\n")
            with gzip.open(args.output / "scans.jsonl.gz", "wt") as output:
                for repeat in range(-args.warmups, args.rounds):
                    for slot in range(len(TOPICS)):
                        topic = TOPICS[(slot + repeat + args.phase) % len(TOPICS)]
                        peers = ("rf1", "apache") if (slot + args.phase) % 2 == 0 else ("apache", "rf1")
                        for order, peer in enumerate(peers):
                            scan = STUDY["scan"](
                                readers[peer],
                                processes[peer].pid,
                                topic,
                                1048576,
                                count=4500,
                                limit=256,
                                lifecycle_timeout=35,
                            )
                            output.write(
                                json.dumps(
                                    dict(
                                        scan,
                                        phase=args.phase,
                                        repeat=repeat,
                                        topic=topic,
                                        broker=peer,
                                        position=order,
                                    )
                                )
                                + "\n"
                            )
                    output.flush()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("fresh", "output", "kafka", "operator", "reader"):
        parser.add_argument("--" + name, required=True, type=Path)
    for name in ("phase", "broker-cpu", "client-cpu"):
        parser.add_argument("--" + name, required=True, type=int)
    parser.add_argument("--rounds", type=int, default=16)
    parser.add_argument("--warmups", type=int, default=2)
    run(parser.parse_args())
