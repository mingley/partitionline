"""Timed public reads on a fixed Apache server with scheduled arrivals."""
import argparse
from contextlib import ExitStack
import gzip
import itertools
import json
import os
from pathlib import Path
import random
import runpy
import time

PERF = Path("docs/evidence/perf")
MEASURE = runpy.run_path(str(PERF / "consumer-drain-20261204/measure.py"))
STUDY = MEASURE["study"]
READERS = ("before", "candidate", "java", "librdkafka")
PERIOD = 100_000_000


def run(args):
    if not __debug__ or args.broker_cpu == args.client_cpu:
        raise ValueError("enable assertions and provide two distinct CPUs")
    layout = MEASURE["single"]["verify_stopped"](args.results)
    assert json.loads(json.dumps(layout)) == json.loads((args.results / "layout.json").read_text())
    assert "log.retention.ms=-1" in (args.results / "server.properties").read_text().splitlines()
    os.environ["PL_READER_ISOLATION"] = "read_committed"
    commands = {name: [args.readers / "bin" / name] for name in READERS if name != "java"}
    commands["java"] = ["java", "-Xms96m", "-Xmx128m", "-cp",
                        f"{args.readers}/java:{args.kafka}/libs/*", "Readback"]
    files = {name: cmd[0] for name, cmd in commands.items() if name != "java"}
    files.update(java=args.readers / "java/Readback.class",
                 java_jar=args.kafka / "libs/kafka-clients-4.4.0.jar",
                 layout=args.results / "layout.json")
    orders = list(itertools.permutations(READERS))
    random.Random(12594).shuffle(orders)
    with MEASURE["serve_copies"](args) as (addresses, brokers), ExitStack() as stack:
        info = dict(sha256={n: MEASURE["sha"](p) for n, p in files.items()},
                    broker_cpu=args.broker_cpu, client_cpu=args.client_cpu,
                    phase=args.phase, isolation="read_committed", broker="apache",
                    topic="catchup-b64", count=262144, page=1048576, cap=8192, period_ns=PERIOD)
        (args.output / "identity.json").write_text(json.dumps(info, indent=2) + "\n")
        readers = {}
        for name, cmd in commands.items():
            r = STUDY["Reader"](["taskset", "-c", str(args.client_cpu), *cmd, addresses["apache"]],
                                args.output / (name + ".log"))
            readers[name] = r
            stack.callback(r.stop, False)
        with gzip.open(args.output / "paced.jsonl.gz", "wt") as log:
            for block in range(-1, 12):
                order = READERS if block < 0 else orders[2 * block + args.phase]
                for position, name in enumerate(order):
                    # A serial caller can fall behind. Never move the next deadline to hide it.
                    origin = time.monotonic_ns()
                    for index in range(10):
                        due = origin + index * PERIOD
                        while (remaining := due - time.monotonic_ns()) > 0:
                            time.sleep(remaining / 1e9)
                        start = time.monotonic_ns()
                        result = STUDY["scan"](readers[name], brokers["apache"].pid, info["topic"],
                                               info["page"], count=info["count"], limit=info["cap"],
                                               lifecycle_timeout=35)
                        end = time.monotonic_ns()
                        row = dict(block=block, client=name, position=position, index=index,
                                   due=due, start=start, end=end, result=result)
                        print(json.dumps(row, separators=(",", ":")), file=log)
                        assert result["outcome"] == "verified"
                    log.flush()
                print(f"phase {args.phase} completed block {block}", flush=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    for flag in ("results", "output", "kafka", "operator", "readers"):
        parser.add_argument("--" + flag, type=lambda s: Path(s).resolve(), required=True)
    for flag in ("phase", "broker-cpu", "client-cpu"):
        parser.add_argument("--" + flag, type=int, required=True)
    args = parser.parse_args()
    assert args.phase in (0, 1)
    run(args)
