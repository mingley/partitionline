"""Record Fetch application and staging diagnostics separately from uninstrumented scans."""
import argparse
import contextlib
import gzip
import json
from pathlib import Path
import runpy

HERE = Path(__file__).resolve().parent
bench = runpy.run_path(str(HERE.parent / "consumer-drain-20261204/measure.py"))
study = bench["study"]


def profile(args):
    verified = bench["single"]["verify_stopped"](args.results)
    if json.loads(json.dumps(verified)) != json.loads((args.results / "layout.json").read_text()):
        raise ValueError("seed does not match its stopped layout")
    binaries = {"before": args.before, "candidate": args.candidate}
    with bench["serve_copies"](args) as (addresses, processes), contextlib.ExitStack() as stack:
        readers = {}
        for peer, address in addresses.items():
            for name, path in binaries.items():
                log = args.output / f"{peer}-{name}.log"
                reader = study["Reader"](["taskset", "-c", str(args.client_cpu), str(path.resolve()), address], log)
                readers[peer, name] = reader
                stack.callback(reader.log.close)
                stack.callback(reader.stop, False)
        identity = {k: bench["sha"](p) for k, p in dict(binaries, operator=args.operator, layout=args.results/"layout.json").items()}
        (args.output / "identity.json").write_text(json.dumps(identity, indent=2) + "\n")
        with gzip.open(args.output / "stages.jsonl.gz", "wt") as out:
            for repeat in range(-2, args.rounds):
                for peer in addresses:
                    for batch, count in bench["single"]["HISTORIES"].items():
                        for cap in (256, 8192):
                            names = list(binaries)
                            if repeat % 2:
                                names.reverse()
                            for name in names:
                                reader = readers[peer, name]
                                start = reader.log_path.stat().st_size
                                row = study["scan"](reader, processes[peer].pid, f"catchup-b{batch}", 1048576,
                                                    count=count, limit=cap, lifecycle_timeout=35)
                                if row["outcome"] != "verified":
                                    raise ValueError((peer, batch, cap, name, row))
                                with reader.log_path.open() as fd:
                                    fd.seek(start)
                                    lines = [line.split() for line in fd if line.startswith(("apply ", "first-drain "))]
                                page = [[int(value) for value in line[1:]] for line in lines if line[0] == "apply"]
                                stage = [[int(value) for value in line[1:]] for line in lines if line[0] == "first-drain"]
                                if not stage or not page or stage[0][0] != page[0][0] or stage[0][1] != row["poll_records"][0]:
                                    raise ValueError("first Fetch and first capped public delivery do not match")
                                out.write(json.dumps(dict(repeat=repeat, broker=peer, batch=batch, cap=cap, client=name,
                                                          applied=page, staged=stage, first_ns=row["first_ns"], scan_ns=row["scan_ns"])) + "\n")
                print("completed diagnostic round", repeat, flush=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("results", "output", "operator", "kafka", "before", "candidate"):
        parser.add_argument("--" + name, type=Path, required=True)
    for name in ("broker-cpu", "client-cpu", "rounds"):
        parser.add_argument("--" + name, type=int, required=True)
    args = parser.parse_args()
    if args.rounds < 1 or args.broker_cpu == args.client_cpu:
        parser.error("use separate CPUs and a positive round count")
    profile(args)
