"""Compare identical Fetch v6 RPCs and hash every complete batch against the stopped disk logs."""
import argparse
import gzip
import json
import os
from pathlib import Path
import sys

from prepare import EVIDENCE, HISTORIES, save, verify_stopped
sys.path.insert(0, str(EVIDENCE / "capped-consumer-20261204"))
from wire import scan, serve_copies


def run(args):
    source = args.results.resolve()
    layout = verify_stopped(source)
    cases = [(batch, page) for batch in HISTORIES for page in (65_536, 1_048_576)]
    with serve_copies(args) as (addresses, _), gzip.open(args.output / "wire.jsonl.gz", "xt") as out:
        for repeat in range(-args.warmups, args.rounds):
            for slot in range(len(cases)):
                ix = (slot + repeat + args.phase) % len(cases)
                batch, page = cases[ix]
                topic = f"catchup-b{batch}"
                peers = ("rf1", "apache") if (repeat + ix + args.phase) % 2 == 0 else ("apache", "rf1")
                for position, peer in enumerate(peers):
                    row = scan(addresses[peer], topic, HISTORIES[batch], page)
                    disk = layout[peer][topic]
                    if row["batch_sha256"] != disk["sha256"] or row["record_bytes"] != disk["bytes"]:
                        raise ValueError(f"{peer} returned different bytes for {topic}")
                    row.update(phase=args.phase, repeat=repeat, peer=peer, position=position,
                               batch=batch, page=page, verified_records=HISTORIES[batch])
                    out.write(json.dumps(row, separators=(",", ":")) + "\n")
    save(args.output / "control.json", {"phase": args.phase, "rounds": args.rounds, "warmups": args.warmups,
         "client_cpu": args.client_cpu, "broker_cpu": args.broker_cpu})


if __name__ == "__main__":
    arg = argparse.ArgumentParser(description=__doc__)
    for key in ("kafka", "operator", "results", "output"):
        arg.add_argument("--" + key, type=Path, required=True)
    for key in ("phase", "broker-cpu", "client-cpu", "rounds", "warmups"):
        arg.add_argument("--" + key, type=int, required=True)
    args = arg.parse_args()
    if (not __debug__ or args.broker_cpu == args.client_cpu or not {args.broker_cpu, args.client_cpu} <= os.sched_getaffinity(0)
            or args.rounds < 1 or args.warmups < 0 or args.phase < 0):
        arg.error("enable assertions, use two distinct available CPUs and supply valid phase counts")
    run(args)
