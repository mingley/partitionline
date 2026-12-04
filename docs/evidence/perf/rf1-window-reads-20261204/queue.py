"""Diagnose a slow librdkafka poll with the same native consumer on both fixed servers."""

import argparse
import contextlib
import gzip
import hashlib
import itertools
import json
import os
from pathlib import Path
import runpy

HERE = Path(__file__).resolve().parent
DRIVER = runpy.run_path(str(HERE.parent / "capped-consumer-20261204/wire.py"))
MODES = ("plain", "logged", "logged_10ms")
COUNT = 262_144


def capture(args):
    if not __debug__ or args.broker_cpu == args.client_cpu or args.rounds % 6 or args.rounds <= 0:
        raise ValueError("use two separate CPUs and a positive multiple of six rounds")
    if "PL_BENCH_FETCH_QUEUE_BACKOFF_MS" in os.environ:
        raise ValueError("unset the probe's queue backoff in the parent environment")
    output = args.output.resolve()
    study = DRIVER["study"]
    with DRIVER["serve_copies"](args) as (addresses, servers), contextlib.ExitStack() as stack:
        readers = {}
        for peer, address in addresses.items():
            for mode in MODES:
                binary = args.original if mode == "plain" else args.logged
                command = ["taskset", "-c", str(args.client_cpu)]
                if mode == "logged_10ms":
                    command += ["env", "PL_BENCH_FETCH_QUEUE_BACKOFF_MS=10"]
                name = (peer, mode)
                reader = study["Reader"](
                    [*command, str(binary.resolve()), address], output / f"{peer}-{mode}.log"
                )
                stack.callback(reader.log.close)
                stack.callback(reader.stop, False)
                readers[name] = reader
        schedule = list(itertools.product(sorted(servers), MODES))
        with gzip.open(output / "scans.jsonl.gz", "xt") as stream:
            for repeat in range(-2, args.rounds):
                first = (args.phase + repeat) % len(schedule)
                order = schedule[first:] + schedule[:first]
                if (repeat // len(schedule) + args.phase) % 2:
                    order.reverse()
                for position, (peer, mode) in enumerate(order):
                    reader = readers[peer, mode]
                    log_at = reader.log_path.stat().st_size
                    row = study["scan"](
                        reader,
                        servers[peer].pid,
                        "catchup-b64",
                        1048576,
                        count=COUNT,
                        limit=256,
                        lifecycle_timeout=15,
                    )
                    with reader.log_path.open("rb") as log:
                        log.seek(log_at)
                        transitions = [
                            line.decode().strip()
                            for line in log
                            if b"queued.min.messages exceeded" in line
                            or b"queued.max.messages.kbytes exceeded" in line
                        ]
                    row.update(
                        peer=peer,
                        mode=mode,
                        phase=args.phase,
                        repeat=repeat,
                        position=position,
                        queue_log=transitions,
                    )
                    stream.write(json.dumps(row, separators=(",", ":")) + "\n")
    inputs = {
        name: hashlib.sha256(path.read_bytes()).hexdigest()
        for name, path in (
            ("original", args.original),
            ("logged", args.logged),
            ("operator", args.operator),
            ("layout", args.results / "layout.json"),
        )
    }
    (output / "probe.json").write_text(
        json.dumps(
            dict(
                inputs=inputs,
                phase=args.phase,
                rounds=args.rounds,
                broker_cpu=args.broker_cpu,
                client_cpu=args.client_cpu,
            ),
            indent=2,
        )
        + "\n"
    )


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("kafka", "operator", "results", "output", "original", "logged"):
        parser.add_argument("--" + name, type=Path, required=True)
    for name in ("broker-cpu", "client-cpu", "phase", "rounds"):
        parser.add_argument("--" + name, type=int, required=True)
    capture(parser.parse_args())
