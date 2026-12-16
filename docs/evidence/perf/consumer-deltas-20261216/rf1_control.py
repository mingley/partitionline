"""Recheck the 64-record uncommitted RF1 cell with duplicate Rust readers."""
from itertools import permutations
import json
import os
from pathlib import Path
import random
import runpy
import sys
import time

from history import COUNT, populate, verify_one
from live import children, PAGE, POLL
from summarize import paired

NAMES = ("before", "after", "before-copy", "after-copy")


def plan():
    orders = list(permutations(NAMES))
    random.Random(94411).shuffle(orders)
    for block in range(-2, 24):
        for name in orders[block]:
            yield block, name


def run(drivers, operator, bindir, work, cpu):
    from verify import broker
    api = runpy.run_path(str(drivers / "run.py"))
    os.environ["PL_READER_ISOLATION"] = "read_uncommitted"
    prior = children()
    with broker(work, operator) as addr:
        pid, = children() - prior
        stamp = time.time_ns() // 1_000_000
        populate(addr, stamp)
        readers = {}
        try:
            for name in NAMES:
                cmd = ["taskset", "-c", cpu, bindir / name.removesuffix("-copy"), addr]
                readers[name] = api["Reader"](cmd, work / f"{name}.log")
            for block, name in plan():
                row = api["scan"](readers[name], pid, "delta-small", PAGE,
                                  count=COUNT, limit=POLL, lifecycle_timeout=25)
                print(json.dumps(dict(block=block, client=name, **row)), flush=True)
        finally:
            codes = []
            for reader in readers.values():
                codes.append(reader.stop(interrupted=False))
                reader.log.close()
            if any(codes):
                raise RuntimeError(codes)
    print(json.dumps(verify_one("rf1", work / "data", stamp)))


def report():
    data = {name: [] for name in NAMES}
    for expected in plan():
        row = json.loads(next(sys.stdin))
        assert (row["block"], row["client"]) == expected and row["outcome"] == "verified"
        assert sum(row["poll_records"]) == row["records"] == COUNT
        assert 0 < row["first_ns"] <= row["scan_ns"] <= row["lifecycle_ns"]
        assert min(row["poll_records"]) >= 0 and max(row["poll_records"]) <= POLL
        if row["block"] >= 0:
            data[row["client"]].append(row)
    layout = json.loads(next(sys.stdin))["delta-small"]
    assert layout["batches"] == 512 and layout["records_per_batch"] == 64
    assert next(sys.stdin, None) is None
    rng = random.Random(95419)
    draws = [rng.choices(range(24), k=24) for _ in range(5000)]
    print("Candidate / reference rate, reference / candidate p50 scan time, paired 95% intervals")
    for a, b in (("before", "after"), ("before-copy", "after-copy"),
                 ("before", "before-copy"), ("after", "after-copy")):
        print(b, "vs", a, paired(data[a], data[b], draws))


if __name__ == "__main__":
    if not __debug__:
        raise SystemExit("enable Python assertions")
    if len(sys.argv) == 1:
        report()
    else:
        run(*map(Path, sys.argv[1:5]), sys.argv[5])
