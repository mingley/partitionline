"""Measure complete warm 1,024-key commands against a fixed arrival schedule."""
from contextlib import ExitStack
import argparse
import csv
import gzip
import itertools
from math import ceil
import os
from pathlib import Path
from random import Random
from statistics import median
import subprocess
import sys
from time import monotonic_ns, sleep

os.environ.setdefault("K", str(Path.cwd()))
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from offsets import broker, connect

PEERS = ("before", "after", "copy")
BLOCKS, REPS = 24, 48
CASE = "warm 1024"
FIELDS = ("block", "position", "peer", "rep", "lateness_ns", "total_ns",
          "lookup_ns", "poll_ns", "longest_ns", "polls")


def plan(cpu):
    order = list(itertools.permutations(PEERS)) * (BLOCKS // 6)
    Random(902 + cpu).shuffle(order)
    for block, names in enumerate(order):
        for pos, name in enumerate(names):
            for rep in range(REPS):
                yield block, pos, name, rep


def run(dest, operator, before, after, cpu, step):
    os.sched_setaffinity(0, {cpu - 1})
    with broker(dest / f"rf1-{cpu}", operator) as addr, ExitStack() as stack:
        os.sched_setaffinity(0, {cpu})
        subprocess.run([before, addr, "create"], check=True, timeout=45)
        clients = {name: stack.enter_context(connect(before if name == "before" else after, addr))
                   for name in PEERS}
        os.sched_setaffinity(0, {2})
        for query in clients.values():
            for _ in range(6):
                query(CASE)
        rows = []
        start = 0
        for block, pos, name, rep in plan(cpu):
            if rep == 0:
                start = monotonic_ns() + step
            scheduled = start + rep * step
            delay = scheduled - monotonic_ns()
            if delay > 0:
                sleep(delay / 1e9)
            sent = monotonic_ns()
            sample = clients[name](CASE)
            done = monotonic_ns()
            rows.append((block, pos, name, rep, sent - scheduled, done - scheduled, *sample))
    with gzip.open(dest / f"pace-{cpu}.csv.gz", "xt", newline="") as out:
        writer = csv.writer(out)
        writer.writerow(FIELDS)
        writer.writerows(rows)
    print(cpu, len(rows), "commands", len(rows) * 1024, "checked keys", flush=True)


def main(operator, before, after, dest, step):
    dest.mkdir()
    for cpu in (4, 1):
        run(dest, operator, before, after, cpu, step)


def stats(rows, ids):
    samples = sorted(t for i in ids for t in rows[i])
    return median(samples), samples[ceil(.99 * len(samples)) - 1]


def report(root, cpu, step):
    pairs = {(p, k): [[] for _ in range(BLOCKS)] for p in PEERS for k in ("total_ns", "lookup_ns")}
    with gzip.open(root / f"pace-{cpu}.csv.gz", "rt") as src:
        table = csv.DictReader(src)
        assert tuple(table.fieldnames) == FIELDS
        for expected, row in zip(plan(cpu), table, strict=True):
            block, pos, name, rep = expected
            assert (int(row["block"]), int(row["position"]), row["peer"], int(row["rep"])) == expected
            late, elapsed, query, poll, longest, calls = (int(row[k]) for k in FIELDS[4:])
            assert late >= 0 and elapsed - late >= query >= poll >= longest > 0 and calls > 0
            totals = pairs[name, "total_ns"][block]
            if rep:
                assert late + step >= totals[-1]
            totals.append(elapsed)
            pairs[name, "lookup_ns"][block].append(query)
    print(f"CPU {cpu}, {1_000_000_000 // step}/s within each 48-command series, {BLOCKS * REPS} commands per process")
    rng = Random(19404)
    draws = [rng.choices(range(BLOCKS), k=BLOCKS) for _ in range(2000)]
    for k in ("total_ns", "lookup_ns"):
        points, boot = {}, {}
        for name in PEERS:
            cell = pairs[name, k]
            assert all(len(block) == REPS for block in cell)
            points[name] = stats(cell, range(BLOCKS))
            boot[name] = [stats(cell, ids) for ids in draws]
            late = sum(t > step for block in cell for t in block)
            print(k, name, "p50/p99 us", *(f"{t/1000:.1f}" for t in points[name]), f"over {step // 1_000_000}ms", late)
        for a, b in (("before", "after"), ("before", "copy"), ("after", "copy")):
            for i, q in enumerate(("p50", "p99")):
                ratios = sorted(x[i] / y[i] for x, y in zip(boot[a], boot[b]))
                print(k, q, a + "/" + b, f"{points[a][i]/points[b][i]:.3f} "
                      f"[{ratios[49]:.3f},{ratios[1949]:.3f}]")


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("enable assertions")
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--rate", type=int, choices=(100, 200), default=200)
    parser.add_argument("paths", nargs="+", type=Path, help="DIR or OPERATOR BEFORE AFTER FRESH_DIR")
    args = parser.parse_args()
    spacing = 1_000_000_000 // args.rate
    if len(args.paths) == 1:
        for cpu in (4, 1):
            report(args.paths[0], cpu, spacing)
    elif len(args.paths) == 4:
        main(*(p.resolve() for p in args.paths), spacing)
    else:
        parser.error("provide DIR or OPERATOR BEFORE AFTER FRESH_DIR")
