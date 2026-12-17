"""Public Consumer::end_offsets on two remote leaders and a fixed test broker."""
from contextlib import ExitStack
import csv
import gzip
from itertools import permutations
import json
from math import ceil
import os
from pathlib import Path
from random import Random
from statistics import median
from subprocess import Popen, PIPE
import sys
from time import monotonic_ns, sleep

PEERS = ("before", "after", "copy")
# mode, partitions, scheduled interval (ns), repetitions per block
CASES = (("warm", 2, 0, 6), ("warm", 1024, 0, 6), ("fresh", 2, 0, 6),
         ("warm", 1024, 5_000_000, 16))
HEADER = ("block", "case", "peer", "rep", "call_ns", "allocations", "bytes", "lateness_ns", "total_ns")
BLOCKS = 24


def plan(cpu):
    rng = Random(3612 + cpu)
    orders = [list(permutations(PEERS)) * (BLOCKS // 6) for _ in CASES]
    for order in orders:
        rng.shuffle(order)
    for block in range(BLOCKS):
        for case in rng.sample(range(len(CASES)), len(CASES)):
            for peer in orders[case][block]:
                for rep in range(CASES[case][3]):
                    yield block, case, peer, rep


def expected():
    calls = parts = fresh = 0
    for mode, n, _, reps in CASES:
        qty = (3 + BLOCKS * reps) * len(PEERS)
        calls += qty
        parts += qty * (n // 2)
        if mode == "fresh":
            fresh += qty
    return [calls, calls, parts, parts, 3 * (fresh + len(PEERS)), 0]


def send(process, command):
    print(command, file=process.stdin, flush=True)
    return [int(n) for n in process.stdout.readline().split(",")]


def run(folder, builds, cpu):
    def process(*args):
        return Popen(args, stdin=PIPE, stdout=PIPE, text=True)

    os.sched_setaffinity(0, {cpu - 1})
    with process(builds / "before/fixture") as broker, ExitStack() as stack:
        addr = broker.stdout.readline().strip()
        assert addr.startswith("127.0.0.1:")
        os.sched_setaffinity(0, {cpu})
        readers = {}
        for name in PEERS:
            path = builds / ("before" if name == "before" else "after") / "reader"
            readers[name] = stack.enter_context(process(path, addr))
            assert readers[name].stdout.readline().strip() == "ready"
        os.sched_setaffinity(0, {2})
        for proc in readers.values():
            for mode, n, _, _ in CASES:
                for _ in range(3):
                    send(proc, f"{mode} {n}")
        rows = []
        for block, case, name, rep in plan(cpu):
            mode, n, spacing, _ = CASES[case]
            if rep == 0:
                start = monotonic_ns() + spacing
            scheduled = start + spacing * rep
            if spacing:
                remaining = scheduled - monotonic_ns()
                if remaining > 0:
                    sleep(remaining / 1e9)
            else:
                scheduled = monotonic_ns()
            sent = monotonic_ns()
            call, allocs, size = send(readers[name], f"{mode} {n}")
            total = monotonic_ns() - scheduled
            rows.append((block, case, name, rep, call, allocs, size, sent - scheduled, total))
        for proc in readers.values():
            proc.stdin.close()
            assert proc.wait(10) == 0
        summary = send(broker, "snapshot")
        broker.stdin.close()
        assert broker.wait(10) == 0
        assert summary == expected(), (summary, expected())
    (folder / f"server-{cpu}.json").write_text(json.dumps(summary) + "\n")
    with gzip.open(folder / f"cpu-{cpu}.csv.gz", "xt", newline="") as stream:
        writer = csv.writer(stream)
        writer.writerow(HEADER)
        writer.writerows(rows)


def stats(samples):
    values = sorted(samples)
    return median(values), values[ceil(.99 * len(values)) - 1]


def verify(folder, cpu):
    assert json.loads((folder / f"server-{cpu}.json").read_text()) == expected()
    cases = [{name: [[] for _ in range(BLOCKS)] for name in PEERS} for _ in CASES]
    with gzip.open(folder / f"cpu-{cpu}.csv.gz", "rt") as stream:
        reader = csv.reader(stream)
        assert tuple(next(reader)) == HEADER
        for (block, case, name, rep), row in zip(plan(cpu), reader, strict=True):
            assert row[:4] == [str(block), str(case), name, str(rep)]
            call, allocs, size, late, total = map(int, row[4:])
            assert late >= 0 and 0 < call <= total - late and 0 < allocs <= size
            spacing = CASES[case][2]
            if spacing and rep:
                assert late + spacing >= previous
            previous = total
            cases[case][name][block].append((total if spacing else call, allocs, size))

    rng = Random(801)
    draws = [rng.choices(range(BLOCKS), k=BLOCKS) for _ in range(2000)]
    for (mode, n, spacing, reps), cells in zip(CASES, cases, strict=True):
        print(f"CPU {cpu} {mode} {n} spacing_ns={spacing} samples={BLOCKS * reps}/process")
        for name in PEERS:
            times, counts, sizes = zip(*(row for block in cells[name] for row in block))
            assert len(times) == BLOCKS * reps
            print(name, "p50/p99 us", *(round(x / 1e3, 2) for x in stats(times)),
                  "p50 allocations/bytes", median(counts), median(sizes),
                  "misses", sum(x > spacing for x in times) if spacing else "-")

        def ratio(indices):
            a, b, c = [stats(row[0] for j in indices for row in cells[p][j]) for p in PEERS]
            return a[0]/b[0], a[1]/b[1], b[0]/c[0], b[1]/c[1]

        intervals = list(zip(*(ratio(ids) for ids in draws)))
        for label, point, samples in zip(("old/new p50", "old/new p99", "new/copy p50", "new/copy p99"),
                                         ratio(range(BLOCKS)), intervals, strict=True):
            distribution = sorted(samples)
            print(label, f"{point:.3f} [{distribution[49]:.3f}, {distribution[1949]:.3f}]")


if __name__ == "__main__":
    if not __debug__ or len(sys.argv) not in (2, 3):
        raise SystemExit("Use python3 study.py folder [builds] with assertions on")
    dest = Path(sys.argv[1])
    if len(sys.argv) == 3:
        dest.mkdir()
        for placement in (4, 1):
            run(dest, Path(sys.argv[2]).resolve(), placement)
    for placement in (4, 1):
        verify(dest, placement)
