"""Validate paced.rs CSV and resample complete process blocks within each CPU."""
import csv
from itertools import chain
from math import ceil
from pathlib import Path
from random import Random
import runpy
from statistics import median
import sys

if not __debug__:
    raise SystemExit("enable Python assertions")
study = runpy.run_path(str(Path(__file__).resolve().parent.parent / "consumer-paused-20261216" / "drain.py"))
labels = study["LABELS"]
period = 20_000_000
blocks = range(24)
groups = {cpu: {label: [] for label in labels} for cpu in (4, 1)}
rows = csv.reader(sys.stdin)
assert next(rows) == "block cpu position label round warmup due_ns start_ns first_ns scan_ns cpu_ns wait_ns".split()
for block, cpu, position, label in study["plan"]():
    samples = []
    end = 0
    for i in range(12):
        row = next(rows)
        assert row[:4] == [str(block), str(cpu), str(position), label], rows.line_num
        index, warm, due, start, first, scan, cost, wait = map(int, row[4:])
        assert (index, warm, due) == (i, int(i < 3), i * period), rows.line_num
        assert start >= max(due, end) and 0 < first <= scan, rows.line_num
        assert (cost, wait) == (-1, -1) or min(cost, wait) >= 0, rows.line_num
        end = start + scan
        if not warm:
            samples.append((scan, end - due, first, scan - first, cost, wait, start - due))
    assert len(groups[cpu][label]) == block and len(samples) == 9
    groups[cpu][label].append(tuple(zip(*samples)))
assert next(rows, None) is None


def quantiles(values):
    ordered = sorted(values)
    return median(ordered), ordered[ceil(0.99 * len(ordered)) - 1]


def report(data, names):
    print(f"  {names[0]} with copy")
    for j, metric in enumerate(("scan", "scheduled", "first", "remaining", "cpu", "wait", "start delay")):
        values = [v for name in names for row in data[name] for v in row[j] if v >= 0]
        if not values:
            print(f"    {metric:<12} unavailable")
            continue
        p50, p99 = quantiles(values)
        print(f"    {metric:<12} {p50/1e6:8.3f} {p99/1e6:8.3f} ms  n={len(values)}")
        if metric in ("scheduled", "start delay"):
            print(f"      over 20 ms: {sum(v > period for v in values)}")


def compare(data, left, right):
    # Same block draw for both builds, both copies and both clocks.
    def stats(draw, names):
        return tuple(q for j in (0, 1) for q in quantiles(chain.from_iterable(
            data[name][b][j] for b in draw for name in names)))

    def ratios(draw):
        return tuple(x / y for x, y in zip(stats(draw, left), stats(draw, right)))

    rng = Random(16902)
    draws = [ratios(rng.choices(blocks, k=len(blocks))) for _ in range(5000)]
    print(f"  {'+'.join(left)} / {'+'.join(right)}")
    for name, point, samples in zip(("scan p50", "scan p99", "scheduled p50", "scheduled p99"),
                                    ratios(blocks), zip(*draws)):
        values = sorted(samples)
        print(f"    {name:<14} {point:.3f} [{values[124]:.3f}, {values[4874]:.3f}]")


print("Times show median and nearest-rank p99. Ratios include paired 95% intervals from 5,000 block draws.")
for cpu, data in groups.items():
    assert all(len(runs) == len(blocks) for runs in data.values())
    print(f"CPU {cpu}")
    before, after = labels[::2], labels[1::2]
    report(data, before)
    report(data, after)
    compare(data, before, after)
    for first, copy in (before, after):
        compare(data, (first,), (copy,))
