"""Validate drain.py CSV and bootstrap each CPU's 24 paired process blocks separately."""
import csv
from itertools import chain
from math import ceil
from pathlib import Path
from random import Random
import runpy
from statistics import median
import sys

study = runpy.run_path(str(Path(__file__).with_name("drain.py")))
labels = study["LABELS"]
groups = {cpu: {name: [] for name in labels} for cpu in (4, 1)}
if not __debug__:
    raise SystemExit("enable Python assertions")
rows = csv.DictReader(sys.stdin)
for block, cpu, position, label in study["plan"]():
    row = next(rows)
    assert [int(row[k]) for k in ("block", "cpu", "position")] == [block, cpu, position]
    assert row["label"] == label and not row.get(None)
    samples = [int(row[f"scan{i}_ns"]) for i in range(9)]
    assert min(samples) > 0 and int(row["wall_ns"]) >= sum(samples)
    assert int(row["cpu_us"]) > 0
    groups[cpu][label].append((samples, int(row["cpu_us"])))
assert next(rows, None) is None


def stats(draw, names):
    runs = [data[name][i] for name in names for i in draw]
    times = sorted(chain.from_iterable(r[0] for r in runs))
    return median(times)/1e6, times[ceil(0.99*len(times))-1]/1e6, median(r[1] for r in runs)/1e3


for cpu, data in groups.items():
    print("CPU", cpu, "scan median, p99, process CPU median (ms)")
    for names in (labels[::2], labels[1::2]):
        print(names[0], *(round(x, 3) for x in stats(range(24), names)))
    for a, b in ((labels[::2], labels[1::2]), ((labels[0],), (labels[2],)),
                 ((labels[1],), (labels[3],))):
        def ratios(blocks):
            return tuple(x/y for x, y in zip(stats(blocks, a), stats(blocks, b)))

        rng = Random(16902)
        draws = [ratios(rng.choices(range(24), k=24)) for _ in range(5000)]
        result = []
        for point, values in zip(ratios(range(24)), zip(*draws)):
            values = sorted(values)
            result.append(f"{point:.3f} [{values[124]:.3f}, {values[4874]:.3f}]")
        print(a, "/", b, *result)
