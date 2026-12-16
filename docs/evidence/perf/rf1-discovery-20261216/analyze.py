"""Validate each schedule and resample complete paired blocks with replacement."""
import csv
import gzip
import json
import sys
import numpy as np

names = ("before", "after", "apache")
orders = ("012", "210", "120", "021", "201", "102")
path = sys.argv[1] if len(sys.argv) > 1 else "timings.csv"
with (gzip.open(path, "rt") if path.endswith(".gz") else open(path)) as f:
    rows = list(csv.DictReader(f))
grid = any(r["phase"] == "100" for r in rows)
phases = ([("warmup", 6), ("100", 12), ("200", 12), ("300", 12), ("400", 12)]
          if grid else [("warmup", 3), ("paced", 24), ("serial", 24)])
if grid and rows[6 * 3 * 60]["phase"] == "400":
    phases[1:] = phases[:0:-1]
samples = 60 if grid else 10
assert len(rows) == sum(n for _, n in phases) * 3 * samples
blocks = phases[1][1]
draws = np.random.default_rng(1242).integers(0, blocks, size=(4000, blocks))
summary = {}
last = 0
index = 0

for phase, count in phases:
    step = 1_000_000_000 // int(phase) if phase.isdigit() else 40_000_000 if phase == "paced" else 0
    times = {name: np.empty((count, samples), dtype=np.int64) for name in names}
    elapsed = {name: np.empty(count, dtype=np.int64) for name in names}
    for block in range(count):
        for slot, peer in enumerate(orders[block % 6]):
            name = names[int(peer)]
            for sample in range(samples):
                r = rows[index]
                index += 1
                assert (phase, block, slot, name, sample) == (
                    r["phase"], int(r["block"]), int(r["slot"]), r["peer"], int(r["sample"]))
                due, start, end, closed = (int(r[k + "_ns"]) for k in
                                           ("scheduled", "start", "verified", "closed"))
                assert last <= start < end <= closed and due <= start
                if not sample:
                    first = due
                if step:
                    assert due == first + step * sample
                else:
                    assert due == start
                times[name][block, sample] = end - due
                last = closed
            elapsed[name][block] = max(closed - first, step * samples)
    if phase == "warmup":
        continue
    metrics = {}
    if phase == "serial" or grid:
        work = samples * count * 1e9
        metrics["calls_per_second"] = {
            name: np.r_[work / e.sum(), work / e[draws].sum(axis=1)]
            for name, e in elapsed.items()}
    for pct in (50, 99):
        metrics[f"p{pct}_ms"] = {}
        for name, t in times.items():
            point = np.percentile(t, pct, method="inverted_cdf")
            resampled = np.percentile(t[draws], pct, axis=(1, 2), method="inverted_cdf")
            metrics[f"p{pct}_ms"][name] = np.r_[point, resampled] / 1e6
    summary[phase] = {}
    for metric, values in metrics.items():
        for peer in ("before", "apache"):
            values["after_over_" + peer] = values["after"] / values[peer]
        summary[phase][metric] = {
            key: np.round(np.r_[v[0], np.quantile(v[1:], [.025, .975])], 6).tolist()
            for key, v in values.items()}
print(json.dumps(summary, indent=2))
