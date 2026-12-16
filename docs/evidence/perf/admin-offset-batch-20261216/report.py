"""Summarize warm public calls. Resample the same 16-call blocks within each JVM run."""
from collections import Counter
import csv
import gzip
import json
from pathlib import Path
import sys

import numpy as np

path = Path(sys.argv[1])
with (gzip.open if path.suffix == ".gz" else open)(path, "rt") as f:
    rows = list(csv.DictReader(f))
names = ("before", "after", "java")
expected = {(trial, phase, block, name, i) for trial in range(2)
            for phase in ("warmup", "serial", "fixed")
            for block in range(1 if phase == "warmup" else 24)
            for name in names for i in range(120 if phase == "warmup" else 16)}
# Per block, keep total serial time and verified latencies including queueing.
durations = np.empty((3, 48))
latencies = np.empty((3, 48, 16))
api = np.empty((3, 48, 16))
order = {}
previous = {}
for row in rows:
    trial, block, i = (int(row[k]) for k in ("trial", "block", "call"))
    phase, name = row["phase"], row["reader"]
    expected.remove((trial, phase, block, name, i))
    n = names.index(name)
    b = trial * 24 + block
    start, sent, elapsed, end = (int(row[k + "_ns"]) for k in
                                 ("target", "sent", "api", "verified"))
    key = trial, phase, block, name
    if start < previous.get(key, 0) and phase != "fixed":
        raise ValueError("unexpected clock reversal")
    if sent < previous.get(key, 0):
        raise ValueError("concurrent calls")
    previous[key] = end
    position = int(row["position"])
    if order.setdefault((trial, phase, block, position), name) != name:
        raise ValueError("reader changed within block")
    if not 0 <= start <= sent <= end - elapsed < end:
        raise ValueError(row)
    if phase == "serial" and i == 15:
        durations[n, b] = end
    if phase == "fixed":
        if start != i * 10_000_000:
            raise ValueError(row)
        latencies[n, b, i] = (end - start) / 1e6
        api[n, b, i] = elapsed / 1e6
if expected:
    raise ValueError("missing samples")

for trial in range(2):
    for phase in ("serial", "fixed"):
        counts = Counter(tuple(order[trial, phase, block, i] for i in range(3))
                         for block in range(24))
        if len(counts) != 6 or set(counts.values()) != {4}:
            raise ValueError("unbalanced reader order")


def scores(index):
    rate = 16 * 64 * 1e9 / durations[:, index].mean(axis=-1)
    values = {"serial_offsets_per_s": rate}
    for prefix, data in (("fixed", latencies), ("service", api)):
        for p, pct in zip((50, 95, 99), np.percentile(
                data[:, index], (50, 95, 99), axis=(-2, -1), method="inverted_cdf")):
            values[f"{prefix}_p{p}_ms"] = pct
    return values


trials = [scores(np.arange(i * 24, (i + 1) * 24)) for i in range(2)]
point = scores(np.arange(48))
rng = np.random.default_rng(711)
sample = np.hstack([rng.integers(24, size=(4000, 24)) + 24 * trial for trial in range(2)])
boot = scores(sample)
result = {}
for metric, values in point.items():
    d = {name: round(float(value), 5) for name, value in zip(names, values)}
    for peer in (0, 2):
        ratio = boot[metric][1] / boot[metric][peer]
        ci = np.percentile(ratio, [2.5, 97.5])
        d["after_over_" + names[peer]] = [round(float(v), 5) for v in
                                           (values[1] / values[peer], *ci)]
    d["per_trial_before_after_java"] = [t[metric].round(5).tolist() for t in trials]
    result[metric] = d
print(json.dumps(result, indent=2))
