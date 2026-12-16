"""Verify the complete call schedule and compute paired within-run intervals."""
import csv
import gzip
import json
import math
from pathlib import Path
import sys

import numpy as np

from bench import BLOCKS, CASES, PEERS, REPS, plan


def load(path):
    samples = {(role, n, p): np.empty((BLOCKS, REPS), dtype=np.int64)
               for role, n in CASES for p in PEERS}
    with gzip.open(path, "rt") as f:
        rows = csv.reader(f)
        assert next(rows) == ["block", "api", "partitions", "peer", "rep", "ns"]
        for block, role, n, peer in plan():
            for i in range(REPS):
                b, a, count, p, rep, ns = next(rows)
                assert (int(b), a, int(count), p, int(rep)) == (block, role, n, peer, i)
                assert int(ns) > 0
                samples[role, n, peer][block, i] = int(ns)
        assert next(rows, None) is None
    return samples


def stats(samples, draws, n):
    values = samples[draws].reshape(len(draws), -1)
    rates = n * BLOCKS * REPS * 1e9 / values.sum(axis=1)
    indexes = [math.ceil(q * BLOCKS * REPS / 100) - 1 for q in (50, 99)]
    values.partition(indexes, axis=1)
    return np.column_stack((rates, values[:, indexes] / 1000))


def bounds(data, ratio=False):
    endpoints = np.quantile(data[1:], [0.025, 0.975], axis=0, method="nearest")
    labels = ("rate", "p50", "p99") if ratio else ("offsets_per_call_second", "p50_us", "p99_us")
    return {k: [round(float(x), 4) for x in triple]
            for k, triple in zip(labels, np.vstack((data[0], endpoints)).T)}


def analyze(path):
    samples = load(path)
    rng = np.random.default_rng(4807)
    draws = np.vstack((np.arange(BLOCKS), rng.integers(0, BLOCKS, size=(4000, BLOCKS))))
    out = {}
    for role, n in CASES:
        data = {p: stats(samples[role, n, p], draws, n) for p in PEERS}
        cell = {p: bounds(v) for p, v in data.items()}
        for peer in ("before", "control"):
            cell["after_over_" + peer] = bounds(data["after"] / data[peer], True)
        out[f"{role}-{n}"] = cell
    return out


if __name__ == "__main__":
    paths = [Path(s) for s in sys.argv[1:]]
    if not paths:
        paths = sorted(Path(__file__).resolve().parent.glob("cpu-*.csv.gz"))
    assert paths and len({p.name for p in paths}) == len(paths)
    print(json.dumps({p.name: analyze(p) for p in paths}, indent=2))
