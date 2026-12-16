"""Recompute one estimate per peer, rate and CPU placement. No cross-rate pooling."""
import csv
import gzip
import json
import math
from pathlib import Path
import sys

import numpy as np

from timing import CALLS, PEERS, RATES, ROUNDS, schedule


def load(path):
    samples = {(p, r): np.empty((ROUNDS, CALLS), dtype=np.int64) for p in PEERS for r in RATES}
    gap = {k: 0 for k in samples}
    with gzip.open(path, "rt") as f:
        rows = csv.reader(f)
        assert next(rows) == ["block", "rate", "peer", "i", "due_ns", "start_ns", "end_ns"]
        for n, rate, label in schedule():
            previous = 0
            for i in range(CALLS):
                block, r, peer, seq, due, start, end = next(rows)
                assert (int(block), int(r), peer, int(seq)) == (n, rate, label, i)
                due, start, end = int(due), int(start), int(end)
                assert due == i * (1_000_000_000 // rate)
                assert previous <= start < end and due <= start
                gap[label, rate] = max(gap[label, rate], start - max(due, previous))
                samples[label, rate][n, i] = end - due
                previous = end
        assert next(rows, None) is None
    return samples, gap


def estimates(samples, rate, draws):
    nearest = [math.ceil(q * ROUNDS * CALLS / 100) - 1 for q in (50, 99, 99.9)]
    period = 1_000_000_000 // rate
    # Include all backlog after the last scheduled arrival in each burst.
    costs = np.maximum(CALLS * period, (CALLS - 1) * period + samples[:, -1])
    achieved = ROUNDS * CALLS * 1e9 / costs[draws].sum(axis=1)
    latencies = []
    for batch in np.array_split(draws, 32):
        data = samples[batch].reshape(len(batch), -1)
        data.partition(nearest, axis=1)
        latencies.append(data[:, nearest] / 1000)
    return np.column_stack((achieved, np.concatenate(latencies)))


def bounds(values, ratio=False):
    ci = np.quantile(values[1:], [0.025, 0.975], axis=0, method="nearest")
    keys = (["throughput", "p50", "p99", "p99.9"] if ratio else
            ["verified_per_s", "p50_us", "p99_us", "p99.9_us"])
    return {key: [round(float(x), 4) for x in triple]
            for key, triple in zip(keys,
                                   np.vstack((values[0], ci)).T)}


def analyze(path):
    rng = np.random.default_rng(4277)
    draws = np.vstack((np.arange(ROUNDS), rng.integers(0, ROUNDS, size=(4000, ROUNDS))))
    samples, gap = load(path)
    result = {}
    for rate in RATES:
        values = {p: estimates(samples[p, rate], rate, draws) for p in PEERS}
        result[rate] = {p: bounds(v) for p, v in values.items()}
        for p in PEERS:
            result[rate][p]["max_driver_gap_us"] = gap[p, rate] / 1000
        for p, control in [("default", "before"), ("kafka", "before"), ("kafka", "apache")]:
            result[rate][p + "_over_" + control] = bounds(values[p] / values[control], ratio=True)
    return result


if __name__ == "__main__":
    paths = [Path(p) for p in sys.argv[1:]]
    if not paths:
        paths = sorted(Path(__file__).resolve().parent.glob("cpu-*.csv.gz"))
    assert paths and len({p.name for p in paths}) == len(paths)
    print(json.dumps({p.name: analyze(p) for p in paths}, indent=2))
