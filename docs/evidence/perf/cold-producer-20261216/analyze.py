"""Check all assigned Java readbacks and summarize each placement separately."""
import csv
import json
import sys
import numpy as np
import run

rng = np.random.default_rng(7618)


def measure(series, draws, percentile):
    # Keep all callers and all 6 adjacent fresh producers inside each block.
    blocks = series.reshape(10, -1)
    values = blocks[draws].reshape(len(draws), -1)
    point = np.percentile(blocks, percentile, method="inverted_cdf")
    replicates = np.percentile(values, percentile, method="inverted_cdf", axis=1)
    return np.r_[point, replicates] / 1e6


def stats(name, n, include_shutdown):
    run.check_receipts(name + ".csv", name + ".read", n)
    with open(name + ".csv") as f:
        data = list(csv.DictReader(f))
    assert run.TRIALS == 72

    def field(key):
        return np.array([int(row[key]) for row in data]).reshape(72, n)[12:]

    gate, end = field("release_ns"), field("end_ns")
    lat = gate + end
    draws = rng.integers(0, 10, size=(4000, 10))
    results = {
        "record_p50_ms": measure(lat, draws, 50),
        "record_p99_ms": measure(lat, draws, 99),
        "first_ack_p50_ms": measure(lat.min(axis=1), draws, 50),
        "last_ack_p50_ms": measure(lat.max(axis=1), draws, 50),
        "last_ack_p99_ms": measure(lat.max(axis=1), draws, 99),
        "after_gate_last_p50_ms": measure(end.max(axis=1), draws, 50),
        "setup_p50_ms": measure(gate[:, 0], draws, 50),
        "through_close_p99_ms": measure(field("done_ns")[:, 0], draws, 99),
    }
    if include_shutdown:
        done = field("done_ns")[:, 0]
        remaining = done - lat.max(axis=1)
        assert remaining.min() >= 0
        results["through_close_p50_ms"] = measure(done, draws, 50)
        results["post_ack_p50_ms"] = measure(remaining, draws, 50)
        results["post_ack_p99_ms"] = measure(remaining, draws, 99)
    return results


def bounds(x):
    return np.round(np.r_[x[0], np.quantile(x[1:], [.025, .975])], 6).tolist()


sizes = run.selected_sizes(sys.argv[1:])
report = {}
for placement in range(2):
    for count in sizes:
        key = f"cold-{placement}-{count}"
        values = {peer: stats(key + "-" + peer, count, len(sizes) == 1) for peer in run.PEERS}
        cell = report[key] = {}
        for metric in values["after"]:
            m = {peer: results[metric] for peer, results in values.items()}
            for peer in ["before", "java"]:
                m["after_over_" + peer] = m["after"] / m[peer]
            cell[metric] = {k: bounds(v) for k, v in m.items()}
print(json.dumps(report, indent=2))
