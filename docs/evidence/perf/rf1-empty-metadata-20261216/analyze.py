"""Check the complete interleaving and bootstrap the same blocks on all three brokers."""
import csv
import gzip
import itertools
import json
import sys

import numpy as np


def bounds(values):
    return np.round(np.r_[values[0], np.quantile(values[1:], [.025, .975])], 6).tolist()


def summarize(path):
    peers = ("old", "new", "control")
    selectors = ("empty", "named", "all")
    orders = list(itertools.permutations(range(3)))
    times = np.empty((3, 3, 2, 25, 20), dtype=np.int64)
    with (gzip.open(path, "rt") if path.endswith(".gz") else open(path)) as f:
        reader = csv.DictReader(f)
        for block in range(25):
            for i in range(20):
                for a in orders[(block + i) % 6]:
                    for b in orders[(block + a + i) % 6]:
                        for writing in (0, 1):
                            row = next(reader)
                            assert (int(row["block"]), int(row["i"]), row["peer"],
                                    row["selector"], int(row["writing"])) == (
                                        block, i, peers[b], selectors[a], writing)
                            times[a, b, writing, block, i] = int(row["ns"])
        assert next(reader, None) is None and times.min() > 0

    report = {}
    draws = np.random.default_rng(4277).integers(0, 25, size=(4000, 25))
    for a, selector in enumerate(selectors):
        for w, label in enumerate(("quiet", "write")):
            cell = report[f"{selector}-{label}"] = {}
            for p in (50, 99):
                results = {}
                for b, peer in enumerate(peers):
                    samples = times[a, b, w]
                    point = np.percentile(samples, p, method="inverted_cdf")
                    simulated = np.percentile(samples[draws], p, axis=(1, 2), method="inverted_cdf")
                    results[peer] = np.r_[point, simulated] / 1000
                for peer in ("new", "control"):
                    results[peer + "_over_old"] = results[peer] / results["old"]
                cell[f"p{p}_us"] = {key: bounds(value) for key, value in results.items()}
    return report


print(json.dumps([summarize(path) for path in sys.argv[1:]], indent=2))
