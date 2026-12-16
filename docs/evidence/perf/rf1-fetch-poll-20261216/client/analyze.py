"""Verify each cell and resample entire paired process blocks within CPU."""
import csv
import gzip
from itertools import product, permutations
import json
from pathlib import Path
import sys

import numpy as np

if not __debug__:
    raise RuntimeError("run with assertions enabled")

path = Path(sys.argv[1]) if sys.argv[1:] else Path(__file__).with_name("scans.csv.gz")
with gzip.open(path, "rt") as stream:
    rows = list(csv.DictReader(stream))

builds = ["before", "after", "repeat"]
orders = list(permutations(builds))
placements = [{row["cpu"] for row in rows if int(row["pair"]) % 2 == i} for i in range(2)]
assert all(len(p) == 1 for p in placements) and placements[0] != placements[1]
assert len(rows) == 4 * 24 * 3 * 11
rng = np.random.default_rng(417)
draws = (2 * rng.integers(0, 12, size=(4000, 12, 2)) + [0, 1]).reshape(4000, 24)


def estimates(times, draws):
    # Input shape is [build, pair, scan]. Sample all 11 scans as a block.
    observations = times.shape[1] * times.shape[2]
    ranks = [(observations * pct + 99) // 100 - 1 for pct in (50, 99)]
    data = np.partition(times.reshape(3, -1), ranks, axis=1)[:, ranks]
    boot = np.partition(times[:, draws].reshape(3, len(draws), -1), ranks, axis=2)[:, :, ranks]
    result = {name + "_ms": (data[i] / 1e6).round(6).tolist() for i, name in enumerate(builds)}
    for i in (0, 2):
        bounds = np.quantile(boot[i] / boot[1], [.025, .975], axis=0)
        result[builds[i] + "_over_after"] = np.stack(
            (bounds[0], data[i] / data[1], bounds[1]), axis=1).round(4).tolist()
    return result


summary = []
for batch, cap in product((1, 64), (1, 256)):
    times = np.zeros((2, 3, 24, 11), dtype=np.int64)
    records, payload = (12288, 885969) if batch == 1 else (65536, 837841)
    for r in rows:
        if (int(r["batch"]), int(r["cap"])) != (batch, cap):
            continue
        assert (int(r["records"]), int(r["payload"])) == (records, payload)
        assert r["isolation"] == "ReadUncommitted"
        pair, scan, order = (int(r[key]) for key in ("pair", "scan", "order"))
        assert 0 <= pair < 24 and 0 <= scan < 11 and 0 <= order < 3
        assert orders[(pair // 2) % 6][order] == r["binary"]
        slot = times[:, builds.index(r["binary"]), pair, scan]
        assert not slot.any()
        slot[:] = [int(r["first_ns"]), int(r["full_ns"])]
    assert (times[0] > 0).all() and (times[1] >= times[0]).all()
    for cpu, samples, resample in (
        ("both", times, draws),
        (next(iter(placements[0])), times[:, :, ::2], draws[:, ::2] // 2),
        (next(iter(placements[1])), times[:, :, 1::2], draws[:, 1::2] // 2),
    ):
        summary.append(dict(batch=batch, cap=cap, cpu=cpu, records=records, payload=payload,
                            first=estimates(samples[0], resample), full=estimates(samples[1], resample)))
print(json.dumps(summary, indent=2))
