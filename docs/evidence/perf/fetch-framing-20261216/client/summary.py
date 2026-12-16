"""Summarize run.py CSV on stdin. Ratios use medians per paired process."""
import collections
import csv
import json
import math
import random
import statistics
import sys

control = sys.argv[1:] == ["--controls"]
processes = 24 if control else 20
builds = 3 if control else 2
rows = collections.defaultdict(list)
for row in csv.DictReader(sys.stdin):
    rows[row["batch"], row["cap"], row["isolation"]].append(row)


def summarize(cell, metric):
    sample = collections.defaultdict(list)
    pairs = collections.defaultdict(list)
    for obs in cell:
        value = int(obs[metric])
        assert int(obs["full_ns"]) >= int(obs["first_ns"]) > 0
        sample[obs["binary"]].append(value)
        pairs[int(obs["pair"]), obs["binary"]].append(value)
    assert len(pairs) == processes * builds and all(len(v) == 11 for v in pairs.values())
    result = {}
    for numerator in (["before", "repeat"] if control else ["before"]):
        ratio = [statistics.median(pairs[i, numerator]) / statistics.median(pairs[i, "after"])
                 for i in range(processes)]
        rng = random.Random(842)
        boot = sorted(statistics.median(rng.choices(ratio[::2], k=processes // 2) +
                                        rng.choices(ratio[1::2], k=processes // 2))
                      for _ in range(5000))
        result[f"paired_{numerator}_over_after_95ci"] = [
            round(v, 4) for v in [boot[124], statistics.median(ratio), boot[4874]]]
    for name, values in sample.items():
        values.sort()
        result[name + "_ms_p50_p95_p99"] = [
            round(values[math.ceil(len(values) * q) - 1] / 1e6, 4)
            for q in (0.5, 0.95, 0.99)]
    return result


assert len(rows) == (2 if control else 8)
result = []
for (batch, cap, level), cell in sorted(rows.items()):
    assert len({(obs["records"], obs["payload"]) for obs in cell}) == 1
    result.append(dict(batch=int(batch), cap=int(cap), isolation=level,
                       scans_per_binary=len(cell) // builds,
                       records=int(cell[0]["records"]), payload=int(cell[0]["payload"]),
                       first=summarize(cell, "first_ns"), full=summarize(cell, "full_ns")))
print(json.dumps(result, indent=2))
