"""Summarize two balanced process orders of the public Rust consumer comparison."""

import argparse
import gzip
import json
import math
import random
from collections import Counter
from pathlib import Path
from statistics import median

ROUNDS = 200
COUNT = 4500


def percentile(values, fraction):
    return sorted(values)[math.ceil(fraction * len(values)) - 1]


def comparisons(candidate, before):
    def rate(ns):
        return COUNT * 1e9 / ns if ns else 0

    baseline = median(map(rate, before))
    result = {
        "median_rate_ratio": round(median(map(rate, candidate)) / baseline, 4) if baseline else None
    }
    if not all(candidate) or not all(before):
        return result
    result["p99_latency_ratio"] = round(percentile(candidate, 0.99) / percentile(before, 0.99), 4)
    rng = random.Random(69)
    rate_ratios, tail_ratios = [], []
    for _ in range(2000):
        # Each four-round block balances client and broker execution order.
        indexes = [
            phase * ROUNDS + block * 4 + j
            for phase in range(2)
            for block in rng.choices(range(ROUNDS // 4), k=ROUNDS // 4)
            for j in range(4)
        ]
        left = sorted(candidate[i] for i in indexes)
        right = sorted(before[i] for i in indexes)
        mid = len(left) // 2
        rate_ratios.append(
            (rate(left[mid - 1]) + rate(left[mid])) / (rate(right[mid - 1]) + rate(right[mid]))
        )
        tail = math.ceil(len(left) * 0.99) - 1
        tail_ratios.append(left[tail] / right[tail])
    for name, ratios in (("median_rate_ci95", rate_ratios), ("p99_latency_ci95", tail_ratios)):
        result[name] = [round(percentile(ratios, q), 4) for q in (0.025, 0.975)]
    return result


def summarize(paths):
    by_cell = {}
    for phase, path in enumerate(paths):
        with gzip.open(path, "rt") as log:
            for line in log:
                row = json.loads(line)
                if phase == 1:
                    row["client"] = {"candidate": "before", "before": "candidate"}[row["client"]]
                cell = row["server"], row["batch"], row["page"]
                by_cell.setdefault(cell, {}).setdefault(row["client"], []).append((phase, row))
    expected = {(s, b, p) for s in ("apache", "rf1") for b in (1, 64) for p in (65536, 1048576)}
    if by_cell.keys() != expected:
        raise ValueError("missing server, batch size or Fetch cap")
    results = []
    for (server, batch, page), groups in sorted(by_cell.items()):
        result = {"server": server, "batch": batch, "page": page, "clients": {}}
        times = {}
        for name in ("before", "candidate"):
            trials = sorted(groups[name], key=lambda pair: (pair[0], pair[1]["repeat"]))
            if [(p, r["repeat"]) for p, r in trials] != [
                (p, i) for p in range(2) for i in range(-10, ROUNDS)
            ]:
                raise ValueError("incomplete process order or missing warmups")
            for p in range(2):
                order = Counter(
                    (r["order"], r["server_order"])
                    for k, r in trials
                    if k == p and r["repeat"] >= 0
                )
                if len(order) != 4 or set(order.values()) != {ROUNDS // 4}:
                    raise ValueError("unbalanced client or server order")
            rows = [r for _, r in trials if r["repeat"] >= 0]
            ok = [r for r in rows if r["outcome"] == "verified"]
            for row in ok:
                if (
                    row["records"] != COUNT
                    or sum(row["poll_records"]) != COUNT
                    or max(row["poll_records"]) > 256
                ):
                    raise ValueError("unverified scan or poll exceeded cap")
            times[name] = [r["scan_ns"] if r["outcome"] == "verified" else 0 for r in rows]
            result["clients"][name] = {
                "attempts": len(rows),
                "verified": len(ok),
                "records_s": round(median(COUNT * 1e9 / t if t else 0 for t in times[name])),
                "first_ms": round(median(r["first_ns"] for r in ok) / 1e6, 4) if ok else None,
                "p95_ms": round(percentile([r["scan_ns"] for r in ok], 0.95) / 1e6, 4)
                if ok
                else None,
                "p99_ms": round(percentile([r["scan_ns"] for r in ok], 0.99) / 1e6, 4)
                if ok
                else None,
            }
        result.update(comparisons(times["candidate"], times["before"]))
        results.append(result)
    return results


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("first", type=Path)
    parser.add_argument("reversed_labels", type=Path)
    args = parser.parse_args()
    print(json.dumps(summarize([args.first, args.reversed_labels]), indent=2))
