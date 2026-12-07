"""Recompute complete-assignment rates, tails and paired intervals from all frozen trials."""

import argparse
import hashlib
import json
from pathlib import Path
import random
from statistics import median

from measure import CASES, check


def quantile(samples, fraction):
    position = fraction * (len(samples) - 1)
    index = int(position)
    following = min(index + 1, len(samples) - 1)
    return samples[index] + (samples[following] - samples[index]) * (position - index)


def observations(path, expected_peers, all_vectors):
    timing = json.loads((path / "timings.json").read_text())
    vectors = json.loads((path / "vectors.json").read_text())
    observed = {}
    for digest, entry in vectors.items():
        if hashlib.sha256(entry["vector"].encode()).hexdigest() != digest:
            raise ValueError("modified ownership vector")
        if digest in all_vectors and entry != all_vectors[digest]:
            raise ValueError("conflicting ownership vector")
        all_vectors[digest] = entry
    validated = set()
    keys = set()
    for row in timing["rows"]:
        n, case, peer = row["round"], row["case"], row["peer"]
        key = (n, case, peer)
        if key in keys or row["ns"] <= 0:
            raise ValueError("duplicate trial or invalid time")
        keys.add(key)
        ref = row["vector"]
        v = vectors[ref]
        if (case, ref) not in validated:
            if check(case, v["vector"]) != v["omitted"]:
                raise ValueError("incorrect withheld count")
            validated.add((case, ref))
        if n >= 0:
            observed[key] = (row["ns"], v["omitted"])
    expected = {
        (n, c, peer)
        for n in range(-timing["warm"], timing["rounds"])
        for c in CASES
        for peer in expected_peers
    }
    if keys != expected:
        raise ValueError("incomplete trial grid")
    return timing, observed


def interval(phases):
    def rate_ratio(pairs):
        return median(a for a, b in pairs) / median(b for a, b in pairs)

    flat = [v for phase in phases for v in phase]
    rng = random.Random(20261205)
    samples = []
    for _ in range(2000):
        selected = [v for p in phases for v in rng.choices(p, k=len(p))]
        samples.append(rate_ratio(selected))
    samples.sort()
    return [
        round(v, 4)
        for v in (rate_ratio(flat), quantile(samples, 0.025), quantile(samples, 0.975))
    ]


def report(root):
    vectors = {}
    pins = []
    measured = []
    for series, count, peers, out in [
        ("pin", 2, {"before"}, pins),
        ("paired", 4, {"before", "after", "copy", "java"}, measured),
    ]:
        for n in range(count):
            t, obs = observations(root / f"{series}-{n}", peers, vectors)
            if (
                t["phase"] != n
                or t["cpu"] != (0 if n % 2 == 0 else 3)
                or t["warm"] != 16
                or t["rounds"] != 40
            ):
                raise ValueError("phase, placement or trial contract changed")
            out.append(obs)
    rows = {}
    for case, (_, topics, per) in CASES.items():

        def durations(phases, peer):
            return [v[(i, case, peer)][0] for v in phases for i in range(40)]

        def withheld(phases, peer):
            return sorted({v[(i, case, peer)][1] for v in phases for i in range(40)})

        def describe(ns, omitted):
            ordered = sorted(ns)
            complete = omitted == [0]
            return {
                "calls": len(ns),
                "withheld": omitted,
                "complete_partitions_per_s": round(topics * per * 1e9 / median(ns))
                if complete
                else None,
                "ms_p50_p95_p99_max": [
                    round(quantile(ordered, q) / 1e6, 5) for q in (0.5, 0.95, 0.99, 1.0)
                ],
            }

        pin = describe(durations(pins, "before"), withheld(pins, "before"))
        result = {"prior_pin": pin, "peers": {}, "comparison": {}}
        current = durations(measured, "after")
        result["over_own_pin"] = (
            round(median(durations(pins, "before")) / median(current), 4)
            if pin["complete_partitions_per_s"]
            else None
        )
        result["own_target_partitions_s"] = (
            69 * pin["complete_partitions_per_s"]
            if pin["complete_partitions_per_s"]
            else None
        )
        for peer in ("before", "after", "copy", "java"):
            result["peers"][peer] = describe(
                durations(measured, peer), withheld(measured, peer)
            )
            if (
                peer != "after"
                and result["peers"][peer]["complete_partitions_per_s"]
                and withheld(measured, "after") == [0]
            ):
                phases = [
                    [
                        (v[(i, case, peer)][0], v[(i, case, "after")][0])
                        for i in range(40)
                    ]
                    for v in measured
                ]
                result["comparison"]["after_over_" + peer] = interval(phases)
        rows[case] = result
    return {
        "scope": "one public assignor call with decoded metadata, keyed complete ownership validation after the clock",
        "phases": 4,
        "measured_calls": 4 * 40 * 4 * len(CASES),
        "pin_calls": 2 * 40 * len(CASES),
        "interval_order": ["median ratio", "paired p2.5", "paired p97.5"],
        "cases": rows,
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("root", type=Path)
    parser.add_argument("output", type=Path)
    args = parser.parse_args()
    args.output.write_text(json.dumps(report(args.root), indent=2) + "\n")
