"""Summarize retained attempts, including deadlines and paired four-round-block intervals."""

import argparse, gzip, json, random, statistics as st
from collections import Counter, defaultdict
from pathlib import Path

arg = argparse.ArgumentParser()
arg.add_argument("kind", choices=["live", "projection"])
arg.add_argument("raw", nargs="+", type=Path)
args = arg.parse_args()
rows = [json.loads(line) for p in args.raw for line in gzip.open(p, "rt")]
rows = [r for r in rows if r["round"] >= 0]


def q(xs, p):
    if not xs:
        return None
    a = sorted(xs)
    i = (len(a) - 1) * p
    k = int(i)
    return a[k] + (a[min(k + 1, len(a) - 1)] - a[k]) * (i - k)


def summary(xs):
    return {n: q(xs, p) for n, p in [("p50", 0.5), ("p95", 0.95), ("p99", 0.99)]}


def compare(pairs):
    # Resample paired blocks within each independently started phase.
    rng = random.Random(709)
    phases = defaultdict(list)
    for phase, rep, a, b in sorted(pairs):
        phases[phase].append((a, b))
    strata = [
        [part[i : i + 4] for i in range(0, len(part), 4)] for part in phases.values()
    ]

    def ratio(ab):
        a, b = zip(*ab)
        ref = st.median(b)
        return st.median(a) / ref if ref else None

    point = ratio([(a, b) for _, _, a, b in pairs])
    boots = []
    for _ in range(2000):
        ab = [
            v
            for blocks in strata
            for block in rng.choices(blocks, k=len(blocks))
            for v in block
        ]
        v = ratio(ab)
        if v is not None:
            boots.append(v)
    return {
        "ratio": point,
        "paired_95": [q(boots, 0.025), q(boots, 0.975)],
        "paired_attempts": len(pairs),
    }


groups = defaultdict(list)
for r in rows:
    key = (
        (r["count"],)
        if args.kind == "live"
        else (r["mode"], r["layout"], r["input_rows"])
    )
    groups[key].append(r)
output = []
for key, rs in sorted(groups.items()):
    entry = {"workload": list(key), "clients": {}, "comparison": {}}
    values = defaultdict(dict)
    for c in sorted({r["client"] for r in rs}):
        trials = [r for r in rs if r["client"] == c]
        times = []
        rates = []
        request = []
        peaks = []
        poll = []
        drop = []
        for r in trials:
            if args.kind == "live":
                elapsed = r.get("verified_ns")
                size = r["count"]
                if elapsed:
                    request.append(r["request_ns"] / 1e6)
            else:
                elapsed = r["elapsed_ns"]
                size = r["input_rows"]
                peaks.append(r["rss_kib"])
                poll.append(r["max_poll_ns"] / 1e6)
                if "cancel_drop_ns" in r:
                    drop.append(r["cancel_drop_ns"] / 1e6)
            rate = size * 1e9 / elapsed if elapsed else 0
            if elapsed:
                times.append(elapsed / 1e6)
            rates.append(rate)
            rid = (r["phase"], r["round"])
            assert rid not in values[c]
            values[c][rid] = (rate, elapsed)
        people = {
            "attempts": len(trials),
            "completed": len(times),
            "elapsed_ms": summary(times),
            "position": dict(sorted(Counter(r["position"] for r in trials).items())),
        }
        if args.kind == "live":
            people.update(
                request_ms=summary(request), verified_offsets_s=st.median(rates)
            )
        else:
            people.update(peak_rss_kib=summary(peaks), max_poll_ms=summary(poll))
            if drop:
                people.update(
                    cancel_drop_ms=summary(drop), over_80ms=sum(x > 80 for x in times)
                )
            else:
                people["input_offsets_s"] = st.median(rates)
        entry["clients"][c] = people
    for other, part in values.items():
        if other == "candidate":
            continue
        assert set(part) == set(values["candidate"])
        if args.kind == "projection" and key[0] == "cancel":
            # A lower cancellation duration is better.
            ab = [(*rid, values["candidate"][rid][1], x[1]) for rid, x in part.items()]
            label = "elapsed_vs_"
        else:
            ab = [(*rid, values["candidate"][rid][0], x[0]) for rid, x in part.items()]
            label = "rate_vs_"
        entry["comparison"][label + other] = compare(ab)
    output.append(entry)
print(json.dumps({"kind": args.kind, "attempts": len(rows), "cells": output}, indent=2))
