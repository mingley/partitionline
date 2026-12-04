"""Recompute paired short-scan clocks using retained trials and native events."""

import argparse
import gzip
import json
import math
import random
from collections import Counter
from pathlib import Path
from statistics import median


def percentile(values, p):
    return sorted(values)[math.ceil(len(values) * p) - 1]


def stats(values):
    return {
        key: round(fn(values) / 1e6, 4)
        for key, fn in [
            ("p50", median),
            ("p95", lambda a: percentile(a, 0.95)),
            ("p99", lambda a: percentile(a, 0.99)),
        ]
    }


def summarize(identity, raw):
    n, warm = identity["rounds"], identity["warmups"]
    if n % 24 or len(identity["phases"]) != 2:
        raise ValueError("expected complete six-topic, four-position, two-startup-order blocks")
    if identity["phases"][0]["digests"] != identity["phases"][1]["digests"]:
        raise ValueError("histories changed between process starts")
    rows = [r for r in raw if r["repeat"] >= 0]
    if len(raw) != 2 * (n + warm) * 4 or len(rows) != 2 * n * 4:
        raise ValueError("incomplete observations")
    strata = {}
    for peer in ("rf1", "apache"):
        phases_by_mode = {}
        for mode in ("probed", "plain"):
            keep = sorted(
                (r for r in rows if r["peer"] == peer and r["mode"] == mode),
                key=lambda r: (r["phase"], r["repeat"]),
            )
            if [(r["phase"], r["repeat"]) for r in keep] != [
                (p, i) for p in range(2) for i in range(n)
            ]:
                raise ValueError("duplicate or missing trial")
            for phase in range(2):
                balanced = Counter((r["topic"], r["position"]) for r in keep if r["phase"] == phase)
                if len(balanced) != 24 or set(balanced.values()) != {n // 24}:
                    raise ValueError("unbalanced history or order")
            clocks = {}
            for r in keep:
                first, full = r["first_batch_ns"], r["scan_ns"]
                if r["records"] != 4500 or not 0 < first <= full:
                    raise ValueError("unverified readback")
                v = {
                    "first_delivery": first,
                    "complete": full,
                    "after_first_delivery": full - first,
                }
                if mode == "probed":
                    # A new manual-assignment consumer has one broker and one outstanding first Fetch.
                    # This build's reply callback may record correlation zero. Check the unique preceding
                    # send, broker ID, negotiated version, and nonempty data response in all cases.
                    events = sorted(
                        (e for e in r["events"] if 0 <= e["nanos"] <= first),
                        key=lambda e: e["nanos"],
                    )
                    received = [e for e in events if e["kind"] == 1]
                    if len(received) != 1:
                        raise ValueError(
                            f"ambiguous first Fetch response in {peer} phase {r['phase']} round {r['repeat']}"
                        )
                    reply = received[0]
                    sends = [e for e in events if e["kind"] == 0 and e["nanos"] <= reply["nanos"]]
                    if len(sends) != 1:
                        raise ValueError("ambiguous first Fetch send")
                    sent = sends[0]
                    if (
                        sent["broker"] != reply["broker"]
                        or sent["version"] != reply["version"]
                        or reply["version"] != {"rf1": 6, "apache": 16}[peer]
                        or reply["error"]
                        or reply["bytes"] <= 4500
                    ):
                        raise ValueError("unexpected response identity or payload")
                    if any(e["kind"] == 1 and first < e["nanos"] <= full for e in r["events"]):
                        raise ValueError(
                            "a later Fetch reply contributed before final verification"
                        )
                    if reply["correlation"] not in (0, sent["correlation"]):
                        raise ValueError("different requests")
                    v.update(
                        assign_to_fetch_sent=sent["nanos"],
                        fetch_sent_to_reply=reply["nanos"] - sent["nanos"],
                        reply_to_first_delivery=first - reply["nanos"],
                        native_rtt=reply["rtt_us"] * 1000,
                    )
                    assert (
                        v["assign_to_fetch_sent"]
                        + v["fetch_sent_to_reply"]
                        + v["reply_to_first_delivery"]
                        + v["after_first_delivery"]
                        == full
                    )
                for k, value in v.items():
                    clocks.setdefault(k, []).append(value)
            phases_by_mode[mode] = (keep, clocks)
        peer_row = {}
        for mode, (keep, clocks) in phases_by_mode.items():
            peer_row[mode] = {
                "attempts": len(keep),
                "verified": len(keep),
                "median_verified_records_s": round(median(4.5e12 / r["scan_ns"] for r in keep)),
                "milliseconds": {k: stats(v) for k, v in clocks.items()},
            }
            if mode == "probed":
                replies = [
                    next(
                        e
                        for e in r["events"]
                        if e["kind"] == 1 and 0 <= e["nanos"] <= r["first_batch_ns"]
                    )
                    for r in keep
                ]
                peer_row[mode]["fetch_versions"] = sorted({e["version"] for e in replies})
                peer_row[mode]["full_reply_bytes"] = {
                    "min": min(e["bytes"] for e in replies),
                    "max": max(e["bytes"] for e in replies),
                }
                peer_row[mode]["median_fraction_of_total"] = {
                    k: round(median(x / y for x, y in zip(clocks[k], clocks["complete"])), 4)
                    for k in (
                        "assign_to_fetch_sent",
                        "fetch_sent_to_reply",
                        "reply_to_first_delivery",
                        "after_first_delivery",
                    )
                }
        # Resample matched topic/order blocks within each independent broker process startup.
        rng = random.Random(589)
        a = phases_by_mode["probed"][1]["complete"]
        b = phases_by_mode["plain"][1]["complete"]
        ratios = []
        for _ in range(2000):
            indexes = [
                p * n + 24 * block + j
                for p in range(2)
                for block in rng.choices(range(n // 24), k=n // 24)
                for j in range(24)
            ]
            ratios.append(median(a[i] for i in indexes) / median(b[i] for i in indexes))
        peer_row["probed_over_plain_complete_latency"] = {
            "ratio": round(median(a) / median(b), 4),
            "paired_block_ci95": [round(percentile(ratios, q), 4) for q in (0.025, 0.975)],
        }
        strata[peer] = peer_row
    return {
        "measured_scans": len(rows),
        "verified_values_and_offsets": len(rows) * 4500,
        "profiles": strata,
    }


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("directory", type=Path)
    d = p.parse_args().directory
    with gzip.open(d / "scans.jsonl.gz", "rt") as f:
        raw = list(map(json.loads, f))
    print(json.dumps(summarize(json.loads((d / "identity.json").read_text()), raw), indent=2))
