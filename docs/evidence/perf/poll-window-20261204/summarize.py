"""Recompute the client matrices, pinned targets and separate fixed-native-reader comparison."""

import argparse
from collections import Counter
import gzip
import hashlib
import json
from pathlib import Path
import random
import runpy
from statistics import median

HERE = Path(__file__).resolve().parent
PREVIOUS = runpy.run_path(str(HERE.parent / "stable-fetch-20261204/summarize.py"))
STATS = PREVIOUS["stats"]
CASES = PREVIOUS["CELLS"]
LEVELS = PREVIOUS["MODES"]


def series(raw, folder, names, cases, isolation):
    data = PREVIOUS["collect"](raw, [folder + "-0", folder + "-1"], names, cases, isolation)
    result = []
    for index, case in enumerate(cases):
        clients = {name: STATS["report"](list(data[case, name].values())) for name in names}
        pairs = {}
        for name in names:
            if name == "candidate":
                continue
            candidate, other = data[case, "candidate"], data[case, name]
            pairs[name] = {
                "throughput": STATS["paired"](candidate, other, 2201 + index),
                "first_delivery_speedup": STATS["paired"](
                    other, candidate, 2211 + index, metric=lambda row: row["first_ns"]
                ),
            }
        result.append(
            {
                "isolation": isolation,
                "broker": case[0],
                "topic": case[1],
                "poll_cap": case[2],
                "clients": clients,
                "ratios": pairs,
            }
        )
    return result


def native_reader(raw):
    trials_sha = hashlib.sha256((raw / "fresh/fresh-trials.json").read_bytes()).hexdigest()
    topics = [f"fresh-rf1-{n}" for n in range(6)]
    rows = {}
    first_identity = None
    for phase in (0, 1):
        folder = raw / f"native-{phase}"
        identity = json.loads((folder / "identity.json").read_text())
        if identity["phase"] != phase or identity["fresh_trials_sha256"] != trials_sha:
            raise ValueError("native reader belongs to a different campaign")
        checks = {k: identity[k] for k in ("operator", "reader", "batches", "layout", "rounds", "warmups")}
        if first_identity is None:
            first_identity = checks
        elif checks != first_identity:
            raise ValueError("native reader, operator or stopped batches changed")
        expected = {
            (phase, r, t, b)
            for r in range(-identity["warmups"], identity["rounds"])
            for t in topics
            for b in ("rf1", "apache")
        }
        with gzip.open(folder / "scans.jsonl.gz", "rt") as f:
            for line in f:
                row = json.loads(line)
                key = tuple(row[k] for k in ("phase", "repeat", "topic", "broker"))
                if key not in expected:
                    raise ValueError(f"duplicate or unexpected native scan {key}")
                expected.remove(key)
                if row["repeat"] >= 0:
                    rows[key] = row
        if expected:
            raise ValueError(f"incomplete native history in {folder}")
    per_broker = {b: STATS["report"]([v for k, v in rows.items() if k[-1] == b]) for b in ("apache", "rf1")}
    per_topic = {}
    for topic in topics:
        per_topic[topic] = {}
        for phase in (0, 1):
            ratios = []
            for r in range(first_identity["rounds"]):
                a, b = (rows[phase, r, topic, name] for name in ("apache", "rf1"))
                if a["outcome"] == b["outcome"] == "verified":
                    ratios.append(a["scan_ns"] / b["scan_ns"])
            per_topic[topic][phase] = ratios
    ratios = [ratio for groups in per_topic.values() for values in groups.values() for ratio in values]
    result = {
        "brokers": per_broker,
        "matched_scans": len(ratios),
        "fresh_trials_sha256": trials_sha,
        "process_placements": 2,
        "histories": len(topics),
        "per_history": {
            t: {
                b: STATS["report"]([v for k, v in rows.items() if k[2:] == (t, b)]) for b in ("rf1", "apache")
            }
            for t in topics
        },
    }
    if all(v for g in per_topic.values() for v in g.values()):
        rng = random.Random(17187)
        draws = []
        for _ in range(5000):
            sample = []
            for topic in rng.choices(topics, k=len(topics)):
                for values in per_topic[topic].values():
                    sample.extend(rng.choices(values, k=len(values)))
            draws.append(median(sample))
        draws.sort()
        result["rf1_over_apache"] = {"ratio": median(ratios), "bootstrap95": [draws[125], draws[4874]]}
    return result


def summarize(raw):
    pins = json.loads((HERE.parent / "stable-fetch-20261204/summary.json").read_text())
    pinned = {
        (r["isolation"], r["broker"], r["topic"], r["poll_cap"]): r["published_pin"] for r in pins["cells"]
    }
    primary = []
    concurrent = []
    for level in LEVELS:
        primary.extend(series(raw, level, PREVIOUS["READERS"], CASES, level))
        concurrent.extend(
            series(
                raw,
                "confirm-" + level,
                ("published", "candidate"),
                [c for c in CASES if c[0] == "apache"],
                level,
            )
        )
    for row in primary:
        key = tuple(row[k] for k in ("isolation", "broker", "topic", "poll_cap"))
        pin = pinned[key]
        row["published_pin"] = pin
        row["candidate_over_pin"] = PREVIOUS["pin_ratio"](
            row["clients"]["candidate"]["records_per_second"], pin
        )
    small_and_large = [c for c in CASES if (c[1], c[2]) in (("catchup-b1", 256), ("catchup-b64", 8192))]
    pilot = series(
        raw / "pilot", "repeat", ("before", "candidate", "candidate_copy"), small_and_large, "read_committed"
    )
    guard = series(
        raw,
        "guard",
        ("before", "candidate", "candidate_copy"),
        [c for c in CASES if c[1] == "catchup-b64"],
        "read_uncommitted",
    )
    efforts = {
        k: dict(sum((Counter(c["outcomes"]) for row in v for c in row["clients"].values()), Counter()))
        for k, v in (
            ("primary", primary),
            ("published_confirmation", concurrent),
            ("pilot", pilot),
            ("guard", guard),
        )
    }
    return {
        "outcomes": efforts,
        "primary": primary,
        "published_confirmation": concurrent,
        "pilot": pilot,
        "guard": guard,
        "fixed_native_reader": native_reader(raw),
    }


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("raw", type=Path)
    p.add_argument("output", type=Path)
    args = p.parse_args()
    args.output.write_text(json.dumps(summarize(args.raw), indent=2) + "\n")
