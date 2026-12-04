"""Regenerate both isolation matrices and the prospective Partitionline baseline comparisons."""

import argparse
from collections import Counter, defaultdict
import json
from pathlib import Path
import runpy

ROOT = Path("docs/evidence/perf")
prior = runpy.run_path(str(ROOT / "first-delivery-20261204/summarize.py"))
stats = prior["analysis"]
CELLS = prior["CELLS"]
READERS = ("before", "candidate", "java", "librdkafka")
MODES = ("read_committed", "read_uncommitted")


def collect(raw, folders, names, cells, isolation):
    results = defaultdict(dict)
    builds = None
    for phase, path in enumerate(folders):
        identity = json.loads((raw / path / "identity.json").read_text())
        if identity["isolation"] != isolation:
            raise ValueError(f"mismatched isolation in {path}")
        verified = identity["driver_builds"]
        current = {}
        for name in names:
            if name in ("java", "librdkafka"):
                current[name] = verified["peers"]["class" if name == "java" else "executable"]
            else:
                build = verified["candidate" if name == "candidate_copy" else name]
                if not build["recompiled"]:
                    raise ValueError(f"unverified build for {name}")
                current[name] = build["executable_sha256"]
            if identity["sha256"][name] != current[name]:
                raise ValueError(f"binary changed for {name}")
        if builds is not None and current != builds:
            raise ValueError("executables differ across CPU placements")
        builds = current
        for k, v in prior["load_rows"](raw, path, phase, names, cells).items():
            results[k].update(v)
    return results


def counts(groups):
    return dict(Counter(row["outcome"] for values in groups.values() for row in values.values()))


def pin_ratio(candidate, pin):
    if pin["attempts"] != pin["verified"] or not pin["verified"]:
        return {"status": "incomplete"}
    base = pin["records_per_second"]
    return {
        "status": "measured",
        "pin_records_s": base,
        "target_records_s": 69 * base,
        "ratio": candidate / base,
    }


def summary(raw):
    old = json.loads((ROOT / "consumer-drain-20261204/summary.json").read_text())
    uncommitted = {(r["broker"], r["topic"], r["poll_cap"]): r["pin"]["published"] for r in old["rows"]}
    pins = collect(raw, ["pin"], ("published", "before"), CELLS, "read_committed")
    result = {"counts": {"pin": counts(pins)}, "cells": [], "published_confirmation": [], "repeat": []}
    for level in MODES:
        data = collect(raw, [level + "-0", level + "-1"], READERS, CELLS, level)
        result["counts"][level] = counts(data)
        for index, case in enumerate(CELLS):
            clients = {n: stats["report"](list(data[case, n].values())) for n in READERS}
            pin = (
                stats["report"](list(pins[case, "published"].values()))
                if level == "read_committed"
                else uncommitted[case]
            )
            ratios = {
                n: stats["paired"](data[case, "candidate"], data[case, n], 8123 + index)
                for n in ("before", "java", "librdkafka")
            }
            first = stats["paired"](
                data[case, "before"], data[case, "candidate"], 2193 + index, lambda row: row["first_ns"]
            )
            result["cells"].append(
                {
                    "isolation": level,
                    "broker": case[0],
                    "topic": case[1],
                    "poll_cap": case[2],
                    "clients": clients,
                    "paired_throughput": ratios,
                    "prior_first_over_candidate_first": first,
                    "published_pin": pin,
                    "candidate_over_pin": pin_ratio(clients["candidate"]["records_per_second"], pin),
                }
            )
    selected = [case for case in CELLS if case[0] == "apache"]
    for level, folder in (("read_committed", "confirm"), ("read_uncommitted", "concurrent-uncommitted")):
        confirmations = collect(
            raw, [f"{folder}-0", f"{folder}-1"], ("published", "candidate"), selected, level
        )
        result["counts"][folder] = counts(confirmations)
        for i, case in enumerate(selected):
            result["published_confirmation"].append(
                {
                    "isolation": level,
                    "broker": case[0],
                    "topic": case[1],
                    "poll_cap": case[2],
                    "published": stats["report"](list(confirmations[case, "published"].values())),
                    "candidate": stats["report"](list(confirmations[case, "candidate"].values())),
                    "ratio": stats["paired"](
                        confirmations[case, "candidate"], confirmations[case, "published"], 7244 + i
                    ),
                }
            )
    repeat_series = {
        "repeat": (
            "read_committed",
            [case for case in CELLS if case[1:] in (("catchup-b1", 256), ("catchup-b64", 8192))],
        ),
        "batched": ("read_uncommitted", [case for case in CELLS if case[1] == "catchup-b64"]),
    }
    for folder, (level, repeated) in repeat_series.items():
        controls = collect(
            raw,
            [f"{folder}-0", f"{folder}-1"],
            ("before", "candidate", "candidate_copy"),
            repeated,
            level,
        )
        result["counts"][folder] = counts(controls)
        for i, case in enumerate(repeated):
            result["repeat"].append(
                {
                    "isolation": level,
                    "broker": case[0],
                    "topic": case[1],
                    "poll_cap": case[2],
                    "candidate_over_before": stats["paired"](
                        controls[case, "candidate"], controls[case, "before"], 4293 + i
                    ),
                    "candidate_over_identical_binary": stats["paired"](
                        controls[case, "candidate"], controls[case, "candidate_copy"], 4293 + i
                    ),
                }
            )
    return result


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("raw", type=Path)
    p.add_argument("output", type=Path)
    args = p.parse_args()
    args.output.write_text(json.dumps(summary(args.raw), indent=2) + "\n")
