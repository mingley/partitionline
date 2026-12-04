"""Recompute the public-client comparisons and diagnostic timings from the retained rows."""
import argparse
from collections import Counter, defaultdict
import gzip
import itertools
import json
from pathlib import Path
import runpy
from statistics import median

HERE = Path(__file__).resolve().parent
analysis = runpy.run_path(str(HERE.parent / "consumer-drain-20261204/summarize.py"))
CELLS = [(broker, topic, cap) for broker in ("apache", "rf1")
         for topic in ("catchup-b1", "catchup-b64") for cap in (256, 8192)]


def load_rows(root, series, phase, names, cells):
    path = root / series
    ident = json.loads((path / "identity.json").read_text())
    expected = set(itertools.product(cells, names, range(-ident["warmups"], ident["rounds"])))
    groups = defaultdict(dict)
    with gzip.open(path / "scans.jsonl.gz", "rt") as data:
        for line in data:
            row = json.loads(line)
            case = row["broker"], row["topic"], row["cap"]
            name, rep = row["client"], row["repeat"]
            expected.remove((case, name, rep))
            if row["phase"] != phase:
                raise ValueError(f"wrong CPU placement in {path}")
            if rep < 0:
                continue
            result = row["result"]
            if result["outcome"] == "verified":
                if (result["records"] != analysis["TOPICS"][case[1]][0]
                        or sum(result["poll_records"]) != result["records"] or max(result["poll_records"]) > case[2]):
                    raise ValueError(f"invalid scan in {path}, {case}")
            groups[case, name][phase, rep] = result
    if expected:
        raise ValueError(f"incomplete series in {path}: {len(expected)} missing")
    return groups


def collect(raw):
    prior = json.loads((HERE.parent / "consumer-drain-20261204/summary.json").read_text())
    pins = {(r["broker"], r["topic"], r["poll_cap"]): r["pin"]["published"] for r in prior["rows"]}
    data = {"cases": [], "stage_diagnostics": [], "measured_outcomes": {}}
    modes = {"pin": ("before", "candidate", "java", "librdkafka"),
             "queue": ("before", "candidate", "java", "librdkafka"),
             "repeat": ("before", "candidate", "candidate_copy"),
             "release": ("before", "candidate", "java", "librdkafka"),
             "concurrent": ("published", "candidate")}
    for mode, names in modes.items():
        cases = [c for c in CELLS if mode != "repeat" or (c[1], c[2]) in (("catchup-b1", 256), ("catchup-b64", 8192))]
        if mode == "concurrent":
            cases = [case for case in cases if case[0] == "apache"]
        groups = defaultdict(dict)
        for phase in range(1 if mode == "pin" else 2):
            folder = "pin" if mode == "pin" else f"{mode}-{phase}"
            for key, values in load_rows(raw, folder, phase, names, cases).items():
                groups[key].update(values)
        outcomes = Counter(r["outcome"] for group in groups.values() for r in group.values())
        data["measured_outcomes"][mode] = dict(outcomes)
        for case in cases:
            broker, topic, cap = case
            row = {"series": mode, "broker": broker, "topic": topic, "cap": cap,
                   "clients": {n: analysis["report"](list(groups[case, n].values())) for n in names}}
            if mode != "pin":
                candidate = groups[case, "candidate"]
                row["ratio"] = {}
                for n in names:
                    if n == "candidate":
                        continue
                    other = groups[case, n]
                    row["ratio"][n] = {
                        "throughput": analysis["paired"](candidate, other, 3401),
                        "first_delivery_speedup": analysis["paired"](other, candidate, 3402, metric=lambda r: r["first_ns"]),
                    }
            if mode == "release":
                rate = row["clients"]["candidate"].get("records_per_second")
                pin = pins[case]
                base = pin["records_per_second"] if pin["verified"] == pin["attempts"] else None
                row["published_0_2_0_pin"] = {"verified": pin["verified"], "attempts": pin["attempts"],
                    "records_per_second": base, "target_records_per_second": 69 * base if base else None,
                    "candidate_over_pin": rate / base if base and rate else None}
            data["cases"].append(row)

    groups = defaultdict(list)
    with gzip.open(raw / "profile/stages.jsonl.gz", "rt") as f:
        for line in f:
            row = json.loads(line)
            if row["repeat"] >= 0:
                groups[row["broker"], row["batch"], row["cap"], row["client"]].append(row)
    if len(groups) != len(CELLS) * 2:
        raise ValueError("missing diagnostic cells")
    for (peer, batch, cap, client), rows in sorted(groups.items()):
        if sorted(r["repeat"] for r in rows) != list(range(12)):
            raise ValueError("incomplete diagnostic rounds")
        counts = sorted({r["staged"][0][0] for r in rows})
        data["stage_diagnostics"].append({"broker": peer, "batch": batch, "cap": cap, "client": client,
            "scans": len(rows), "first_page_records": counts, "first_poll_records": sorted({r["staged"][0][1] for r in rows}),
            "apply_ns_p50": median(r["applied"][0][1] for r in rows),
            "stage_ns_p50": median(r["staged"][0][2] for r in rows),
            "stage_and_drain_ns_p50": median(r["staged"][0][3] for r in rows)})
    return data


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("raw", type=Path)
    parser.add_argument("summary", type=Path)
    args = parser.parse_args()
    args.summary.write_text(json.dumps(collect(args.raw), indent=2) + "\n")
