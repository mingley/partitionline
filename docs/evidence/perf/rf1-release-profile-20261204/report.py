"""Recompute the release-profile matrices from the retained raw attempts."""
import argparse
from collections import Counter
import gzip
import json
import math
from pathlib import Path
import random
import re
from statistics import median

HERE = Path(__file__).resolve().parent
HISTORIC = {"apache": "apache", "base": "historic", "nodelay": "before", "candidate": "candidate"}


def samples(path):
    with gzip.open(path, "rt") as source:
        return [json.loads(line) for line in source]


def percentile(values, fraction):
    return sorted(values)[math.ceil(len(values) * fraction) - 1]


def interval(left, right, block):
    """Resample complete paired crossover blocks with the recorded round order."""
    if min(left) <= 0 or min(right) <= 0:
        return None
    rng = random.Random(69)
    observed = []
    starts = list(range(0, len(left), block))
    if len(left) != len(right) or len(left) % block:
        raise ValueError("unmatched crossover rounds")
    for _ in range(10000):
        picks = [i for start in rng.choices(starts, k=len(starts)) for i in range(start, start + block)]
        observed.append(median(left[i] for i in picks) / median(right[i] for i in picks))
    return [round(percentile(observed, q), 4) for q in (.025, .975)]


def cells(rows, peers, rounds):
    rates = {}
    summary = {}
    for peer in peers:
        group = sorted((r for r in rows if r["peer"] == peer), key=lambda r: r["repeat"])
        if [r["repeat"] for r in group] != list(range(rounds)):
            raise ValueError(f"incomplete or duplicate rounds for {peer}")
        if "position" in group[0] and set(Counter(r["position"] for r in group).values()) != {rounds // len(peers)}:
            raise ValueError(f"unbalanced order for {peer}")
        completed = [r for r in group if r.get("outcome", "verified") == "verified"]
        rates[peer] = [r["records"] * 1e9 / r["scan_ns"] if r.get("outcome", "verified") == "verified" else 0 for r in group]
        times = [r["scan_ns"] / 1e6 for r in completed]
        row = {"attempts": len(group), "verified": len(completed), "verified_records": sum(r["records"] for r in completed),
               "median_records_s": round(median(rates[peer])),
               "scan_ms": {p: round(percentile(times, q), 4) for p, q in (("p50", .5), ("p95", .95), ("p99", .99))} if times else {}}
        if completed:
            first_times = [r.get("first_ns", r.get("first_batch_ns")) for r in completed]
            if all(t is not None for t in first_times):
                row["median_first_delivery_ms"] = round(median(first_times) / 1e6, 4)
        summary[peer] = row
    return {"peers": summary, "candidate_over": {
        reference: {"median_ratio": round(median(rates["candidate"]) / median(rates[reference]), 4) if median(rates[reference]) else None,
                    "ci95": interval(rates["candidate"], rates[reference], len(peers))}
        for reference in peers if reference != "candidate"}}


def ack_tails(rows):
    per_run = []
    for row in rows:
        steady = [line for line in row["tool_output"] if line.startswith("4000 steady state records sent,")]
        if len(steady) != 1:
            raise ValueError("missing steady-state Java producer report")
        per_run.append({name: int(value) for value, name in re.findall(r"(\d+) ms (50th|95th|99th|99\.9th)", steady[0])})
    return {level: median(run[level] for run in per_run) for level in ("50th", "95th", "99th", "99.9th")}


def tail_repeat(directory, matrix_identity, expected_count=9):
    identity = json.loads((directory / "tail-identity.json").read_text())
    for peer in ("before", "candidate"):
        if identity["rf1_sha256"][peer] != matrix_identity["binary_sha256"][peer]:
            raise ValueError(f"{peer} executable changed for the tail repeat")
    if identity["disk_sha256"] != matrix_identity["disk_sha256"]["rf1"]:
        raise ValueError("tail repeat used different stored RF1 histories")
    if identity["startup_order"] != [["before", "candidate"], ["candidate", "before"]]:
        raise ValueError("tail repeat did not reverse process startup order")
    rounds = identity["rounds_per_phase"]
    raw = [r for r in samples(directory / "tail-scans.jsonl.gz") if r["repeat"] >= 0]
    cases = sorted({(r["profile"], r["batch"], r["page"]) for r in raw})
    if len(cases) != expected_count or rounds % 2:
        raise ValueError("missing tail cases or unbalanced crossover")
    result = []
    for case in cases:
        times, summaries = {}, {}
        for peer in ("before", "candidate"):
            selected = sorted((r for r in raw if (r["profile"], r["batch"], r["page"]) == case and r["peer"] == peer),
                              key=lambda r: (r["phase"], r["repeat"]))
            if [(r["phase"], r["repeat"]) for r in selected] != [(phase, i) for phase in (0, 1) for i in range(rounds)]:
                raise ValueError("incomplete tail rounds")
            if any(Counter(r["position"] for r in selected if r["phase"] == phase) != {0: rounds // 2, 1: rounds // 2}
                   for phase in (0, 1)):
                raise ValueError("unbalanced tail order")
            verified = [r for r in selected if r["outcome"] == "verified"]
            times[peer] = [r["scan_ns"] for r in verified]
            summaries[peer] = {"attempts": len(selected), "verified": len(verified),
                               "verified_records": sum(r["records"] for r in verified),
                               "ms": {k: round(percentile(times[peer], q) / 1e6, 4)
                                      for k, q in (("p50", .5), ("p95", .95), ("p99", .99))} if verified else {},
                               "phase_p99_ms": [round(percentile([r["scan_ns"] for r in verified if r["phase"] == phase], .99) / 1e6, 4)
                                                if any(r["phase"] == phase for r in verified) else None for phase in (0, 1)]}
        ci = None
        if all(len(values) == 2 * rounds for values in times.values()):
            rng = random.Random(69)
            ratios = []
            for _ in range(2000):
                # Resample paired blocks within each process startup order.
                indices = [i for phase in (0, 1) for start in rng.choices(range(phase * rounds, (phase + 1) * rounds, 2), k=rounds // 2)
                           for i in (start, start + 1)]
                ratios.append(percentile([times["candidate"][i] for i in indices], .99)
                              / percentile([times["before"][i] for i in indices], .99))
            ci = [round(percentile(ratios, q), 4) for q in (.025, .975)]
        result.append({"reader": case[0], "records_per_batch": case[1], "fetch_page_bytes": case[2],
                       "peers": summaries, "p99_candidate_over_before_ci95": ci})
    return result


def summarize(directory):
    builds = json.loads((directory / "identity.json").read_text())
    external = json.loads((directory / "external-identity.json").read_text())
    for key in ("before", "candidate", "reader"):
        if builds["binary_sha256"][key] != external["binary_sha256"][key]:
            raise ValueError(f"{key} executable changed between fixed-reader comparisons")
    if builds["disk_sha256"] != external["disk_sha256"] or builds["rounds"] != external["rounds"]:
        raise ValueError("fixed-reader phases used different histories or sizes")
    matrix = samples(directory / "scans.jsonl.gz") + samples(directory / "external-scans.jsonl.gz")
    kept = [r for r in matrix if r["repeat"] >= 0]
    cases = sorted({(r["batch"], r["page"], r["profile"]) for r in kept})
    if len(cases) != 18:
        raise ValueError("missing fixed-reader workloads")
    reports = []
    for batch, page, profile in cases:
        rows = [r for r in kept if (r["batch"], r["page"], r["profile"]) == (batch, page, profile)]
        for row in rows:
            if profile == "fetch_v6" and row["batch_sha256"] != builds["disk_sha256"]["apache" if row["peer"] == "apache" else "rf1"][f"scan-b{batch}"]:
                raise ValueError("wire response differs from the stopped log")
        reports.append({"records_per_batch": batch, "fetch_page_bytes": page, "reader": profile,
                        **cells(rows, ("apache", "before", "candidate"), builds["rounds"])})
    short = [dict(r, peer=HISTORIC[r["peer"]]) for r in samples(directory / "short.jsonl.gz") if r["repeat"] >= 0]
    multipart = [dict(r, peer=HISTORIC[r["peer"]]) for r in samples(directory / "multipart.jsonl.gz") if r["repeat"] >= 0]
    peers = tuple(HISTORIC.values())
    short_digest = json.loads((directory / "short-disk-sha256.json").read_text())
    for row in short:
        expected = short_digest["apache" if row["peer"] == "apache" else "rf1"][row["topic"]]
        if any(result["batch_sha256"] != expected for result in row["wire"].values()):
            raise ValueError("Java-written replay differs from its stopped log")
    replay = {"single_partition": cells(short, peers, 32)}
    for page in (65536, 1048576):
        replay[f"four_partitions_{page}"] = cells([r for r in multipart if r["partition_page_bytes"] == page], peers, 16)
    raw = json.loads((directory / "fresh.json").read_text())
    fresh = {}
    for peer in ("rf1", "apache"):
        group = [r for r in raw if r["peer"] == peer]
        if len(group) != 4 or any(r["records"] != 4500 for r in group):
            raise ValueError("missing fresh Java-written scan")
        rates = [r["records"] * 1e9 / r["scan_ns"] for r in group]
        fresh[peer] = {"scans": len(rates), "median_records_s": round(median(rates)),
                       "range_records_s": [round(min(rates)), round(max(rates))],
                       "median_produce_ack_ms": ack_tails(group)}
    triad = json.loads((directory / "fresh-triad.json").read_text())
    matched = {}
    for peer in ("apache", "before", "candidate"):
        group = sorted((r for r in triad if r["peer"] == peer), key=lambda r: r["repeat"])
        if ([r["repeat"] for r in group] != list(range(6)) or Counter(r["position"] for r in group) != {0: 2, 1: 2, 2: 2}
                or any(r["records"] != 4500 for r in group)):
            raise ValueError(f"unbalanced fresh comparison for {peer}")
        rates = [r["records"] * 1e9 / r["scan_ns"] for r in group]
        matched[peer] = {"scans": len(rates), "median_records_s": round(median(rates)),
                         "rates": [round(v) for v in rates], "median_readback_ms": round(median(r["scan_ns"] for r in group) / 1e6, 4)}
        matched[peer]["median_produce_ack_ms"] = ack_tails(group)
    return {"fresh": fresh, "fresh_three_servers": matched, "tail_repeat": tail_repeat(directory, builds), "original_readback_baseline": 95632, "original_target": 95632 * 69,
            "historical_workloads": replay, "fixed_reader_matrix": reports}


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("directory", type=Path, nargs="?", default=HERE)
    args = parser.parse_args()
    print(json.dumps(summarize(args.directory), indent=2))
