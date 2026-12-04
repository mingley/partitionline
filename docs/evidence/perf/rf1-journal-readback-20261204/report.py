"""Retain and summarize matched Apache, previous RF1 and candidate RF1 readbacks."""
import argparse
from collections import Counter
import gzip
import json
import math
from pathlib import Path
import random
import re
import runpy
import shutil
from statistics import median

HERE = Path(__file__).resolve().parent
PREVIOUS = HERE.parent / "rf1-release-profile-20261204"
PEERS = ("apache", "before", "candidate")
RUNS = ("matrix", "external", "reverse-matrix", "reverse-external")
CASES = {(profile, batch, page) for profile in ("rust", "java", "native", "librdkafka", "fetch_v6")
         for batch in (1, 64) for page in (65536, 1048576) if profile != "librdkafka" or page == 1048576}
COUNT = 4500
BASELINE = 95632


def read(path):
    return json.loads(path.read_text())


def write(path, value):
    path.write_text(json.dumps(value, indent=2) + "\n")


def peer_name(name, reverse):
    return {"before": "candidate", "candidate": "before"}.get(name, name) if reverse else name


def capture(work, directory):
    directory.mkdir(parents=True, exist_ok=True)
    context = {}
    with (directory / "scans.jsonl.gz").open("wb") as file, gzip.GzipFile(filename="", fileobj=file, mode="wb", mtime=0) as packed:
        for run in RUNS:
            source = work / run
            reverse = run.startswith("reverse-")
            context[run] = {"identity": read(source / "identity.json"), "api_versions": read(source / "api-versions.json")}
            with gzip.open(source / "scans.jsonl.gz", "rt") as log:
                for line in log:
                    row = json.loads(line)
                    row.update(phase=int(reverse), peer=peer_name(row["peer"], reverse))
                    packed.write((json.dumps(row, separators=(",", ":")) + "\n").encode())
    write(directory / "context.json", context)
    write(directory / "fresh.json", read(work / "fresh/fresh-trials.json"))
    write(directory / "fresh-layout.json", read(work / "fresh/layout.json"))

    stored = {name: {"scans": read(work / name / "scans.json"), "binaries": read(work / name / "binaries.json")}
              for name in ("short", "multipart")}
    stored["short"]["hashes"] = runpy.run_path(str(PREVIOUS / "check_disk.py"))["check"](work / "short")
    stored["multipart"]["receipts"] = read(work / "multipart/receipts.json")
    stored["short"]["fresh_pairs"] = read(work / "short/paired/trials.json")
    (directory / "stored.json.gz").write_bytes(gzip.compress(json.dumps(stored, separators=(",", ":")).encode(), mtime=0))
    shutil.copyfile(work / "client/scans.jsonl.gz", directory / "client-scans.jsonl.gz")
    client = {k: read(work / "client" / (k + ".json")) for k in ("builds", "operator", "host", "receipts", "layout")}
    write(directory / "client-context.json", client)
    shutil.copyfile(work / "tails/tails.jsonl.gz", directory / "tail-scans.jsonl.gz")
    shutil.copyfile(work / "tails/identity.json", directory / "tail-identity.json")


def quantile(values, fraction):
    return sorted(values)[math.ceil(fraction * len(values)) - 1]


def rate(ns):
    return COUNT * 1e9 / ns if ns else 0


def profile_stats(rows):
    verified = [r for r in rows if r["outcome"] == "verified"]
    times = [r["scan_ns"] for r in verified]
    first = [r.get("first_ns", r.get("first_batch_ns")) for r in verified]
    return {"attempts": len(rows), "verified": len(verified),
            "verified_records": sum(r["records"] for r in verified),
            "median_records_s": round(median(rate(r.get("scan_ns")) if r["outcome"] == "verified" else 0 for r in rows)),
            "scan_ms": {k: round(quantile(times, q) / 1e6, 4) for k, q in (("p50", .5), ("p95", .95), ("p99", .99))} if times else {},
            "median_first_delivery_ms": round(median(first) / 1e6, 4) if first and None not in first else None}


def comparisons(candidate, other, rounds):
    def clocks(rows):
        return [r["scan_ns"] if r["outcome"] == "verified" else 0 for r in rows]
    left, right = clocks(candidate), clocks(other)
    left_rate, right_rate = [rate(n) for n in left], [rate(n) for n in right]
    def ratio(a, b):
        return round(a / b, 4) if b else None
    result = {"median_rate_ratio": ratio(median(left_rate), median(right_rate)),
              "p99_latency_ratio": None, "median_rate_ci95": None, "p99_latency_ci95": None}
    if not all(left) or not all(right):
        return result
    result["p99_latency_ratio"] = ratio(quantile(left, .99), quantile(right, .99))
    rng = random.Random(69)
    rate_ratios, tail_ratios = [], []
    phases = [range(phase * rounds, (phase + 1) * rounds, 3) for phase in (0, 1)]
    for _ in range(2000):
        picks = [i for phase in phases for start in rng.choices(phase, k=len(phase)) for i in range(start, start + 3)]
        l = sorted(left[i] for i in picks)
        r = sorted(right[i] for i in picks)
        mid, p99 = len(l) // 2, math.ceil(.99 * len(l)) - 1
        # The even-sized sample's median rate averages the two middle rates.
        rate_ratios.append((rate(l[mid - 1]) + rate(l[mid])) / (rate(r[mid - 1]) + rate(r[mid])))
        tail_ratios.append(l[p99] / r[p99])
    for name, values in (("median_rate_ci95", rate_ratios), ("p99_latency_ci95", tail_ratios)):
        result[name] = [round(quantile(values, q), 4) for q in (.025, .975)]
    return result


def tail_cases(work):
    """Repeat every slower empirical candidate p99, plus the prior Rust deficit."""
    times = {}
    for name in RUNS:
        with gzip.open(work / name / "scans.jsonl.gz", "rt") as stream:
            for line in stream:
                r = json.loads(line)
                if r["repeat"] < 0 or r["peer"] == "apache":
                    continue
                key = r["profile"], r["batch"], r["page"]
                peer = peer_name(r["peer"], name.startswith("reverse-"))
                samples = times.setdefault(key, {"before": [], "candidate": []})
                if r["outcome"] == "verified":
                    samples[peer].append(r["scan_ns"])
    if set(times) != CASES:
        raise ValueError("both complete matrix runs are required to select tail cases")
    result = {k for k, v in times.items() if v["candidate"] and v["before"] and quantile(v["candidate"], .99) > quantile(v["before"], .99)}
    result.add(("rust", 1, 1048576))
    return sorted(result)


def summarize(directory):
    context = read(directory / "context.json")
    first = context["matrix"]["identity"]
    rounds, warmups = first["rounds"], first["warmups"]
    if set(context) != set(RUNS) or rounds % 3:
        raise ValueError("missing process order or incomplete crossover blocks")
    builds = {}
    for run in RUNS:
        identity = context[run]["identity"]
        reverse = run.startswith("reverse-")
        for key in ("disk_sha256", "rounds", "warmups", "broker_cpu", "reader_cpu", "host"):
            if identity[key] != first[key]:
                raise ValueError(f"{run} changed {key}")
        for key, value in identity["binary_sha256"].items():
            name = peer_name(key, reverse)
            if builds.setdefault(name, value) != value:
                raise ValueError(f"{run} changed {name} executable")
        versions = {peer_name(k, reverse): v for k, v in context[run]["api_versions"].items()}
        if versions != context["matrix"]["api_versions"]:
            raise ValueError(f"{run} changed Kafka API ranges")
    with gzip.open(directory / "scans.jsonl.gz", "rt") as f:
        raw = [json.loads(line) for line in f]
    by_case = {}
    for row in raw:
        case = row["profile"], row["batch"], row["page"]
        if case not in CASES or row["peer"] not in PEERS or row["phase"] not in (0, 1):
            raise ValueError(f"unexpected observation {case}")
        if row["outcome"] == "verified":
            if row["records"] != COUNT or row["scan_ns"] <= 0:
                raise ValueError("invalid delivery count or clock")
            if case[0] == "fetch_v6":
                peer = "apache" if row["peer"] == "apache" else "rf1"
                if row["batch_sha256"] != first["disk_sha256"][peer][f"scan-b{case[1]}"] or row["scan_ns"] != sum(row["fetch_ns"]):
                    raise ValueError("wire Fetch disagrees with the stopped log or RPC timings")
        elif row["outcome"] != "timeout" or row["records"] != 0:
            raise ValueError("unrecognized completion")
        by_case.setdefault(case, {}).setdefault(row["peer"], []).append(row)
    if set(by_case) != CASES:
        raise ValueError("missing reader, batch size or page size")
    matrix = []
    required_tails = {("rust", 1, 1048576)}
    for case in sorted(CASES):
        grouped = {}
        for peer in PEERS:
            rows = sorted(by_case[case][peer], key=lambda r: (r["phase"], r["repeat"]))
            if [(r["phase"], r["repeat"]) for r in rows] != [(p, i) for p in (0, 1) for i in range(-warmups, rounds)]:
                raise ValueError(f"missing or duplicate scan in {case} on {peer}")
            grouped[peer] = [r for r in rows if r["repeat"] >= 0]
            for phase in (0, 1):
                if Counter(r["position"] for r in grouped[peer] if r["phase"] == phase) != {i: rounds // 3 for i in range(3)}:
                    raise ValueError("unbalanced server order")
        recent = [r["scan_ns"] for r in grouped["candidate"] if r["outcome"] == "verified"]
        earlier = [r["scan_ns"] for r in grouped["before"] if r["outcome"] == "verified"]
        if recent and earlier and quantile(recent, .99) > quantile(earlier, .99):
            required_tails.add(case)
        matrix.append({"reader": case[0], "records_per_batch": case[1], "fetch_page_bytes": case[2],
                       "peers": {p: profile_stats(rows) for p, rows in grouped.items()},
                       "candidate_over": {p: comparisons(grouped["candidate"], grouped[p], rounds) for p in ("before", "apache")},
                       "phase_median_records_s": [{p: profile_stats([r for r in rows if r["phase"] == phase])["median_records_s"]
                                                   for p, rows in grouped.items()} for phase in (0, 1)]})
    older = {(r["reader"], r["records_per_batch"], r["fetch_page_bytes"]): r for r in read(PREVIOUS / "summary.json")["fixed_reader_matrix"]}
    for r in matrix:
        k = r["reader"], r["records_per_batch"], r["fetch_page_bytes"]
        pinned = older[k]["peers"]["candidate"]["median_records_s"]
        r["previous_published_records_s"] = pinned
        r["candidate_over_previous_published"] = round(r["peers"]["candidate"]["median_records_s"] / pinned, 4)
    fresh = {}
    fresh_rows = read(directory / "fresh.json")
    for p in PEERS:
        rows = sorted((r for r in fresh_rows if r["peer"] == p), key=lambda r: r["repeat"])
        if [r["repeat"] for r in rows] != list(range(6)) or Counter(r["position"] for r in rows) != {0: 2, 1: 2, 2: 2}:
            raise ValueError("incomplete fresh Java histories")
        if any(r["records"] != COUNT or not 0 < r["first_batch_ns"] <= r["scan_ns"] for r in rows):
            raise ValueError("invalid fresh readback")
        acks = []
        for r in rows:
            steady = [line for line in r["tool_output"] if line.startswith("4000 steady state records sent,")]
            if len(steady) != 1:
                raise ValueError("missing producer steady-state acknowledgment report")
            acks.append({key: int(value) for value, key in re.findall(r"(\d+) ms (50th|95th|99th|99\.9th)", steady[0])})
        fresh[p] = {"median_records_s": round(median(rate(r["scan_ns"]) for r in rows)),
                    "rates": [round(rate(r["scan_ns"])) for r in rows],
                    "median_first_ms": round(median(r["first_batch_ns"] for r in rows) / 1e6, 4),
                    "median_remaining_ms": round(median(r["scan_ns"] - r["first_batch_ns"] for r in rows) / 1e6, 4),
                    "median_produce_ack_ms": {k: median(a[k] for a in acks) for k in ("50th", "95th", "99th", "99.9th")}}
    layout = read(directory / "fresh-layout.json")
    for peer in PEERS:
        if len(layout[peer]) != 6 or any(sum(int(n) * batches for n, batches in hist.items()) != COUNT for hist in layout[peer].values()):
            raise ValueError(f"incomplete fresh on-disk histories for {peer}")
    with gzip.open(directory / "stored.json.gz", "rt") as source:
        stored = json.load(source)
    prior_report = runpy.run_path(str(PREVIOUS / "report.py"))
    tail_repeat = prior_report["tail_repeat"](directory, first, len(required_tails))
    repeated = {(r["reader"], r["records_per_batch"], r["fetch_page_bytes"]) for r in tail_repeat}
    if repeated != required_tails:
        raise ValueError("dedicated tail repeat disagrees with the cases selected from the full matrix")
    names, cells = prior_report["HISTORIC"], prior_report["cells"]
    replay = {}
    for profile, measurements in stored.items():
        ids = measurements["binaries"]
        if ids["nodelay"] != builds["before"] or ids["candidate"] != builds["candidate"]:
            raise ValueError("stored comparison used different executables")
        kept = [dict(r, peer=names[r["peer"]]) for r in measurements["scans"] if r["repeat"] >= 0]
        if profile == "short":
            for row in kept:
                expected = measurements["hashes"]["apache" if row["peer"] == "apache" else "rf1"][row["topic"]]
                if row["records"] != COUNT or any(v["batch_sha256"] != expected for v in row["wire"].values()):
                    raise ValueError("replayed Java history disagrees with its stopped log")
            replay[profile] = cells(kept, tuple(names.values()), 32)
        else:
            if measurements["receipts"] != {"apache": [4096] * 4, "candidate": [4096] * 4} or any(r["records"] != 4 * 4096 for r in kept):
                raise ValueError("incomplete four-partition delivery")
            for page in (65536, 1048576):
                replay[f"four_partitions_{page}"] = cells([r for r in kept if r["partition_page_bytes"] == page], tuple(names.values()), 16)
    paired = {}
    for name in ("rf1", "apache"):
        group = [r for r in stored["short"]["fresh_pairs"] if r["peer"] == name]
        if len(group) != 4 or any(r["records"] != COUNT for r in group):
            raise ValueError("incomplete four-pair fresh readback")
        paired[name] = round(median(rate(r["scan_ns"]) for r in group))
    client_study = HERE.parent / "client-fetch-pages-20261203"
    client = read(directory / "client-context.json")
    if client["operator"]["binary_sha256"] != builds["candidate"] or client["builds"]["binary_sha256"]["candidate"] != builds["reader"]:
        raise ValueError("independent client study used another Rust reader or broker")
    client_report = runpy.run_path(str(client_study / "summarize.py"))["summarize"](directory / "client-scans.jsonl.gz")
    def key(row):
        return row["server"], row["records_per_batch"], row["fetch_bytes"]
    pins = {key(r): r["clients"]["published"]["median_records_s_zero_credit"] for r in read(client_study / "summary.json")["workloads"]}
    for r in client_report["workloads"]:
        pinned = pins[key(r)]
        r["pinned_020_records_s"] = pinned
        r["candidate_over_pinned_020"] = round(r["clients"]["candidate"]["median_records_s_zero_credit"] / pinned, 4) if pinned else None
        r["pinned_69x_target_records_s"] = 69 * pinned if pinned else None
    fresh_rate = fresh["candidate"]["median_records_s"]
    progress = {"verified_records_s": fresh_rate, "ratio_to_pinned_rf1": round(fresh_rate / BASELINE, 4),
                "ratio_to_contemporaneous_apache": round(fresh_rate / fresh["apache"]["median_records_s"], 4),
                "remaining_factor": round(69 * BASELINE / fresh_rate, 4), "achieved": fresh_rate >= 69 * BASELINE}
    return {"original_baseline": BASELINE, "target": 69 * BASELINE, "original_goal_progress": progress,
            "fresh": fresh, "fresh_four_pairs": paired, "matrix": matrix, "tail_repeat": tail_repeat,
            "stored_histories": replay, "fixed_broker_client_comparison": client_report}


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--capture", type=Path, help="directory containing the four replay runs and the fresh comparison")
    parser.add_argument("--directory", type=Path, default=HERE)
    parser.add_argument("--tail-cases", type=Path, help="print cases to repeat from the four live replay directories")
    args = parser.parse_args()
    if not __debug__:
        parser.error("enable verification assertions")
    if args.tail_cases:
        for case in tail_cases(args.tail_cases):
            print("/".join(map(str, case)))
        raise SystemExit
    if args.capture:
        capture(args.capture, args.directory)
    print(json.dumps(summarize(args.directory), indent=2))
