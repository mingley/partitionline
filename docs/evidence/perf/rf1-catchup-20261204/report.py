"""Recompute the catch-up and restart comparisons from the retained per-trial receipts."""
import argparse
import collections
import gzip
import json
from pathlib import Path
import random
import re
import statistics

MED = statistics.median
BATCH_COUNTS = {1: 49_152, 64: 262_144}
PAGES = (65_536, 1_048_576)


def quantile(values, p):
    ordered = sorted(values)
    point = (len(ordered) - 1) * p
    low = int(point)
    upper = min(low + 1, len(ordered) - 1)
    return ordered[low] + (ordered[upper] - ordered[low]) * (point - low)


def interval(pairs, rng, p=.5):
    metric = MED if p == .5 else lambda xs: quantile(xs, p)
    phases = collections.defaultdict(list)
    for (phase, _), pair in pairs.items():
        phases[phase].append(pair)
    samples = []
    for _ in range(2000):
        selected = [item for phase in sorted(phases) for item in rng.choices(phases[phase], k=len(phases[phase]))]
        x, y = zip(*selected)
        samples.append(metric(x) / metric(y))
    x, y = zip(*pairs.values())
    return [round(metric(x) / metric(y), 4), round(quantile(samples, .025), 4), round(quantile(samples, .975), 4)]


def load_series(base, prefix, restart, peers, selected_cases=None):
    rows = []
    identities = []
    for phase in (0, 1):
        root = base / f"{prefix}-{phase}"
        identity = json.loads((root / "identity.json").read_text())
        if phase != identity["phase"] or identity["rounds"] <= 0:
            raise ValueError(f"bad phase identity at {root}")
        identities.append(identity)
        if restart:
            with (root / "restarts.jsonl").open() as f:
                phase_rows = [json.loads(line) for line in f]
        else:
            with gzip.open(root / "scans.jsonl.gz", "rt") as f:
                phase_rows = [json.loads(line) for line in f]
        cases = [()] if restart else [(b, page, c) for b in BATCH_COUNTS for page in PAGES for c in ("java", "native")]
        if selected_cases is not None:
            cases = selected_cases
        expected = {(n, peer, *case) for n in range(-identity["warmups"], identity["rounds"])
                    for peer in peers for case in cases}
        for r in phase_rows:
            case = () if restart else (r["batch"], r["page"], r["client"])
            expected.remove((r["repeat"], r["peer"], *case))
            if r["phase"] != phase:
                raise ValueError("mislabelled trial")
            if restart:
                if [s["records"] for s in r["scans"]] != list(BATCH_COUNTS.values()) or not 0 < r["ready_ns"] < r["verified_ns"]:
                    raise ValueError("incomplete restart verification")
            elif r["outcome"] == "verified":
                if r["records"] != BATCH_COUNTS[r["batch"]] or sum(r["poll_records"]) != r["records"]:
                    raise ValueError("incomplete warm scan")
            if r["repeat"] >= 0:
                rows.append(r)
        if expected:
            raise ValueError(f"missing scheduled trials at {root}")
    if identities[0]["hashes"] != identities[1]["hashes"]:
        raise ValueError("phase binaries or histories changed")
    return rows, identities


def speed(r):
    if r.get("outcome", "verified") != "verified":
        return 0
    return r["records"] * 1e9 / r["scan_ns"]


def pins(base):
    warm, winfo = load_series(base, "pin", False, ["rf1"])
    restarts, rinfo = load_series(base, "restart-pin", True, ["rf1"])
    rows = []
    for b in BATCH_COUNTS:
        for page in PAGES:
            for client in ("java", "native"):
                selected = [r for r in warm if (r["batch"], r["page"], r["client"]) == (b, page, client)]
                rate = round(MED(map(speed, selected)))
                rows.append(dict(batch=b, page=page, client=client, verified=sum(r["outcome"] == "verified" for r in selected),
                                 attempts=len(selected), baseline_records_s=rate, target_records_s=69 * rate))
    restart_rate = round(MED(sum(BATCH_COUNTS.values()) * 1e9 / r["verified_ns"] for r in restarts))
    return {"broker_sha256": winfo[0]["hashes"]["rf1"], "restart_broker_sha256": rinfo[0]["hashes"]["rf1"],
            "layout_sha256": winfo[0]["hashes"]["layout"], "warm": rows,
            "restart": {"verified": len(restarts), "baseline_records_s": restart_rate,
                        "target_records_s": 69 * restart_rate,
                        "ready_p50_ms": round(MED(r["ready_ns"] for r in restarts) / 1e6, 3)}}


def report(base, pinned):
    peers = ("rf1", "candidate", "apache")
    warm, wids = load_series(base, "comparison", False, peers)
    reboots, rids = load_series(base, "restart", True, peers)
    if wids[0]["hashes"]["layout"] != pinned["layout_sha256"]:
        raise ValueError("comparison history differs from pin")
    for name in ("rf1", "candidate", "layout", "native_consumer"):
        if wids[0]["hashes"][name] != rids[0]["hashes"][name]:
            raise ValueError(f"warm and restart implementation disagree for {name}")
    rng = random.Random(80274)
    result = []
    for cell in pinned["warm"]:
        b, page, client = (cell[k] for k in ("batch", "page", "client"))
        selected = [r for r in warm if (r["batch"], r["page"], r["client"]) == (b, page, client)]
        data = {}
        rates = {}
        for peer in peers:
            all_rows = [r for r in selected if r["peer"] == peer]
            rates[peer] = {(r["phase"], r["repeat"]): speed(r) for r in all_rows}
            ok = [r for r in all_rows if r["outcome"] == "verified"]
            data[peer] = {"records_s": round(MED(rates[peer].values())), "attempts": len(all_rows), "verified": len(ok),
                          "scan_ms_p50_p95_p99": [round(quantile([r["scan_ns"] / 1e6 for r in ok], p), 3) for p in (.5, .95, .99)],
                          "first_ms_p50_p95_p99": [round(quantile([r["first_ns"] / 1e6 for r in ok], p), 3) for p in (.5, .95, .99)],
                          "median_broker_read_syscalls": MED(r["broker_read_syscalls"] for r in ok)}
        ratios = {name: interval({key: (v, rates[name][key]) for key, v in rates["candidate"].items()}, rng)
                  for name in ("rf1", "apache")}
        result.append(dict(**cell, rates=data, candidate_over_pin=round(data["candidate"]["records_s"] / cell["baseline_records_s"], 4),
                           candidate_over_previous=ratios["rf1"], candidate_over_apache=ratios["apache"]))
    restart = {}
    for peer in peers:
        selected = [r for r in reboots if r["peer"] == peer]
        restart[peer] = {"verified": len(selected),
                         "ready_ms_p50_p95_p99": [round(quantile([r["ready_ns"] / 1e6 for r in selected], p), 3) for p in (.5, .95, .99)],
                         "all_verified_ms_p50_p95_p99": [round(quantile([r["verified_ns"] / 1e6 for r in selected], p), 3) for p in (.5, .95, .99)],
                         "records_s": round(MED(sum(BATCH_COUNTS.values()) * 1e9 / r["verified_ns"] for r in selected)),
                         "median_broker_read_syscalls": MED(r["broker_io_at_ready"]["syscr"] for r in selected),
                         "median_broker_cpu_ticks": MED(r["broker_cpu_ticks_at_ready"] for r in selected)}
    pairs = {}
    for metric in ("ready_ns", "verified_ns"):
        lookup = {(r["peer"], r["phase"], r["repeat"]): r[metric] for r in reboots}
        pairs[metric] = {peer: interval({(phase, n): (lookup[peer, phase, n], ns)
                                         for (server, phase, n), ns in lookup.items() if server == "candidate"}, rng)
                         for peer in ("rf1", "apache")}
    return {"warm": result, "restart": restart, "restart_previous_or_apache_over_candidate_time": pairs,
            "restart_candidate_over_own_pin": round(restart["candidate"]["records_s"] / pinned["restart"]["baseline_records_s"], 4),
            "hashes": wids[0]["hashes"]}



def repeat_control(base):
    peers = ("rf1", "candidate", "candidate_copy", "apache")
    cases = [(1, 1_048_576, "java"), (64, 1_048_576, "java"), (64, 65_536, "native")]
    rows, identities = load_series(base, "repeat", False, peers, cases)
    if identities[0]["hashes"]["candidate"] != identities[0]["hashes"]["candidate_copy"]:
        raise ValueError("secondary candidate executable differs")
    result = []
    for b, page, client in cases:
        by_peer = {peer: {(r["phase"], r["repeat"]): r for r in rows if
                         (r["batch"], r["page"], r["client"], r["peer"]) == (b, page, client, peer)} for peer in peers}
        data = {}
        comparisons = {}
        for peer, trials in by_peer.items():
            good = [r for r in trials.values() if r["outcome"] == "verified"]
            data[peer] = {"records_s": round(MED(speed(r) for r in trials.values())),
                          "attempts": len(trials), "verified": len(good),
                          "scan_ms_p50_p95_p99": [round(quantile([r["scan_ns"] / 1e6 for r in good], p), 3) for p in (.5, .95, .99)]}
            if peer == "candidate":
                continue
            pairs = {k: (speed(r), speed(trials[k])) for k, r in by_peer["candidate"].items()}
            latency_pairs = {k: (r["scan_ns"], trials[k]["scan_ns"]) for k, r in by_peer["candidate"].items()
                             if r["outcome"] == trials[k]["outcome"] == "verified"}
            comparisons[peer] = {"median_rate_ratio_95": interval(pairs, random.Random(4613)),
                                 "p99_time_ratio_95": interval(latency_pairs, random.Random(9003), p=.99)}
        result.append(dict(batch=b, page=page, client=client, rates=data, candidate_over_peer=comparisons))
    return result


def wire(base):
    rows = collections.defaultdict(dict)
    for phase in (0, 1):
        root = base / f"wire-{phase}"
        control = json.loads((root / "control.json").read_text())
        expected = {(b, page, peer, n) for b in BATCH_COUNTS for page in PAGES for peer in ("rf1", "apache")
                    for n in range(-control["warmups"], control["rounds"])}
        with gzip.open(root / "wire.jsonl.gz", "rt") as data:
            for line in data:
                r = json.loads(line)
                b, page, peer, n = (r[k] for k in ("batch", "page", "peer", "repeat"))
                expected.remove((b, page, peer, n))
                if r["phase"] != phase or r["verified_records"] != BATCH_COUNTS[b] or not r["fetch_ns"]:
                    raise ValueError("incomplete fixed Fetch control")
                if n >= 0:
                    rows[b, page, peer][phase, n] = r
        if expected:
            raise ValueError("missing fixed Fetch control")
    result = []
    for b in BATCH_COUNTS:
        for page in PAGES:
            times = {peer: {k: sum(v["fetch_ns"]) for k, v in rows[b, page, peer].items()} for peer in ("rf1", "apache")}
            data = {peer: {"records_per_s_in_rpc": round(MED(BATCH_COUNTS[b] * 1e9 / t for t in times[peer].values())),
                           "scan_rpc_ms_p95_p99": [round(quantile([t / 1e6 for t in times[peer].values()], p), 3) for p in (.95, .99)],
                           "rpc_count_p50": MED(len(v["fetch_ns"]) for v in rows[b, page, peer].values()),
                           "verified": len(times[peer])} for peer in times}
            ratio = interval({k: (BATCH_COUNTS[b] * 1e9 / t, BATCH_COUNTS[b] * 1e9 / times["apache"][k])
                              for k, t in times["rf1"].items()}, random.Random(470))
            result.append(dict(batch=b, page=page, peers=data, candidate_over_apache=ratio))
    return result


def fresh(base):
    rows = json.loads((base / "fresh/fresh-trials.json").read_text())
    peers = ("before", "candidate", "apache")
    expected = {(peer, n) for peer in peers for n in range(6)}
    rates = {peer: {} for peer in peers}
    results = {}
    for r in rows:
        peer, n = r["peer"], r["repeat"]
        expected.remove((peer, n))
        if r["records"] != 4500 or not 0 < r["first_batch_ns"] <= r["scan_ns"]:
            raise ValueError("incomplete original readback")
        rates[peer][0, n] = r["records"] * 1e9 / r["scan_ns"]
    if expected:
        raise ValueError("missing original fresh peer or round")
    for peer in peers:
        selected = [r for r in rows if r["peer"] == peer]
        p99s = []
        for r in selected:
            line, = (line for line in r["tool_output"] if line.startswith("4000 steady state records sent,"))
            p99s.append(float(re.search(r"([0-9.]+) ms 99th", line)[1]))
        results[peer] = {
            "median_records_s": round(MED(rates[peer].values())),
            "scan_ms_p50_p95_p99": [round(quantile([r["scan_ns"] / 1e6 for r in selected], p), 3) for p in (.5, .95, .99)],
            "first_ms_p50": round(MED(r["first_batch_ns"] for r in selected) / 1e6, 3),
            "median_java_producer_ack_p99_ms": MED(p99s), "verified": len(selected),
        }
    ratios = {peer: interval({key: (v, rates[peer][key]) for key, v in rates["candidate"].items()}, random.Random(743))
              for peer in ("before", "apache")}
    return {"original_rf1_baseline_records_s": 95632, "target_records_s": 6598608, "rates": results,
            "candidate_over_baseline": round(results["candidate"]["median_records_s"] / 95632, 4),
            "additional_factor_to_target": round(6598608 / results["candidate"]["median_records_s"], 4),
            "candidate_over_contemporary_peer": ratios, "verified_records": sum(r["records"] for r in rows)}


if __name__ == "__main__":
    arg = argparse.ArgumentParser(description=__doc__)
    arg.add_argument("data", type=Path)
    modes = arg.add_mutually_exclusive_group()
    modes.add_argument("--pins", action="store_true")
    modes.add_argument("--fresh", action="store_true")
    modes.add_argument("--wire", action="store_true")
    modes.add_argument("--repeat", action="store_true")
    args = arg.parse_args()
    if args.repeat:
        data = repeat_control(args.data)
    elif args.wire:
        data = wire(args.data)
    elif args.fresh:
        data = fresh(args.data)
    else:
        baseline = pins(args.data)
        data = baseline if args.pins else report(args.data, baseline)
    print(json.dumps(data, indent=2, sort_keys=True))
