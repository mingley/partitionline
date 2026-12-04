"""Recompute verified throughput, latency and paired intervals from the retained scan rows."""
import argparse
from collections import Counter, defaultdict
import gzip
import itertools
import json
import math
from pathlib import Path
import random
from statistics import median

TOPICS = {"catchup-b1": (49152, (256, 8192)), "catchup-b64": (262144, (256, 8192)),
          "multipart-drain": (32768, (8, 256))}
PEERS = ("apache", "rf1")


def percentile(values, p):
    if not values:
        return None
    ordered = sorted(values)
    return ordered[max(0, math.ceil(p * len(ordered)) - 1)]


def report(rows):
    ok = [r for r in rows if r["outcome"] == "verified"]
    result = {"attempts": len(rows), "verified": len(ok), "outcomes": dict(Counter(r["outcome"] for r in rows))}
    if ok:
        rates = [r["records"] * 1e9 / r["scan_ns"] for r in ok]
        result["records_per_second"] = median(rates)
        for name in ("scan_ns", "poll_ns", "assign_ns", "first_ns", "lifecycle_ns"):
            v = [n for r in ok for n in r[name]] if name == "poll_ns" else [r[name] for r in ok]
            result[name] = {"p50": median(v), "p95": percentile(v, .95), "p99": percentile(v, .99)}
        after_first = [r["scan_ns"] - r["first_ns"] for r in ok]
        result["after_first_ns"] = {"p50": median(after_first), "p95": percentile(after_first, .95), "p99": percentile(after_first, .99)}
    return result


def paired(cand, peer, seed, metric=lambda r: r["records"] * 1e9 / r["scan_ns"]):
    pairs = [(key[0], metric(cand[key]), metric(peer[key])) for key in sorted(cand.keys() & peer.keys())
             if cand[key]["outcome"] == peer[key]["outcome"] == "verified"]
    if not pairs:
        return {"verified_pairs": 0}
    def ratio(sample):
        return median(r[1] for r in sample) / median(r[2] for r in sample)
    groups = [[r for r in pairs if r[0] == phase] for phase in sorted({r[0] for r in pairs})]
    rng = random.Random(seed)
    resampled = [ratio([r for group in groups for r in rng.choices(group, k=len(group))]) for _ in range(5000)]
    return {"verified_pairs": len(pairs), "ratio": ratio(pairs), "within_phase_bootstrap95": [
        percentile(resampled, .025), percentile(resampled, .975)]}


def summarize(raw):
    groups = defaultdict(dict)
    row_count = Counter()
    warmups = Counter()
    for mode, history, phase in itertools.product(("pin", "compare"), ("single", "multi"), range(2)):
        dir = raw / f"{mode}-{history}-{phase}"
        ident = json.loads((dir / "identity.json").read_text())
        clients = ["published", "before"] if mode == "pin" else ["before", "candidate", "java"]
        if mode == "compare" and history == "single":
            clients.append("librdkafka")
        topics = [t for t in TOPICS if (t == "multipart-drain") == (history == "multi")]
        label = (mode, history, phase)
        expected = set()
        for tp in topics:
            for name, broker, cap, rep in itertools.product(clients, PEERS, TOPICS[tp][1], range(-ident["warmups"], ident["rounds"])):
                expected.add((name, broker, tp, cap, rep))
        with gzip.open(dir / "scans.jsonl.gz", "rt") as source:
            for line in source:
                row = json.loads(line)
                if row["phase"] != phase or row["mode"] != mode:
                    raise ValueError(f"wrong phase in {dir}")
                key = row["client"], row["broker"], row["topic"], row["cap"], row["repeat"]
                expected.remove(key)
                result = row["result"]
                if key[-1] < 0:
                    warmups[result["outcome"]] += 1
                    continue
                row_count[mode, result["outcome"]] += 1
                if result["outcome"] == "verified":
                    if result["records"] != TOPICS[key[2]][0] or sum(result["poll_records"]) != result["records"] or max(result["poll_records"]) > key[3]:
                        raise ValueError(f"invalid offsets/poll counts at {label} {key}")
                groups[mode, *key[:-1]][phase, key[-1]] = result
        if expected:
            raise ValueError(f"missing rows in {dir}: {len(expected)}")
    output = []
    for topic, (count, caps) in TOPICS.items():
        for broker, cap in itertools.product(PEERS, caps):
            row = {"broker": broker, "topic": topic, "records": count, "poll_cap": cap}
            for mode, names in [("pin", ["published", "before"]), ("compare", ["before", "candidate", "java", "librdkafka"])]:
                row[mode] = {n: report(list(groups[mode, n, broker, topic, cap].values())) for n in names
                             if groups[mode, n, broker, topic, cap]}
            row["paired"] = {n: paired(groups["compare", "candidate", broker, topic, cap],
                                       groups["compare", n, broker, topic, cap], 7346 + len(output))
                             for n in row["compare"] if n != "candidate"}
            row["targets"] = {}
            cand = row["compare"]["candidate"]
            for name, pin in row["pin"].items():
                if pin["verified"] == pin["attempts"] and cand["verified"] == cand["attempts"]:
                    rate = pin["records_per_second"]
                    row["targets"][name] = {"records_per_second": 69 * rate,
                                            "candidate_over_pin": cand["records_per_second"] / rate}
                else:
                    row["targets"][name] = {"unavailable": "incomplete pinned or candidate scan series"}
            output.append(row)
    return {"rows": output, "attempts_by_mode": {m: {o: n for (mode, o), n in row_count.items() if mode == m}
            for m in ("pin", "compare")}, "warmup_outcomes": dict(warmups), "bootstrap_draws": 5000}


def followup(raw, mode):
    groups = defaultdict(lambda: defaultdict(dict))
    outcomes = Counter()
    warmups = Counter()
    clients = ["before", "candidate", "candidate_copy"] if mode == "repeat" else ["published", "candidate"]
    for history, phase in itertools.product(("single", "multi"), range(2)):
        directory = raw / f"{mode}-{history}-{phase}"
        identity = json.loads((directory / "identity.json").read_text())
        if mode == "repeat" and identity["sha256"]["candidate"] != identity["sha256"]["candidate_copy"]:
            raise ValueError("identical-binary control differs")
        cases = [(topic, cap) for topic, (_, caps) in TOPICS.items()
                 if (topic == "multipart-drain") == (history == "multi") for cap in caps]
        if mode == "repeat" and history == "single":
            cases = [("catchup-b1", 256), ("catchup-b64", 8192)]
        peers = ["apache"] if mode == "confirm" and history == "single" else PEERS
        expected = set(itertools.product(cases, peers, clients, range(-identity["warmups"], identity["rounds"])))
        with gzip.open(directory / "scans.jsonl.gz", "rt") as scans:
            for r in map(json.loads, scans):
                expected.remove(((r["topic"], r["cap"]), r["broker"], r["client"], r["repeat"]))
                if r["phase"] != phase or r["mode"] != mode:
                    raise ValueError(directory)
                result = r["result"]
                if r["repeat"] < 0:
                    warmups[result["outcome"]] += 1
                    continue
                if result["outcome"] == "verified" and (result["records"] != TOPICS[r["topic"]][0]
                    or sum(result["poll_records"]) != result["records"] or max(result["poll_records"]) > r["cap"]):
                    raise ValueError((directory, r["topic"], r["client"]))
                outcomes[result["outcome"]] += 1
                groups[r["topic"], r["broker"], r["cap"]][r["client"]][phase, r["repeat"]] = result
        if expected:
            raise ValueError(f"incomplete {directory}")
    output = []
    for (topic, broker, cap), data in sorted(groups.items()):
        peers = [name for name in clients if name != "candidate"]
        seed = 7346 + len(output)
        output.append({"topic": topic, "broker": broker, "poll_cap": cap,
                       "clients": {name: report(list(samples.values())) for name, samples in data.items()},
                       "paired_rate": {n: paired(data["candidate"], data[n], seed) for n in peers},
                       "paired_poll_p99_time": {n: paired(data["candidate"], data[n], seed,
                           metric=lambda r: percentile(r["poll_ns"], .99)) for n in peers}})
    return {"mode": mode, "rows": output, "outcomes": dict(outcomes), "warmups": dict(warmups)}


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("raw", type=Path)
    p.add_argument("output", type=Path)
    p.add_argument("--mode", choices=("primary", "repeat", "confirm"), default="primary")
    args = p.parse_args()
    data = summarize(args.raw) if args.mode == "primary" else followup(args.raw, args.mode)
    args.output.write_text(json.dumps(data, indent=2, allow_nan=False) + "\n")
