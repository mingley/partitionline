"""Calculate per-workload verified rates, latency tails and paired five-round block intervals."""
import argparse
import collections
import gzip
import json
import math
from pathlib import Path
import random
import statistics

CLIENTS = ("published", "before", "candidate", "java", "librdkafka")


def rate(row):
    return 1e9 * row["records"] / row["scan_ns"]


def later_poll_ms(row):
    first = next(i for i, count in enumerate(row["poll_records"]) if count)
    return sum(row["poll_ns"][first + 1:]) / 1e6


def percentile(values, fraction):
    return sorted(values)[math.ceil(len(values) * fraction) - 1]


def interval(candidate, peer):
    block_size = len(CLIENTS)
    blocks = list(range(0, len(candidate), block_size))
    rng = random.Random(69)
    ratios = []
    for _ in range(10000):
        indices = []
        for start in rng.choices(blocks, k=len(blocks)):
            indices.extend(range(start, start + block_size))
        ratios.append(statistics.median(candidate[i] for i in indices) / statistics.median(peer[i] for i in indices))
    return [round(percentile(ratios, p), 3) for p in (.025, .975)]


def compare_rates(candidate, peer):
    denominator = statistics.median(peer)
    ratio = round(statistics.median(candidate) / denominator, 3) if denominator else None
    # Censored trials earn zero complete-scan credit. Only complete cells get paired intervals.
    bounds = interval(candidate, peer) if min(candidate) > 0 and min(peer) > 0 else None
    return {"median_rate_ratio_zero_credit": ratio, "complete_cell_ratio_interval_95": bounds}


def summarize(path):
    with gzip.open(path, "rt") as raw:
        rows = [json.loads(line) for line in raw]
    cases = collections.defaultdict(lambda: collections.defaultdict(list))
    for row in rows:
        if row["repeat"] >= 0:
            cases[row["server"], row["batch"], row["page"]][row["client"]].append(row)
    expected = {(server, batch, page) for server in ("apache", "rf1")
                for batch in (1, 64) for page in (65_536, 1_048_576)}
    if set(cases) != expected:
        raise ValueError("expected all eight server and workload combinations")
    output = []
    for (server, batch, page), peers in sorted(cases.items()):
        if set(peers) != set(CLIENTS):
            raise ValueError("missing client in measured case")
        n = len(peers["candidate"])
        if not n or n % 10:
            raise ValueError("incomplete crossover")
        result = {"server": server, "records_per_batch": batch, "fetch_bytes": page, "scans_per_client": n, "clients": {}}
        rates = {}
        for name in CLIENTS:
            scans = sorted(peers[name], key=lambda r: r["repeat"])
            if [row["repeat"] for row in scans] != list(range(n)):
                raise ValueError("duplicate or missing round")
            for start in range(0, n, len(CLIENTS)):
                if sorted(row["order"] for row in scans[start:start+len(CLIENTS)]) != list(range(len(CLIENTS))):
                    raise ValueError("unbalanced position")
            for start in range(0, n, 10):
                if sum(r["server_order"] for r in scans[start:start+10]) != 5:
                    raise ValueError("unbalanced server order")
            verified = [row for row in scans if row["outcome"] == "verified"]
            failures = collections.Counter(row["outcome"] for row in scans if row["outcome"] != "verified")
            rates[name] = [rate(row) if row["outcome"] == "verified" else 0 for row in scans]
            completed_rates = [rate(row) for row in verified]
            durations = [row["scan_ns"] / 1e6 for row in verified]
            first = [row["first_ns"] / 1e6 for row in verified]
            polls = [ns / 1e6 for row in verified for ns in row["poll_ns"]]
            stats = {"verified": len(verified), "failures": dict(failures),
                     "median_records_s_zero_credit": round(statistics.median(rates[name]))}
            if verified:
                median_rate = statistics.median(completed_rates)
                payload_bytes = sum(len(str(i)) for i in range(verified[0]["records"]))
                stats.update(median_verified_records_s=round(median_rate),
                    median_payload_MB_s=round(median_rate * payload_bytes / verified[0]["records"] / 1e6, 3),
                    verified_rate_mad=round(statistics.median(abs(value - median_rate) for value in completed_rates)),
                    median_first_ms=round(statistics.median(first), 3),
                    median_after_first_ms=round(statistics.median((r["scan_ns"] - r["first_ns"]) / 1e6 for r in verified), 3),
                    median_in_polls_after_first_ms=round(statistics.median(map(later_poll_ms, verified)), 4),
                    median_assignment_us=round(statistics.median(r["assign_ns"] / 1e3 for r in verified), 2),
                    verified_scan_ms={key:round(percentile(durations, p), 3) for key, p in
                                      (("p50", .5), ("p95", .95), ("p99", .99), ("p99.9", .999))},
                    verified_poll_ms={key:round(percentile(polls, p), 3) for key, p in
                                      (("p50", .5), ("p95", .95), ("p99", .99), ("p99.9", .999))},
                    verified_scans_above_100_ms=sum(d > 100 for d in durations))
            result["clients"][name] = stats
        for name in CLIENTS:
            if name != "candidate":
                result["clients"][name].update(compare_rates(rates["candidate"], rates[name]))
        if min(rates["published"]) > 0 and min(rates["candidate"]) > 0:
            target = 69 * statistics.median(rates["published"])
            result["published_69x_target_records_s"] = round(target)
            result["fraction_of_69x_target"] = round(statistics.median(rates["candidate"]) / target, 4)
        output.append(result)
    broker_comparisons = []
    for server, batch, page in sorted(cases):
        if server != "rf1":
            continue
        for name in CLIENTS:
            def rates_for(peer):
                scans = sorted(cases[peer, batch, page][name], key=lambda r: r["repeat"])
                return [rate(r) if r["outcome"] == "verified" else 0 for r in scans]
            rf1, apache = rates_for("rf1"), rates_for("apache")
            broker_comparisons.append({"client": name, "records_per_batch": batch, "fetch_bytes": page,
                                       **compare_rates(rf1, apache)})
    return {"broker_comparisons": broker_comparisons,
            "measured_outcomes": dict(collections.Counter(r["outcome"] for r in rows if r["repeat"] >= 0)),
            "warmup_outcomes": dict(collections.Counter(r["outcome"] for r in rows if r["repeat"] < 0)),
            "measured_scans": sum(row["repeat"] >= 0 for row in rows),
            "warmup_scans": sum(row["repeat"] < 0 for row in rows),
            "verified_records_in_measured_scans": sum(row["records"] for row in rows if row["repeat"] >= 0 and row["outcome"] == "verified"),
            "workloads": output}


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("scans", type=Path)
    args = parser.parse_args()
    print(json.dumps(summarize(args.scans), indent=2))
