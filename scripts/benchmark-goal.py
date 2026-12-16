#!/usr/bin/env python3
"""Show the 2x gaps in the retained Fetch studies. No workloads or release checks run."""

import argparse
from itertools import product
import json
import math
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
CLIENT = "docs/evidence/perf/poll-window-20261204"
BROKER = "docs/evidence/perf/fetch-framing-20261216"
PEERS = ("java", "librdkafka")
TARGET = 2.0


def positive(value):
    if type(value) not in (int, float) or not math.isfinite(value) or value <= 0:
        raise ValueError(f"invalid measurement {value!r}")
    return value


def comparison(factors, intervals=None):
    """Each factor favors Partitionline above one. Never mix the peers' samples."""
    best = min(factors, key=lambda p: positive(factors[p]))
    lower = None
    lower_peer = None
    if intervals is not None:
        for peer, point in factors.items():
            lo, hi = intervals[peer]
            if not positive(lo) <= point <= positive(hi):
                raise ValueError(f"inconsistent bounds for {peer}")
        # The weakest lower bound can come from a different peer than the fastest median.
        lower_peer = min(factors, key=lambda p: intervals[p][0])
        lower = intervals[lower_peer][0]
    return {
        "external_peer": best,
        "speedup": factors[best],
        "peer_speedups": factors,
        "peer_intervals95": intervals,
        "minimum_lower95": lower,
        "minimum_lower95_peer": lower_peer,
        "point_at_target": factors[best] >= TARGET,
        "lower95_at_target": None if lower is None else lower >= TARGET,
    }


def client_rows(summary):
    if summary["outcomes"]["primary"] != {"verified": 2048}:
        raise ValueError("incomplete primary Fetch study")
    expected = set(product(("apache", "rf1"), ("read_committed", "read_uncommitted"),
                           ("catchup-b1", "catchup-b64"), (256, 8192)))
    rows = []
    for row in summary["primary"]:
        key = tuple(row[k] for k in ("broker", "isolation", "topic", "poll_cap"))
        if key not in expected:
            raise ValueError(f"unexpected or duplicate client workload {key}")
        expected.remove(key)
        clients = row["clients"]
        for name in ("candidate", *PEERS):
            c = clients[name]
            if c["verified"] != 32 or c["attempts"] != c["verified"]:
                raise ValueError(f"incomplete client history for {key} {name}")

        def paired(metric, field):
            ratios = {p: row["ratios"][p][metric] for p in PEERS}
            if any(r["verified_pairs"] != 32 for r in ratios.values()):
                raise ValueError(f"incomplete pairs for {key} {metric}")
            ours = positive(field(clients["candidate"]))
            factors = {}
            for peer, ratio in ratios.items():
                other = positive(field(clients[peer]))
                point = ours / other if metric == "throughput" else other / ours
                if not math.isclose(point, positive(ratio["ratio"])):
                    raise ValueError(f"inconsistent {metric} for {key} {peer}")
                factors[peer] = point
            return comparison(factors, {p: r["within_phase_bootstrap95"] for p, r in ratios.items()})

        def tail(metric):
            ours = positive(clients["candidate"][metric]["p99"])
            return comparison({p: positive(clients[p][metric]["p99"]) / ours for p in PEERS})

        rows.append({
            "case": "/".join(map(str, key)),
            "scans_per_peer": 32,
            "throughput": paired("throughput", lambda c: c["records_per_second"]),
            "first_p50": paired("first_delivery_speedup", lambda c: c["first_ns"]["p50"]),
            "first_p99": tail("first_ns"),
            "scan_p99": tail("scan_ns"),
        })
    if expected:
        raise ValueError(f"missing client workloads {sorted(expected)}")
    return rows


def broker_rows(summary):
    if summary["verified_records"] != 243000 or summary["scans"] != 54:
        raise ValueError("incomplete RF1 readback")
    rows = []
    for phase, count in (("first", 3), ("later", 15), ("all", 18)):
        sample = summary["samples"][phase]
        ours, peer = sample["candidate"], sample["apache"]
        if ours["scans"] != count or peer["scans"] != count:
            raise ValueError(f"incomplete {phase} histories")
        point, lo, hi = sample["over_apache"]
        # This study rounds rates to integers and ratios to four decimal places.
        measured = positive(ours["records_s"]) / positive(peer["records_s"])
        if not math.isclose(measured, positive(point), abs_tol=0.0001):
            raise ValueError(f"inconsistent {phase} throughput")
        bounds = None if lo is None and hi is None else {"apache": (lo, hi)}

        def latency(metric, index):
            return comparison({"apache": positive(peer[metric][index]) / positive(ours[metric][index])})

        rows.append({
            "case": phase,
            "scans_per_peer": count,
            "throughput": comparison({"apache": positive(point)}, bounds),
            "first_p50": latency("first_batch_ms", 0),
            "first_p99": latency("first_batch_ms", 2),
            "scan_p99": latency("scan_ms", 2),
        })
    return rows


def report():
    def read(path):
        return json.loads((ROOT / path).read_text(encoding="utf-8"))

    registry = read("benchmarks/scenarios.json")
    cells = [c for profile in registry["profiles"].values() for c in profile["cells"]]
    cells.extend(registry["matched_scenarios"])
    return {
        "target_speedup": TARGET,
        "performance_claims_valid": False,
        "suite_hold": registry["suite_hold"]["status"],
        "required_client_scenarios": {c["id"]: c["status"] for c in cells if c["tier"] == "required"},
        "broker_campaign": "KL11-50",
        "client": {
            "study": CLIENT,
            "revision": read(f"{CLIENT}/builds.json")["candidate_code"],
            "rows": client_rows(read(f"{CLIENT}/summary.json")),
        },
        "broker": {
            "study": BROKER,
            "revision": "8308ef5ad08adb291f419e81c8b2de81fbeb87ae",
            "rows": broker_rows(read(f"{BROKER}/summary.json")),
        },
    }


def display(data):
    print("2x target | Historical Fetch diagnostics only | Suite HOLD:", data["suite_hold"])
    print("Higher favors Partitionline. n = scans per implementation. Each metric uses its strongest peer.")
    print("LB = lowest paired 95% lower bound on throughput. Its peer can differ from the rate peer. '-' means no bound.")
    for side in ("client", "broker"):
        section = data[side]
        print(f"\n{side.upper()}  {section['study']}  ({section['revision'][:8]})")
        print(f"{'case':42} {'n':>3} {'rate peer':>10} {'rate':>7} {'LB':>7} {'first50':>8} {'first99':>8} {'scan99':>8} {'LB peer':>10}")
        for row in section["rows"]:
            rate = row["throughput"]
            low = rate["minimum_lower95"]
            lb = "-" if low is None else f"{low:.3f}"
            print(f"{row['case']:42} {row['scans_per_peer']:3d} {rate['external_peer']:>10} {rate['speedup']:7.3f} {lb:>7}"
                  f" {row['first_p50']['speedup']:8.3f} {row['first_p99']['speedup']:8.3f}"
                  f" {row['scan_p99']['speedup']:8.3f} {rate['minimum_lower95_peer'] or '-':>10}")
    rows = data["client"]["rows"]
    points = sum(r["throughput"]["point_at_target"] for r in rows)
    bounds = sum(r["throughput"]["lower95_at_target"] for r in rows)
    print(f"\nClient rate at 2x against both peers: {points}/{len(rows)} medians, {bounds}/{len(rows)} lower bounds.")
    print("Broker 'all' pools first and later scans. The p99 estimates have no matched-load bounds.")
    required = data["required_client_scenarios"]
    print(f"Separate client registry: {sum(s == 'not_run' for s in required.values())}/{len(required)} required scenarios not run.")
    print(f"Separate broker campaign: {data['broker_campaign']}. Neither study qualifies a 2x claim.")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--json", action="store_true", help="print per-peer ratios, 95% intervals and scenario statuses")
    args = parser.parse_args()
    try:
        result = report()
    except (KeyError, IndexError, TypeError, ValueError, OSError) as exc:
        parser.error(f"incomplete or invalid benchmark evidence: {exc}")
    if args.json:
        print(json.dumps(result, allow_nan=False, indent=2))
    else:
        display(result)
