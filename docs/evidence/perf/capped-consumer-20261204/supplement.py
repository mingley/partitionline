"""Summarize the independent two-client tail run and fixed-version Fetch replay."""
import argparse
import collections
import gzip
import json
import math
from pathlib import Path
import statistics


def percentiles(values):
    ordered = sorted(values)
    return {name: round(ordered[math.ceil(len(ordered) * level) - 1], 3)
            for name, level in (("p50", .5), ("p95", .95), ("p99", .99), ("p99.9", .999))}


def by_case(rows):
    cases = collections.defaultdict(list)
    for row in rows:
        if row["repeat"] >= 0:
            cases[row["server"], row["batch"], row["page"], row.get("client", "wire")].append(row)
    return cases


def summarize(tail_path, wire_path):
    with gzip.open(tail_path, "rt") as data:
        tails = by_case(json.loads(line) for line in data)
    with gzip.open(wire_path, "rt") as data:
        wire = by_case(json.load(data)["scans"])
    reports = {"client_tails": [], "wire": []}
    if len(tails) != 16 or len(wire) != 8:
        raise ValueError("missing broker, client or workload")
    for (peer, batch, page, name), rows in sorted(tails.items()):
        if sorted(row["repeat"] for row in rows) != list(range(200)):
            raise ValueError("missing or duplicate tail round")
        if sum(row["order"] for row in rows) != 100 or sum(row["server_order"] for row in rows) != 100:
            raise ValueError("unbalanced order")
        verified = [row for row in rows if row["outcome"] == "verified"]
        rates = [1e9 * row["records"] / row["scan_ns"] if row["outcome"] == "verified" else 0 for row in rows]
        reports["client_tails"].append(dict(server=peer, batch=batch, page=page, client=name,
            verified=len(verified), attempted=len(rows), median_records_s=round(statistics.median(rates)),
            verified_scan_ms=percentiles([r["scan_ns"] / 1e6 for r in verified]) if verified else None))
    for (peer, batch, page, _), rows in sorted(wire.items()):
        if sorted(row["repeat"] for row in rows) != list(range(30)):
            raise ValueError("missing or duplicate wire round")
        rpc_ms = [elapsed / 1e6 for row in rows for elapsed in row["fetch_ns"]]
        scan_ms = [sum(row["fetch_ns"]) / 1e6 for row in rows]
        reports["wire"].append(dict(server=peer, batch=batch, page=page, verified_scans=len(rows),
            rpcs=len(rpc_ms), rpc_ms=percentiles(rpc_ms), total_rpc_ms_per_scan=percentiles(scan_ms),
            median_total_rpc_ms=round(statistics.median(scan_ms), 3),
            median_records_s_in_rpc_time=round(statistics.median(4_500_000 / t for t in scan_ms))))
    return reports


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("tails", type=Path)
    parser.add_argument("wire", type=Path)
    args = parser.parse_args()
    print(json.dumps(summarize(args.tails, args.wire), indent=2))
