"""Compare first and subsequent fresh readbacks in three archived same-binary campaigns."""

import hashlib
import json
from pathlib import Path
import tarfile


SERIES = ("first-delivery-20261204", "stable-fetch-20261204", "poll-window-20261204")
PEERS = ("candidate", "before", "apache")
OPERATOR = "0114d1bd882addd82d11fbed1e420454461f6715d7a1b7710d33d1dbd0f8ea19"
PIN = 95_632
COUNT = 4_500


def archived(name):
    directory = Path(__file__).resolve().parent.parent / name
    builds = json.loads((directory / "builds.json").read_text())
    if builds.get("broker_operator_sha256", builds.get("operator")) != OPERATOR:
        raise ValueError(f"{name}: unexpected RF1 executable")
    hashes = json.loads((directory / "raw-sha256.json").read_text())
    path = directory / "raw.tar.gz"
    if hashlib.sha256(path.read_bytes()).hexdigest() != hashes.get("archive", hashes.get("archive_sha256")):
        raise ValueError(f"{name}: raw archive digest differs")
    member = "fresh/fresh-trials.json"
    with tarfile.open(path, "r:gz") as archive:
        data = archive.extractfile(member).read()
    if hashlib.sha256(data).hexdigest() != hashes.get("members", hashes.get("files"))[member]:
        raise ValueError(f"{name}: fresh receipts digest differs")
    return json.loads(data)


def percentile(values, q):
    ordered = sorted(values)
    rank = (len(ordered) - 1) * q
    lower = int(rank)
    return ordered[lower] + (ordered[min(lower + 1, len(ordered) - 1)] - ordered[lower]) * (rank - lower)


def summarize(campaigns):
    triples = []
    first_order = {}
    for name, rows in campaigns.items():
        if len(rows) != 18:
            raise ValueError(f"{name}: expected six three-way rounds")
        orders = []
        for n in range(6):
            ordered = sorted((r for r in rows if r["repeat"] == n), key=lambda r: r["position"])
            peers = tuple(r["peer"] for r in ordered)
            if (set(peers) != set(PEERS) or [r["position"] for r in ordered] != [0, 1, 2]
                    or any(r["topic"] != f"fresh-rf1-{n}" or r["records"] != COUNT
                           or r["librdkafka"] != "2.16.0" or r.get("order_phase", 0) != 0
                           or not 0 < r["first_batch_ns"] <= r["scan_ns"] for r in ordered)):
                raise ValueError(f"{name}: incomplete or incompatible round {n}")
            orders.append(peers)
            triples.append((n, {r["peer"]: r for r in ordered}))
        if len(set(orders)) != 6:
            raise ValueError(f"{name}: missing peer permutation")
        first_order[name] = list(orders[0])

    output = {}
    for label, selected in (("all", triples), ("first", [t for t in triples if t[0] == 0]),
                            ("subsequent", [t for t in triples if t[0] > 0])):
        peers = {}
        for peer in PEERS:
            entries = [r[peer] for _, r in selected]
            scans = [r["scan_ns"] for r in entries]
            rate = percentile([COUNT * 1e9 / t for t in scans], 0.5)
            peers[peer] = {
                "verified": len(scans),
                "median_records_s": round(rate),
                "first_ms_p50": round(percentile([r["first_batch_ns"] for r in entries], 0.5) / 1e6, 3),
                "scan_ms_p50_p95_p99": [round(percentile(scans, q) / 1e6, 3) for q in (0.5, 0.95, 0.99)],
            }
        paired = {
            peer: round(percentile([r[peer]["scan_ns"] / r["candidate"]["scan_ns"] for _, r in selected], 0.5), 4)
            for peer in ("apache", "before")
        }
        output[label] = {
            "peers": peers,
            "median_paired_rf1_rate_ratio": paired,
            "rf1_scans_at_target": sum(COUNT * 1_000_000_000 >= (69 * PIN) * r["candidate"]["scan_ns"]
                                       for _, r in selected),
            "rf1_faster_than_apache_pairs": sum(r["candidate"]["scan_ns"] < r["apache"]["scan_ns"] for _, r in selected),
        }
    return {"operator_sha256": OPERATOR, "fixed_rf1_pin_records_s": PIN, "target_records_s": 69 * PIN,
            "first_orders": first_order, "verified_records": len(triples) * len(PEERS) * COUNT, "groups": output}


if __name__ == "__main__":
    print(json.dumps(summarize({name: archived(name) for name in SERIES}), indent=2))
