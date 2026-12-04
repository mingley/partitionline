"""Recompute the journal-read, warm Fetch and external-reader comparisons."""

import argparse
from collections import Counter, defaultdict
import hashlib
import json
from pathlib import Path
import random
import re
import runpy
from statistics import median
import struct

HERE = Path(__file__).resolve().parent
CATCHUP = runpy.run_path(str(HERE.parent / "rf1-catchup-20261204/report.py"))
QUANTILE = CATCHUP["quantile"]
PEERS = ("rf1", "candidate", "apache")
COUNT = 4500
TOPICS = [f"fresh-rf1-{i}" for i in range(6)]
READ = re.compile(r"^(\d+)\.(\d{9}) read\((\d+),.*\)\s+= (\d+) <")
PIN = 95632


def read(path):
    return json.loads(path.read_text())


def tails(times):
    return [round(QUANTILE(times, p) / 1e6, 4) for p in (0.5, 0.95, 0.99)]


def layout(seed):
    sizes = {}
    for journal in (seed / "candidate-data/partitions").glob("*.journal"):
        raw = journal.read_bytes()
        digest = hashlib.sha256()
        at, next_offset = 24, 0
        while at < len(raw):
            if raw[at : at + 8] != b"PLENTRY1":
                raise ValueError(f"unexpected journal header in {journal}")
            size, base, records = struct.unpack_from(">IQI", raw, at + 8)
            payload = raw[at + 32 : at + 32 + size]
            if base != next_offset or records < 1 or len(payload) != size:
                raise ValueError(f"incomplete journal entry at {at}")
            digest.update(payload)
            next_offset += records
            at += 32 + size
        if next_offset != COUNT:
            raise ValueError("short input history")
        sizes[digest.hexdigest()] = at - 24
    if len(sizes) != len(TOPICS):
        raise ValueError("expected six distinct input histories")
    return sizes


def captures(directory, identity, expected_hash, rounds):
    cap = read(directory / "observations.json")
    if cap["operator_sha256"] != expected_hash:
        raise ValueError("operator changed within a series")
    remaining = {(topic, n) for topic in TOPICS for n in range(-2, rounds)}
    for r in cap["rows"]:
        remaining.remove((r["topic"], r["repeat"]))
        if (
            r["batch_sha256"] != identity["batches"]["rf1"][r["topic"]]
            or len(r["fetch_ns"]) != 1
            or r["partial_bytes"] != 0
            or r["fetch_ns"][0] <= 0
        ):
            raise ValueError("unverified Fetch reply")
    if remaining:
        raise ValueError("missing Fetch replies")
    return [r for r in cap["rows"] if r["repeat"] >= 0]


def journal_reads(w, identity, hashes):
    sizes = layout(w / "seed")
    results = {}
    for name, path in (("before", "disk-probe"), ("candidate", "candidate-probe")):
        directory = w / path
        scans = captures(directory, identity, hashes[name], 3)
        calls = []
        for trace in sorted(directory.glob("syscalls.*")):
            for line in trace.read_text().splitlines():
                match = READ.match(line)
                if match and int(match[4]) > 0:
                    calls.append((int(match[1]) * 10**9 + int(match[2]), int(match[3]), int(match[4])))
        rows = []
        for r in scans:
            selected = [(fd, n) for t, fd, n in calls if r["start_unix_ns"] <= t <= r["end_unix_ns"]]
            if (
                len({fd for fd, _ in selected}) != 1
                or sum(n for _, n in selected) != sizes[r["batch_sha256"]]
            ):
                raise ValueError("disk reads did not account for the complete stored history")
            rows.append((len(selected), sum(n for _, n in selected)))
        results[name] = {
            "reads_per_request": dict(sorted(Counter(n for n, _ in rows).items())),
            "physical_bytes_min_max": [min(b for _, b in rows), max(b for _, b in rows)],
        }
    return results


def wire(w, identity, hashes):
    timings = defaultdict(list)
    blocks = defaultdict(lambda: defaultdict(list))
    details = []
    for phase in range(2):
        for block in range(6):
            by_peer = {}
            for name in ("before", "candidate", "copy"):
                root = w / "wire" / f"{phase}-{block}-{name}"
                rows = captures(root, identity, hashes["candidate" if name == "copy" else name], 12)
                values = {(r["topic"], r["repeat"]): r["fetch_ns"][0] for r in rows}
                timings[name].extend(values.values())
                by_peer[name] = values
            for other in ("before", "copy"):
                ratios = [value / by_peer["candidate"][k] for k, value in by_peer[other].items()]
                blocks[other][phase].append(median(ratios))
            details.append(
                {
                    "phase": phase,
                    "block": block,
                    "rpc_ms_p50_p95_p99": {n: tails(list(v.values())) for n, v in by_peer.items()},
                }
            )
    ratios = {}
    rng = random.Random(7903)
    for peer, phases in blocks.items():
        draws = [
            median(
                [v for phase in sorted(phases) for v in rng.choices(phases[phase], k=len(phases[phase]))]
            )
            for _ in range(5000)
        ]
        ratios[peer] = [
            round(value, 4)
            for value in (median(phases[0] + phases[1]), QUANTILE(draws, 0.025), QUANTILE(draws, 0.975))
        ]
    return {
        "verified": {n: len(t) for n, t in timings.items()},
        "rpc_ms_p50_p95_p99": {n: tails(t) for n, t in timings.items()},
        "paired_block_speedup": ratios,
        "blocks": details,
    }


def fresh(w):
    result = {}
    historical = (
        ("apache", "before", "candidate"),
        ("before", "candidate", "apache"),
        ("candidate", "apache", "before"),
        ("candidate", "before", "apache"),
        ("before", "apache", "candidate"),
        ("apache", "candidate", "before"),
    )
    for mode in ("control", "candidate"):
        all_rows, phases = [], {}
        for phase in range(3):
            root = w / "fresh" / f"{phase}-{mode}"
            phases[phase] = CATCHUP["fresh"](root)
            rows = read(root / "fresh/fresh-trials.json")
            for r in rows:
                order = historical[r["repeat"]]
                if (
                    r["topic"] != TOPICS[r["repeat"]]
                    or r["order_phase"] != phase
                    or r["peer"] != order[(r["position"] + phase) % 3]
                    or r["librdkafka"] != "2.16.0"
                ):
                    raise ValueError("unexpected fresh order or external reader")
            all_rows.extend(rows)
        groups = {}
        for group in ("all", "first", "subsequent"):
            pairs, peers = {}, {}
            for peer in ("before", "candidate", "apache"):
                rows = [
                    r
                    for r in all_rows
                    if r["peer"] == peer and (group == "all" or (r["repeat"] == 0) == (group == "first"))
                ]
                pairs[peer] = {(r["order_phase"], r["repeat"]): COUNT * 1e9 / r["scan_ns"] for r in rows}
                peers[peer] = {
                    "verified": len(rows),
                    "records_s": round(median(pairs[peer].values())),
                    "first_ms_p50_p95_p99": tails([r["first_batch_ns"] for r in rows]),
                    "scan_ms_p50_p95_p99": tails([r["scan_ns"] for r in rows]),
                }
            ratios = {}
            for n in ("before", "apache"):
                matched = {k: (v, pairs[n][k]) for k, v in pairs["candidate"].items()}
                if group == "first":
                    # One opening round per fresh process gives no within-phase variation to resample.
                    left, right = zip(*matched.values())
                    ratios[n] = [round(median(left) / median(right), 4)]
                else:
                    ratios[n] = CATCHUP["interval"](matched, random.Random(5057))
            rate = peers["candidate"]["records_s"]
            groups[group] = {
                "peers": peers,
                "candidate_over": ratios,
                "candidate_over_pin": round(rate / PIN, 4),
                "remaining_to_target": round(69 * PIN / rate, 4),
            }
        result[mode] = {"groups": groups, "per_phase": phases}
    return result


def fixed(w, repeat=False):
    peers_in_run = (*PEERS, "candidate_copy") if repeat else PEERS
    cases = [(64, 1_048_576, client) for client in ("java", "native")] if repeat else None
    rows, identities = CATCHUP["load_series"](
        w, "repeat" if repeat else "fixed", False, peers_in_run, cases
    )
    pins = read(HERE.parent / "rf1-catchup-20261204/pins.json")
    hashes = identities[0]["hashes"]
    if hashes["layout"] != pins["layout_sha256"]:
        raise ValueError("stopped history differs from its prospective pin")
    if repeat and hashes["candidate_copy"] != hashes["candidate"]:
        raise ValueError("the control requires identical candidate executables")
    cells = []
    for cell in pins["warm"]:
        if cases is not None and (cell["batch"], cell["page"], cell["client"]) not in cases:
            continue
        selected = [r for r in rows if all(r[k] == cell[k] for k in ("batch", "page", "client"))]
        rates, peers = {}, {}
        for peer in peers_in_run:
            attempts = [r for r in selected if r["peer"] == peer]
            ok = [r for r in attempts if r["outcome"] == "verified"]
            rates[peer] = {(r["phase"], r["repeat"]): CATCHUP["speed"](r) for r in attempts}
            peers[peer] = {
                "attempts": len(attempts),
                "verified": len(ok),
                "outcomes": dict(Counter(r["outcome"] for r in attempts)),
                "records_s": round(median(rates[peer].values())),
                "first_ms_p50_p95_p99": tails([r["first_ns"] for r in ok]),
                "scan_ms_p50_p95_p99": tails([r["scan_ns"] for r in ok]),
                "median_broker_read_syscalls": median(r["broker_read_syscalls"] for r in ok),
            }
        ratios = {
            n: CATCHUP["interval"](
                {k: (v, rates[n][k]) for k, v in rates["candidate"].items()}, random.Random(6115)
            )
            for n in peers_in_run
            if n != "candidate"
        }
        cells.append(
            dict(
                batch=cell["batch"],
                page=cell["page"],
                client=cell["client"],
                peers=peers,
                own_pin_records_s=cell["baseline_records_s"],
                own_pin_ratio=round(peers["candidate"]["records_s"] / cell["baseline_records_s"], 4),
                candidate_over=ratios,
            )
        )
    return cells, hashes


def api_versions(w):
    snapshots = []
    for run in ("fixed-0", "fixed-1", "repeat-0", "repeat-1"):
        snapshot = read(w / run / "api-versions.json")
        if (
            snapshot["rf1"] != snapshot["candidate"]
            or snapshot.get("candidate_copy", snapshot["rf1"]) != snapshot["rf1"]
        ):
            raise ValueError("RF1 operators advertised different wire versions")
        snapshots.append({name: snapshot[name] for name in ("rf1", "apache")})
    if any(snapshot != snapshots[0] for snapshot in snapshots[1:]):
        raise ValueError("live ApiVersions changed between phases")
    return snapshots[0]


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("results", type=Path)
    args = parser.parse_args()
    root = args.results
    cells, hashes = fixed(root)
    repeated, repeat_hashes = fixed(root, repeat=True)
    if any(repeat_hashes[k] != v for k, v in hashes.items()):
        raise ValueError("repeat used different binaries or histories")
    builds = {"before": hashes["rf1"], "candidate": hashes["candidate"]}
    seed = read(root / "seed/native-identity.json")
    stages = runpy.run_path(str(HERE / "stages.py"))["report"](root, seed, builds, captures, tails)
    output = {
        "socket_stages": stages,
        "hashes": hashes,
        "original_pin": PIN,
        "original_target": 69 * PIN,
        "disk": journal_reads(root, seed, builds),
        "wire": wire(root, seed, builds),
        "fresh": fresh(root),
        "fixed_readers": cells,
        "batched_mib_repeat": repeated,
        "advertised_api_versions": api_versions(root),
        "native_queue": runpy.run_path(str(HERE / "queue_report.py"))["report"](root, hashes, tails),
    }
    print(json.dumps(output, indent=2, sort_keys=True))
