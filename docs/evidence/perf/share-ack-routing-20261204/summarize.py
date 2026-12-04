"""Validate complete histories and calculate the prospective pins, public comparisons and routing results."""

import argparse
import csv
import json
import math
from pathlib import Path
import random
from statistics import median

SIZES = (1, 64, 1024)


def get(path):
    return json.loads(path.read_text())


def save(path, data):
    path.write_text(json.dumps(data, indent=2) + "\n")


def pct(xs, p):
    return sorted(xs)[math.ceil(len(xs) * p / 100) - 1]


def load_window(path):
    run, enclosed = get(path / "run.json"), get(path / "verification.json")
    names = run["names"]
    rows = [
        json.loads(line) for line in (path / "windows.jsonl").read_text().splitlines()
    ]
    sizes = run["sizes"]
    count = (run["rounds"] + run["warm_rounds"]) * sum(sizes)
    assert len(rows) == (run["rounds"] + run["warm_rounds"]) * len(names) * len(sizes)
    assert enclosed["verified_receipts"] == enclosed["fence_offset"] == count
    assert enclosed["after"] == enclosed["recovered"] == [0, count] and enclosed[
        "after_fence"
    ] == [0, count + 1]
    assert set(enclosed["groups"]) == set(names) and all(
        count <= n <= count + 1 for n in enclosed["groups"].values()
    )
    expected = {
        (i, n, s)
        for i in range(-run["warm_rounds"], run["rounds"])
        for n in names
        for s in sizes
    }
    assert {(r["repeat"], r["peer"], r["count"]) for r in rows} == expected
    assert all(
        r["ok"]
        and r["verified"] == r["count"]
        and 0 < r["confirmed_ack_ns"] <= r["poll_verify_ack_ns"]
        for r in rows
    )
    for n in names:
        offset = 0
        for r in rows:
            if r["peer"] == n:
                assert r["start"] == offset
                offset += r["verified"]
        assert offset == count
    return run, [r for r in rows if r["repeat"] >= 0]


def rate(rows):
    return median(r["count"] * 1e9 / r["poll_verify_ack_ns"] for r in rows)


def values(rows):
    out = {
        "attempts": len(rows),
        "successes": sum(r["ok"] for r in rows),
        "verified_records": sum(r["verified"] for r in rows),
        "poll_batches": sum(r["batches"] for r in rows),
        "median_records_s": round(rate(rows)),
    }
    for field in ("poll_verify_ack_ns", "confirmed_ack_ns"):
        ns = [r[field] for r in rows]
        out[field] = dict(p50=round(median(ns)), p95=pct(ns, 95), p99=pct(ns, 99))
    return out


def freeze(out, phases):
    assert (
        not out.exists()
    ), "pins are immutable; use an empty output path for a new study"
    data = [load_window(p) for p in phases]
    assert all(
        run["mode"] == "pin" and len(set(run["driver_sha256"].values())) == 1
        for run, _ in data
    )
    rows = [r for _, xs in data for r in xs]
    assert len({run["cluster_id"] for run, _ in data}) == len(data)
    result = {}
    for s in SIZES:
        chosen = [r for r in rows if r["count"] == s]
        pin = round(rate(chosen))
        result[str(s)] = {**values(chosen), "target_69x_records_s": 69 * pin}
    save(out, result)


def compare(out, pins_path, phases):
    pins = get(pins_path)
    phases = [load_window(p) for p in phases]
    assert len({run["cluster_id"] for run, _ in phases}) == len(phases)
    assert all(run["mode"] == "comparison" for run, _ in phases)
    rows = [r for _, xs in phases for r in xs]
    rng = random.Random(48163)
    result = {}
    sizes = phases[0][0]["sizes"]
    assert all(run["sizes"] == sizes for run, _ in phases)
    for s in sizes:
        cells = {}
        for n in phases[0][0]["names"]:
            subset = [r for r in rows if r["count"] == s and r["peer"] == n]
            cells[n] = values(subset)
            cells[n]["phase_medians_records_s"] = [
                round(rate([r for r in xs if r["peer"] == n and r["count"] == s]))
                for _, xs in phases
            ]
        ratios = {}
        for n in ("before", "published", "java"):
            a, b = [], []
            for run, xs in phases:
                indexed = {
                    (r["repeat"], r["peer"]): r["poll_verify_ack_ns"]
                    for r in xs
                    if r["count"] == s
                }
                a.append([indexed[i, "candidate"] for i in range(run["rounds"])])
                b.append([indexed[i, n] for i in range(run["rounds"])])
            ratios_ns = []
            tail_ratios = []
            for _ in range(2000):
                x, y = [], []
                for ac, bc in zip(a, b):
                    # Resample four successive rounds per draw, stratified by fresh broker.
                    size = len(ac)
                    assert size % 4 == 0
                    for _ in range(size // 4):
                        start = 4 * rng.randrange(size // 4)
                        x.extend(ac[start : start + 4])
                        y.extend(bc[start : start + 4])
                ratios_ns.append(median(y) / median(x))
                tail_ratios.append(pct(x, 99) / pct(y, 99))
            ratios[n] = {
                "records_s_ratio": round(
                    cells["candidate"]["median_records_s"]
                    / cells[n]["median_records_s"],
                    4,
                ),
                "paired_95_interval": [
                    round(pct(ratios_ns, q), 4) for q in (2.5, 97.5)
                ],
                "p99_latency_ratio": round(
                    cells["candidate"]["poll_verify_ack_ns"]["p99"]
                    / cells[n]["poll_verify_ack_ns"]["p99"],
                    4,
                ),
                "paired_p99_95_interval": [
                    round(pct(tail_ratios, q), 4) for q in (2.5, 97.5)
                ],
            }
        ra = cells["candidate"]["median_records_s"]
        pin = pins[str(s)]
        result[str(s)] = {
            "peers": cells,
            "candidate_over_peer": ratios,
            "pin_records_s": pin["median_records_s"],
            "target_records_s": pin["target_69x_records_s"],
            "candidate_over_pin": round(ra / pin["median_records_s"], 4),
            "remaining_factor": round(pin["target_69x_records_s"] / ra, 3),
        }
    save(out, result)


def routes(out, paths):
    stats = {}
    histories = set()
    coverage = None
    for path in paths:
        name, phase = path.stem.split("-")
        assert name in {"before", "candidate"} and (name, phase) not in histories
        histories.add((name, phase))
        with path.open() as f:
            rows = [r for r in csv.DictReader(f) if int(r["repeat"]) >= 0]
        repeats = max(int(r["repeat"]) for r in rows) + 1
        expected = {
            (i, s, m)
            for i in range(repeats)
            for s in (1, 1025, 32768, 200000)
            for m in ("true", "false")
        }
        assert len(rows) == len(expected)
        assert {
            (int(r["repeat"]), int(r["runs"]), r["missing"]) for r in rows
        } == expected
        if coverage is None:
            coverage = expected
        assert coverage == expected
        for row in rows:
            assert (
                0 < int(row["max_poll_ns"]) <= int(row["elapsed_ns"])
                and int(row["polls"]) >= 1
            )
            stats.setdefault((name, int(row["runs"]), row["missing"]), []).append(row)
    assert all(
        (peer, phase) in histories
        for _, phase in histories
        for peer in ("before", "candidate")
    )
    result = []
    for (name, runs, missing), rows in sorted(stats.items()):
        item = dict(
            peer=name,
            runs=runs,
            missing_final_offset=missing == "true",
            samples=len(rows),
        )
        for col in (
            "polls",
            "allocations",
            "requested_bytes",
            "elapsed_ns",
            "max_poll_ns",
        ):
            v = [int(r[col]) for r in rows]
            item[col] = dict(p50=round(median(v)), p95=pct(v, 95), p99=pct(v, 99))
        result.append(item)
    save(out, result)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    for op in ("freeze", "compare", "routes"):
        sub = commands.add_parser(op)
        sub.add_argument("out", type=Path)
        if op == "compare":
            sub.add_argument("pins", type=Path)
        sub.add_argument("inputs", type=Path, nargs="+")
    args = parser.parse_args()
    if args.command == "freeze":
        freeze(args.out, args.inputs)
    elif args.command == "compare":
        compare(args.out, args.pins, args.inputs)
    else:
        routes(args.out, args.inputs)
