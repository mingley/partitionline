"""Recompute external group, cooperative pacing and original RF1 readback checks."""

import argparse
import csv
import json
from pathlib import Path
import random
import runpy
from statistics import median

HERE = Path(__file__).resolve().parent
COMMON = runpy.run_path(str(HERE.parent / "rf1-catchup-20261204/report.py"))
quantile, interval = COMMON["quantile"], COMMON["interval"]


def read(p):
    return json.loads(p.read_text())


def timing(ns):
    return [round(quantile(ns, p) / 1e6, 5) for p in (0.5, 0.95, 0.99, 1)]


def pacing(root):
    folder = root / "pacing"
    result = {}
    for who in ("before", "candidate"):
        peer = {}
        for profile in ("debug", "release"):
            sizes = {}
            for phase in (0, 1):
                with (folder / f"{phase}-{who}-{profile}-first_poll.tsv").open() as f:
                    seen = set()
                    for count, run, first, drop, ready in csv.reader(f, delimiter="\t"):
                        n, r = int(count), int(run)
                        if (n, r) in seen or (ready == "true") != (n == 512):
                            raise ValueError("first-poll execution differs")
                        seen.add((n, r))
                        if r >= 0:
                            firsts, drops = sizes.setdefault(n, ([], []))
                            firsts.append(int(first))
                            drops.append(int(drop))
                if seen != {(n, r) for n in (512, 8192, 262144, 2_000_000) for r in range(-2, 24)}:
                    raise ValueError("incomplete first-poll trials")
            peer[profile] = {
                n: dict(calls=len(firsts), first_poll_ms=timing(firsts), drop_ms=timing(drops))
                for n, (firsts, drops) in sizes.items()
            }
        timers = {}
        for phase in (0, 1):
            seen = set()
            with (folder / f"{phase}-{who}-debug-group_timer.tsv").open() as f:
                for r, mode, wake, drop, events in csv.reader(f, delimiter="\t"):
                    r = int(r)
                    if (r, mode) in seen:
                        raise ValueError("duplicate timer")
                    seen.add((r, mode))
                    polls = [int(item.split(":")[1]) for item in events.split(",")]
                    if not polls or int(drop) < int(wake):
                        raise ValueError("incomplete poll")
                    if r >= 0:
                        runs = timers.setdefault(mode, [])
                        runs.append((int(drop), max(polls)))
            if seen != {(r, m) for r in range(-2, 18) for m in ("true", "false")}:
                raise ValueError("missing timer trials")
        peer["timer"] = {
            ("event_interval_1" if k == "true" else "default"): dict(
                runs=len(v),
                wake_and_drop_ms=timing([t for t, _ in v]),
                at_least_80_ms=sum(t >= 80_000_000 for t, _ in v),
                longest_poll_ms=timing([t for _, t in v]),
            )
            for k, v in timers.items()
        }
        units = [r for r in read(folder / "unit-trials.json") if r["peer"] == who]
        if len(units) != 24 or {(r["phase"], r["repeat"], r["cpu"]) for r in units} != {
            (s, n, [0, 3][s]) for s in range(2) for n in range(12)
        }:
            raise ValueError("incomplete unit replays")
        peer["unchanged_timer_test"] = {
            "runs": len(units),
            "failures": [r for r in units if r["status"] != 0],
        }
        result[who] = peer
    return result


def groups(root):
    rows = []
    for phase in (0, 1):
        data = read(root / f"live-{phase}.json")
        run = data["workflows"]
        if data["phase"] != phase or data["librdkafka"] != "2.16.0" or len(run) != 6:
            raise ValueError("missing live group phase")
        for i, r in enumerate(run):
            peer = ("before", "candidate", "java")[(i + phase) % 3]
            wire = r["wire"]
            initial = [["owned-a", p, 4] for p in range(4)]
            final = initial + [["owned-b", p, 4] for p in range(4)]
            if (
                r["peer"] != peer
                or r["verified_records"] != 32
                or r["generations"][0] >= r["generations"][1]
                or wire["version"] != 3
                or wire["generation"] != r["generations"][0]
                or wire["topics"] != ["owned-a"]
                or wire["owned"] != [["owned-a", [0, 1, 2, 3]]]
                or r["initial_commits"] != initial
                or r["final_commits"] != final
            ):
                raise ValueError("incomplete owned partitions, bytes or committed offsets")
            rows.append(r)
    return dict(
        workflows=len(rows),
        groups=len({r["group"] for r in rows}),
        verified_records=sum(r["verified_records"] for r in rows),
        final_partition_offsets=sum(len(r["final_commits"]) for r in rows),
        raw="live-{0,1}.json",
        user_data_by_peer={
            p: list(dict.fromkeys(r["wire"]["user_data"] for r in rows if r["peer"] == p))
            for p in ("before", "candidate", "java")
        },
    )


def broker(root):
    peers = ("before", "candidate", "apache")
    order = (
        ("apache", "before", "candidate"),
        ("before", "candidate", "apache"),
        ("candidate", "apache", "before"),
        ("candidate", "before", "apache"),
        ("before", "apache", "candidate"),
        ("apache", "candidate", "before"),
    )
    rows = []
    for phase in range(3):
        directory = root / "broker" / str(phase)
        COMMON["fresh"](directory)
        found = read(directory / "fresh" / "fresh-trials.json")
        for r in found:
            if (
                r["order_phase"] != phase
                or r["peer"] != order[r["repeat"]][(r["position"] + phase) % 3]
                or r["records"] != 4500
                or r["librdkafka"] != "2.16.0"
                or r["topic"] != f"fresh-rf1-{r['repeat']}"
                or not 0 < r["first_batch_ns"] <= r["scan_ns"]
            ):
                raise ValueError("original broker readback clock or order differs")
            rows.append(r)
    result = {}
    for name in ("all", "first", "later"):
        samples = [r for r in rows if name == "all" or ((r["repeat"] == 0) == (name == "first"))]
        rates = {
            p: {(r["order_phase"], r["repeat"]): 4500e9 / r["scan_ns"] for r in samples if r["peer"] == p}
            for p in peers
        }
        metrics = {}
        for p in peers:
            selected = [r for r in samples if r["peer"] == p]
            metrics[p] = {
                "scans": len(selected),
                "records_s": round(median(rates[p].values())),
                "scan_ms": timing([r["scan_ns"] for r in selected]),
                "first_batch_ms": timing([r["first_batch_ns"] for r in selected]),
            }
        rate = median(rates["candidate"].values())
        metrics.update(over_original_pin=round(rate / 95632, 4), remaining=round(6598608 / rate, 4))
        for p in ("before", "apache"):
            paired = {k: (v, rates[p][k]) for k, v in rates["candidate"].items()}
            # Each first-history stratum has one observation and no within-start variation to resample.
            if name == "first":
                metrics["over_" + p] = [round(rate / median(rates[p].values()), 4), None, None]
            else:
                metrics["over_" + p] = interval(paired, random.Random(518))
        result[name] = metrics
    return dict(
        pin_records_s=95632,
        target_records_s=6598608,
        operator_sha256=(root / "broker/operator.sha256").read_text().split()[0],
        scans=len(rows),
        verified_records=sum(r["records"] for r in rows),
        samples=result,
    )


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("receipts", type=Path)
    p.add_argument("output", type=Path)
    a = p.parse_args()
    result = {
        "ms_summary_order": ["median", "p95", "p99", "max"],
        "groups": groups(a.receipts),
        "pacing": pacing(a.receipts),
        "broker": broker(a.receipts),
    }
    a.output.write_text(json.dumps(result, indent=2) + "\n")
