"""Recompute subscription throughput, individual call tails and the 69× denominators."""

import argparse
from collections import Counter, defaultdict
import gzip
import hashlib
import json
from pathlib import Path
import random
import runpy
from statistics import median

from fixtures import CASES

COMMON = runpy.run_path(str(Path(__file__).resolve().parent.parent / "rf1-catchup-20261204/report.py"))
quantile, interval = COMMON["quantile"], COMMON["interval"]
PEERS = ("before", "candidate", "copy", "java")


def read(path):
    return json.loads(path.read_text())


def digest(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def series(root, prefix, phases, primary, code, identities):
    samples = defaultdict(dict)
    calls = defaultdict(list)
    settings = []
    for phase in range(phases):
        directory = root / f"{prefix}-{phase}"
        info = read(directory / "identity.json")
        hashes = info["hashes"]
        if info["phase"] != phase or info["rounds"] != 32 or info["cpu"] != ([0, 3][phase % 2]):
            raise ValueError("phase, rounds or CPU differs from registered schedule")
        if (
            hashes["before"] != identities["before"]["executables"]["encode"]
            or hashes["fixture_cases"] != digest(root / "cases.tsv")
            or hashes["fixture_bytes"] != digest(root / "fixtures.json")
        ):
            raise ValueError("encoder or fixture digest changed")
        peers = PEERS if primary else ("before",)
        if primary:
            if (
                hashes["candidate"] != hashes["copy"]
                or hashes["candidate"] != identities[code]["executables"]["encode"]
            ):
                raise ValueError("candidate or duplicate identity mismatch")
            if (
                hashes["java"] != identities["java"]["encode"]
                or hashes["kafka"] != identities["java"]["client_jar"]
            ):
                raise ValueError("Java driver or Kafka client changed")
        warms = 16 if primary else 12
        if info["warmups"] != warms:
            raise ValueError("warmup count changed")
        by_case = {name: (count, ncalls) for name, _, count, _, ncalls in CASES}
        seen = set()
        positions = defaultdict(set)
        balance = Counter()
        with gzip.open(directory / "trials.jsonl.gz", "rt") as f:
            for line in f:
                r = json.loads(line)
                name, repeat, peer, pos, ns = r["case"], r["repeat"], r["peer"], r["position"], r["ns"]
                key = (name, repeat, peer)
                n, count = by_case[name]
                if (
                    r["phase"] != phase
                    or key in seen
                    or repeat not in range(-warms, 32)
                    or peer not in peers
                    or pos not in range(len(peers))
                    or pos in positions[name, repeat]
                    or len(ns) != count
                    or not all(type(v) is int and v > 0 for v in ns)
                ):
                    raise ValueError(f"incomplete or duplicate trial: {key}")
                seen.add(key)
                positions[name, repeat].add(pos)
                if repeat >= 0:
                    balance[name, peer, pos] += 1
                    calls[name, peer].extend(ns)
                    samples[name, peer][phase, repeat] = n * 1e9 / median(ns)
        expected = {(name, r, peer) for name in by_case for r in range(-warms, 32) for peer in peers}
        if seen != expected or any(
            balance[name, peer, pos] != 32 // len(peers)
            for name in by_case
            for peer in peers
            for pos in range(len(peers))
        ):
            raise ValueError("unbalanced schedule or missing calls")
        settings.append(info)
    return samples, calls, settings


def summarize(root):
    identities = read(root / "builds.json")
    revisions = {
        "before": "d3a496a9a990b3dc0240c3f707e7b07251b36ed9",
        "pilot": "eb04eabad10ed9608ba51e7edf03a98c03175589",
        "final": "61ef9753856f7346468b68f24130bc327cffe574",
    }
    for name, sha in revisions.items():
        if identities[name]["source"]["git"] != {"sha1": sha}:
            raise ValueError("unexpected or dirty source checkout")
    if identities["before_live"]["source"] != identities["before"]["source"]:
        raise ValueError("live baseline differs from the encoding baseline")
    if len({identities[k]["lock"] for k in ("before", "pilot", "final")}) != 1:
        raise ValueError("crate dependency locks differ")
    pin, _, pin_settings = series(root, "pin", 2, False, None, identities)
    result = {"builds": identities, "fixtures": read(root / "fixtures.json"), "cases": {}, "controls": {}}
    for label, prefix in (("pilot", "paired"), ("final", "final")):
        rates, calls, settings = series(root, prefix, 4, True, label, identities)
        result["controls"][label] = {
            "cpu_by_phase": [s["cpu"] for s in settings],
            "rounds_per_phase": 32,
            "warmup_rounds_per_phase": 16,
            "before_only_cpu": [s["cpu"] for s in pin_settings],
            "before_only_rounds_per_phase": 32,
            "before_only_warmups_per_phase": 12,
            "kernel": settings[0]["kernel"],
            "cpu_model": settings[0]["cpu_model"],
            "cpu_quota": settings[0]["quota"],
            "java_runtime": settings[0]["java"],
        }
        for idx, (name, _, _, _, _) in enumerate(CASES):
            item = result["cases"].setdefault(name, {})
            original = median(pin[name, "before"].values())
            item["pin_entries_s"] = round(original)
            item["target_entries_s"] = round(original * 69)
            group = {}
            for peer in PEERS:
                raw = calls[name, peer]
                group[peer] = {
                    "entries_s": round(median(rates[name, peer].values())),
                    "calls": len(raw),
                    "p50_us": round(median(raw) / 1000, 3),
                    "p95_us": round(quantile(raw, 0.95) / 1000, 3),
                    "p99_us": round(quantile(raw, 0.99) / 1000, 3),
                }
            for peer in ("before", "copy", "java"):
                paired = {k: (v, rates[name, peer][k]) for k, v in rates[name, "candidate"].items()}
                group["over_" + peer] = interval(paired, random.Random(517 + idx))
            candidate = median(rates[name, "candidate"].values())
            group.update(
                over_pin=round(candidate / original, 4), remaining=round(69 * original / candidate, 4)
            )
            item[label] = group
    return result


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("receipts", type=Path)
    p.add_argument("output", type=Path)
    a = p.parse_args()
    a.output.write_text(json.dumps(summarize(a.receipts), indent=2) + "\n")
