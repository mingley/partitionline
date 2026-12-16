"""Replay scan comparisons and the separate scheduled workload from saved observations."""
from collections import Counter, defaultdict
import gzip
import hashlib
import json
from math import ceil
from pathlib import Path
import random
import runpy
from statistics import median
import sys

STUDY = runpy.run_path("docs/evidence/perf/poll-window-20261204/summarize.py")
CLIENTS = STUDY["PREVIOUS"]["READERS"]
PERIOD = 100_000_000
ROUNDS = 12


def checked_identity(folder, phase, source):
    info = json.loads((folder / "identity.json").read_text())
    assert info["phase"] == phase and info["page"] == 1048576
    for key in ("broker_cpu", "client_cpu"):
        assert source[key] == info[key]
    for key in (*CLIENTS, "java_jar", "layout"):
        assert source["sha256"][key] == info["sha256"][key]
    return info


def quantiles(values):
    ordered = sorted(values)
    return dict(p50=median(ordered), p95=ordered[ceil(.95 * len(ordered)) - 1],
                p99=ordered[ceil(.99 * len(ordered)) - 1])


def scheduled(raw, sources):
    bursts = defaultdict(list)
    by_client = defaultdict(list)
    orders = set()
    for phase in range(2):
        folder = raw / f"pace-{phase}"
        info = checked_identity(folder, phase, sources[phase])
        assert (info["topic"], info["count"], info["cap"], info["period_ns"]) == (
            "catchup-b64", 262144, 8192, PERIOD)
        assert info["broker"] == "apache" and info["isolation"] == "read_committed"
        with gzip.open(folder / "paced.jsonl.gz", "rt") as handle:
            previous_end = 0
            for block in range(-1, ROUNDS):
                order = []
                for position in range(len(CLIENTS)):
                    for index in range(10):
                        row = json.loads(next(handle))
                        result = row["result"]
                        if index == 0:
                            origin = row["due"]
                            order.append(row["client"])
                        assert (row["block"], row["position"], row["index"]) == (block, position, index)
                        assert row["client"] == order[-1] and row["due"] == origin + PERIOD * index
                        assert row["start"] >= max(previous_end, row["due"])
                        previous_end = row["end"]
                        assert 0 < result["first_ns"] <= result["scan_ns"] <= result["lifecycle_ns"]
                        assert result["lifecycle_ns"] <= row["end"] - row["start"]
                        assert result["outcome"] == "verified" and result["verified_scans"] == 1
                        assert result["records"] == sum(result["poll_records"]) == info["count"]
                        assert 0 <= min(result["poll_records"]) <= max(result["poll_records"]) <= info["cap"]
                        assert len(result["poll_ns"]) == len(result["poll_records"])
                        if block >= 0:
                            name = row["client"]
                            ns = row["end"] - row["due"]
                            bursts[phase, block, name].append(ns)
                            by_client[name].append(ns)
                    assert len(set(order)) == len(order)
                assert set(order) == set(CLIENTS)
                if block >= 0:
                    orders.add(tuple(order))
            assert not handle.readline()
    assert len(orders) == 24
    times = {c: quantiles(by_client[c]) for c in CLIENTS}
    # Keep all arrivals in a burst together. Draw the same blocks for every client.
    rng = random.Random(31823)
    samples = defaultdict(list)
    for _ in range(5000):
        pairs = [(phase, block) for phase in range(2)
                 for block in rng.choices(range(ROUNDS), k=ROUNDS)]
        clocks = {c: quantiles([ns for p, b in pairs for ns in bursts[p, b, c]]) for c in CLIENTS}
        for name in CLIENTS:
            if name != "candidate":
                for q in clocks[name]:
                    samples[name, q].append(clocks[name][q] / clocks["candidate"][q])
    ratios = {}
    for (name, q), draws in samples.items():
        draws.sort()
        ratios.setdefault(name, {})[q] = dict(ratio=times[name][q] / times["candidate"][q],
                                              within_phase_bootstrap95=[draws[124], draws[4874]])
    return dict(period_ns=PERIOD, calls_per_reader=240, latency_ns=times,
                over_period={c: sum(ns > PERIOD for ns in by_client[c]) for c in CLIENTS},
                speedup=ratios)


def fixed_readers(raw, level):
    """Pair the two servers within each external reader, placement and round."""
    data = STUDY["PREVIOUS"]["collect"](raw, [level + "-0", level + "-1"],
                                        CLIENTS, STUDY["CASES"], level)
    stats = STUDY["STATS"]
    rows = []
    for reader in ("java", "librdkafka"):
        for broker, topic, cap in STUDY["CASES"]:
            if broker != "rf1":
                continue
            a = data[("rf1", topic, cap), reader]
            b = data[("apache", topic, cap), reader]
            assert a.keys() == b.keys() and len(a) == 2 * ROUNDS
            rows.append(dict(reader=reader, topic=topic, cap=cap, isolation=level,
                             rf1=stats["report"](list(a.values())),
                             apache=stats["report"](list(b.values())),
                             throughput=stats["paired"](a, b, 426 + len(rows)),
                             first_delivery_speedup=stats["paired"](
                                 b, a, 436 + len(rows), metric=lambda r: r["first_ns"])))
    return rows


def report(raw):
    sources = [json.loads((raw / f"read_committed-{p}/identity.json").read_text()) for p in range(2)]
    digest = hashlib.sha256((raw / "layout.json").read_bytes()).hexdigest()
    primary, brokers, outcomes = [], [], Counter()
    for level in STUDY["LEVELS"]:
        for phase in range(2):
            folder = raw / f"{level}-{phase}"
            info = checked_identity(folder, phase, sources[phase])
            assert info["sha256"] == sources[0]["sha256"] and info["sha256"]["layout"] == digest
            assert (info["rounds"], info["warmups"], info["mode"]) == (ROUNDS, 2, "compare")
            with gzip.open(folder / "scans.jsonl.gz", "rt") as handle:
                for line in handle:
                    row = json.loads(line)
                    if row["repeat"] >= 0:
                        outcomes[row["result"]["outcome"]] += 1
        primary.extend(STUDY["series"](raw, level, CLIENTS, STUDY["CASES"], level))
        brokers.extend(fixed_readers(raw, level))
    assert outcomes == {"verified": 1536}
    return dict(outcomes=dict(primary=outcomes), primary=primary, brokers=brokers,
                scheduled=scheduled(raw, sources))


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("enable assertions")
    print(json.dumps(report(Path(sys.argv[1])), indent=2, allow_nan=False))
