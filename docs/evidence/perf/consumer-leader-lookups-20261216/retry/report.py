"""Check RF1 ListOffsets recovery and summarize the separate healthy timing runs."""
import json
from pathlib import Path
import random
import re
import sys

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent))
from offset_report import BLOCKS, REPS, compare, load
from sparse import verify as verify_sparse

if not __debug__:
    raise RuntimeError("enable assertions for the evidence checks")


def unique(pairs):
    result = dict(pairs)
    assert len(result) == len(pairs), "duplicate JSON key"
    return result


def check_recovery(data):
    assert set(data) == {"sha256", "runs"}
    hashes = data["sha256"]
    assert set(hashes) == {"operator", "before", "after"}
    assert len(set(hashes.values())) == 3
    assert all(re.fullmatch("[0-9a-f]{64}", digest) for digest in hashes.values())
    timeout = "legacy-before-timeout"
    expected = {timeout: ("legacy", 1024, {"before"}, {"cold 4096"})}
    for mode in ("legacy", "kafka"):
        for cap in (1024, 4096):
            cases = {f"{kind} {cap}" for kind in ("cold", "mixed", "warm")}
            expected[f"{mode}-{cap}"] = (mode, cap, {"before", "after"}, cases)
        expected[f"{mode}-recover-cold"] = (mode, 1024, {"after"}, {"cold 4096"})
        expected[f"{mode}-recover-cached"] = (mode, 1024, {"after"}, {"warm 2049", "mixed 4096"})

    assert set(data["runs"]) == set(expected)
    calls = keys = failures = sockets = 0
    for label, (mode, cap, peers, cases) in expected.items():
        run = data["runs"][label]
        assert set(run) == {"mode", "cap", "accepted", "joined", "worker_failures", "queries"}, label
        assert all(type(run[k]) is int for k in ("cap", "accepted", "joined", "worker_failures"))
        assert (run["mode"], run["cap"], run["worker_failures"]) == (mode, cap, 0), label
        # Readiness and topic creation precede one fresh process per query.
        assert run["accepted"] == run["joined"] >= 2 + len(peers) * len(cases), label
        sockets += run["joined"]
        assert set(run["queries"]) == peers, label
        for peer, queries in run["queries"].items():
            assert set(queries) == cases, (label, peer)
            for case, row in queries.items():
                assert all(type(v) is int and v > 0 for k, v in row.items() if k != "outcome")
                if label == timeout:
                    assert set(row) == {"outcome", "process_ns"}
                    assert row["outcome"] == "Error: Timeout" and row["process_ns"] >= 29_000_000_000
                    failures += 1
                    continue
                assert set(row) == {"outcome", "process_ns", "wall_ns", "poll_ns", "longest_ns", "polls"}
                assert row["outcome"] == "verified", (label, peer, case)
                assert row["process_ns"] >= row["wall_ns"] >= row["poll_ns"] >= row["longest_ns"]
                calls += 1
                keys += int(case.split()[1])
    assert (calls, keys, failures) == (30, 81_922, 1)
    print(f"{calls} verified calls, {keys} offsets, {failures} expected timeout, {sockets} joined sockets")
    for label, run in data["runs"].items():
        print(label, run["joined"], "sockets")
        for peer, queries in run["queries"].items():
            for case, row in queries.items():
                elapsed = row.get("wall_ns", row["process_ns"]) / 1e6
                clock = "query" if "wall_ns" in row else "process"
                print(f"  {peer} {case}  {row['outcome']}  {clock} {elapsed:.3f} ms")


def wall_p99_ratio(rows):
    # The nearest-rank p99 of 24 blocks of six calls is the second largest.
    assert BLOCKS * REPS == 144
    samples = [[[rows[i, j, p][0] for j in range(REPS)] for i in range(BLOCKS)]
               for p in ("before", "after")]

    def estimate(ids):
        old, new = (sorted(t for i in ids for t in blocks[i])[-2] for blocks in samples)
        return old / new

    rng = random.Random(261216)
    bounds = sorted(estimate(rng.choices(range(BLOCKS), k=BLOCKS)) for _ in range(2000))
    return f"{estimate(range(BLOCKS)):.3f} [{bounds[49]:.3f},{bounds[1949]:.3f}]"


def main(root):
    recovery = json.loads((root / "recovery.json").read_text(), object_pairs_hook=unique)
    populated = json.loads((root / "sparse.json").read_text(), object_pairs_hook=unique)
    check_recovery(recovery)
    verify_sparse(populated)
    assert recovery["sha256"]["operator"] == populated["operator"]
    for cpu in (4, 1):
        print(f"CPU {cpu}  p50/p99 us for before after copy   before/after   after/copy (p50)")
        for case, rows in sorted(load(root / f"cpu-{cpu}.csv.gz").items()):
            for metric, name in enumerate(("wall", "poll", "longest")):
                print(*case, name, compare(rows, metric))
            print(*case, "wall p99 before/after", wall_p99_ratio(rows))


if __name__ == "__main__":
    main(Path(sys.argv[1]) if len(sys.argv) > 1 else HERE)
