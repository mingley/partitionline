"""Validate public offset results and report independent, paired placements."""
import collections
import csv
import gzip
import itertools
import json
from pathlib import Path
import random
import statistics
import sys


PEERS = ("before", "after", "copy")
CASES = {("cold", 1), ("warm", 1), ("cold", 1024), ("mixed", 1024), ("warm", 1024)}
BLOCKS = 24
REPS = 6


def load(path):
    groups = collections.defaultdict(dict)
    with gzip.open(path, "rt", newline="") as src:
        for row in csv.DictReader(src):
            case = row["case"], int(row["n"])
            block, rep = int(row["block"]), int(row["rep"])
            key = (block, rep, row["peer"])
            assert key not in groups[case] and row["peer"] in PEERS
            assert 0 <= block < BLOCKS and 0 <= rep < REPS
            wall, poll, longest, count, pos = (int(row[k]) for k in
                ("wall_ns", "poll_ns", "longest_ns", "polls", "position"))
            assert wall >= poll >= longest > 0 and count > 0
            groups[case][key] = (wall, poll, longest, pos)
    assert set(groups) == CASES
    for rows in groups.values():
        orders = collections.Counter()
        for i in range(BLOCKS):
            order = tuple(rows[i, 0, p][3] for p in PEERS)
            orders[order] += 1
            for j in range(REPS):
                assert tuple(rows[i, j, p][3] for p in PEERS) == order
        assert orders == {p: 4 for p in itertools.permutations(range(3))}
    return groups


def compare(rows, metric):
    grouped = [[[rows[i, j, p][metric] for j in range(REPS)] for i in range(BLOCKS)]
               for p in PEERS]

    def medians(blocks):
        return [statistics.median(t for i in blocks for t in samples[i]) for samples in grouped]

    point = medians(range(BLOCKS))
    # 144 observations. The second-largest value is the nearest-rank p99.
    tails = [sorted(itertools.chain.from_iterable(samples))[-2] for samples in grouped]
    bounds = [[], []]
    rng = random.Random(261216)
    for _ in range(2000):
        values = medians(rng.choices(range(BLOCKS), k=BLOCKS))
        for i, draws in enumerate(bounds):
            draws.append(values[i] / values[i + 1])
    result = []
    for i, draws in enumerate(bounds):
        draws.sort()
        result.append(f"{point[i]/point[i+1]:.3f} [{draws[49]:.3f},{draws[1949]:.3f}]")
    values = " ".join(f"{m/1000:.1f}/{t/1000:.1f}" for m, t in zip(point, tails))
    return values + "  " + "  ".join(result)


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("enable assertions")
    root = Path(sys.argv[1]) if len(sys.argv) > 1 else Path(__file__).resolve().parent
    for cpu in (4, 1):
        print(f"CPU {cpu}   p50/p99 us for before after copy   before/after   after/copy (p50)")
        for case, rows in sorted(load(root / f"cpu-{cpu}.csv.gz").items()):
            for m, label in enumerate(("wall", "poll", "longest")):
                print(*case, label, compare(rows, m))
    sample = json.loads((root / "oversize.json").read_text())
    for peer in PEERS[:2]:
        r = sample[peer]
        assert r["accepted"] == r["joined"] and r["result"] == "Error: Timeout"
        print(peer, "4096 keys", r["accepted"], "total connections", r["result"])
    limits = json.loads((root / "limit.json").read_text())
    assert set(limits) == {"legacy", "kafka"}
    for mode, clients in limits.items():
        assert set(clients) == {"before", "after"}
        for client, probes in clients.items():
            assert set(probes) == {"cold 4096", "mixed 4096", "warm 4096"}
            for wall, poll, longest, count in probes.values():
                assert wall >= poll >= longest > 0 and count > 0
            print(mode, client, "three 4096-key calls completed")
