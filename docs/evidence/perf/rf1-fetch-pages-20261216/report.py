"""Validate two pages.py recordings and compare total wire time per four-page scan."""
import gzip
import itertools
import json
import math
from pathlib import Path
import random
from statistics import median
import sys

BROKERS = ("before", "candidate", "copy", "apache")
TOPICS = {"catchup-b1": 49152, "catchup-b64": 262144}
PAIRS = (("before", "candidate"), ("before", "apache"),
         ("candidate", "copy"), ("candidate", "apache"))
BLOCKS = 24
DRAWS = 5000


def load(root):
    info = json.loads((root / "identity.json").read_text())
    placement = (info.pop("broker_cpu"), info.pop("client_cpu"))
    assert placement[0] != placement[1] and info["layout"]["apache"] == info["layout"]["rf1"]
    assert set(info["sha256"]) == set(BROKERS)
    assert info["sha256"]["candidate"] == info["sha256"]["copy"]
    expected = dict(version=6, wait_ms=10, min_bytes=1, page_bytes=1048576, order_seed=38107,
                    isolation="read_committed", blocks=BLOCKS, repeats=4, warm_blocks=2)
    assert all(info[k] == v for k, v in expected.items())
    for topic, count in TOPICS.items():
        assert info["layout"]["apache"][topic]["records"] == count
        offsets = info["offsets"][topic]
        assert len(offsets) == 4 and offsets[0] == 0 and offsets[-1] < count
        assert offsets == sorted(set(offsets))
    orders = list(itertools.permutations(BROKERS))
    random.Random(info["order_seed"]).shuffle(orders)
    groups = {t: {b: [[] for _ in range(BLOCKS)] for b in BROKERS} for t in TOPICS}
    with gzip.open(root / "scans.jsonl.gz", "rt") as f:
        for block in range(-2, BLOCKS):
            order = orders[block % BLOCKS]
            for repeat in range(4):
                for topic in sorted(TOPICS, reverse=bool((block + repeat) % 2)):
                    for pos, broker in enumerate(order[repeat:] + order[:repeat]):
                        row = json.loads(f.readline())
                        key = tuple(row[k] for k in ("block", "repeat", "topic", "position", "broker"))
                        assert key == (block, repeat, topic, pos, broker), (root, key)
                        assert row["records"] == TOPICS[topic]
                        for field in ("fetch_ns", "partial_per_page"):
                            assert len(row[field]) == 4
                            assert all(type(x) is int and x >= 0 for x in row[field])
                        assert min(row["fetch_ns"]) > 0 and sum(row["fetch_ns"]) == row["scan_ns"]
                        assert sum(row["partial_per_page"]) == row["partial_bytes"]
                        assert row["partial_per_page"][-1] == 0
                        assert broker == "apache" or row["partial_bytes"] == 0
                        if block >= 0:
                            groups[topic][broker][block].append(row["scan_ns"])
        assert not f.readline(), "extra observations"
    return placement, info, groups


def summarize(samples):
    def times(draw):
        return {b: median(n for i in draw for n in blocks[i]) for b, blocks in samples.items()}

    point = times(range(BLOCKS))
    for b, blocks in samples.items():
        assert all(len(row) == 4 for row in blocks)
        values = sorted(itertools.chain.from_iterable(blocks))
        p99 = values[math.ceil(.99 * len(values)) - 1]
        print(f"  {b:10} p50 {point[b]/1e6:7.3f} ms   p99 {p99/1e6:7.3f} ms")
    draws = {pair: [] for pair in PAIRS}
    rng = random.Random(53117)
    for _ in range(DRAWS):
        # Each sampled block retains all repeats and the same servers in their original order.
        sample = times(rng.choices(range(BLOCKS), k=BLOCKS))
        for (a, b), values in draws.items():
            values.append(sample[a] / sample[b])
    for (a, b), values in draws.items():
        values.sort()
        print(f"  {a+'/'+b:18} {point[a]/point[b]:.4f}  [{values[124]:.4f}, {values[4874]:.4f}]")


if __name__ == "__main__":
    if not __debug__ or len(sys.argv) != 3:
        raise SystemExit("Use python3 -B report.py DIR1 DIR2 with assertions enabled")
    first, second = [load(Path(arg)) for arg in sys.argv[1:]]
    assert first[0] != second[0] and first[1] == second[1], "check placements and binary identities"
    print("Each server and topic has 96 measured scans plus 8 excluded warmups per placement.")
    print("Nearest-rank p99 is the sample maximum. Ratios divide median time on the left by")
    print("median time on the right. Brackets show paired 95% intervals from 5,000 block draws.")
    for (server, client), _, groups in (first, second):
        for topic, samples in groups.items():
            print(f"\nBroker CPU {server}, client CPU {client}, {topic}")
            summarize(samples)
