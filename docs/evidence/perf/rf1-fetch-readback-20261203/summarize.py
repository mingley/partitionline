"""Print medians, empirical tails and paired block-bootstrap intervals for the retained scans."""

import argparse
import json
import math
import random
import statistics
from pathlib import Path

PEERS = ("apache", "base", "nodelay", "candidate")
MED = statistics.median


def quantile(xs, fraction):
    return sorted(xs)[math.ceil(len(xs) * fraction) - 1]


def rate(row):
    return row["records"] * 1e9 / row["scan_ns"]


def ratio(rows, other):
    # Resample whole four-round crossover blocks. The same rounds contribute
    # both sides of each ratio of medians.
    groups = {}
    for row in rows:
        groups.setdefault(row["repeat"] // 4, {}).setdefault(row["peer"], []).append(rate(row))
    blocks = list(groups.values())
    rng = random.Random(69)
    ratios = []
    for _ in range(10000):
        sampled = rng.choices(blocks, k=len(blocks))
        left = [v for b in sampled for v in b["candidate"]]
        right = [v for b in sampled for v in b[other]]
        ratios.append(MED(left) / MED(right))
    return quantile(ratios, .025), quantile(ratios, .975)


def table(rows):
    for peer in PEERS:
        these = [row for row in rows if row["peer"] == peer]
        times = [row["scan_ns"] / 1e6 for row in these]
        first = [row["first_batch_ns"] / 1e6 for row in these]
        print(f"{peer:9}  n={len(these):2}  rec/s={MED(map(rate, these)):,.0f}  "
              f"first p50={MED(first):.3f} ms  scan p95/p99={quantile(times, .95):.3f}/"
              f"{quantile(times, .99):.3f} ms  first>40ms={sum(t > 40 for t in first)}  "
              f"read calls={MED(row['process_read_calls'] for row in these):g}")
    for other in ("base", "apache"):
        a, b = ratio(rows, other)
        print(f"candidate/{other} 95% block interval {a:.3f}–{b:.3f}")


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("short_scans", type=Path)
    p.add_argument("multipart_scans", type=Path)
    args = p.parse_args()
    rows = [r for r in json.loads(args.short_scans.read_text()) if r["repeat"] >= 0]
    table(rows)
    for page in ("8192", "1048576"):
        print(f"Fetch v6, {page}-byte pages")
        for peer in PEERS:
            these = [row for row in rows if row["peer"] == peer]
            rpc = [ns / 1e6 for row in these for ns in row["wire"][page]["fetch_ns"]]
            per_trial = [row["records"] * 1e9 / sum(row["wire"][page]["fetch_ns"]) for row in these]
            print(f"{peer:9}  RPCs={len(rpc):4}  rec/s={MED(per_trial):,.0f}  p50/p95/p99/p99.9 ms "
                  f"{MED(rpc):.3f}/{quantile(rpc, .95):.3f}/{quantile(rpc, .99):.3f}/{quantile(rpc, .999):.3f}")
    wide = json.loads(args.multipart_scans.read_text())
    for page in (65536, 1048576):
        print(f"Multipart, {page}-byte pages")
        table([r for r in wide if r["repeat"] >= 0 and r["partition_page_bytes"] == page])


if __name__ == "__main__":
    main()
