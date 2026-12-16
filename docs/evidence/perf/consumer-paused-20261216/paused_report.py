"""Read run_paused.py CSV from standard input. Times are in milliseconds."""
import csv
import math
from random import Random
from statistics import median
import sys


def check():
    rows = csv.DictReader(sys.stdin)
    groups = {}
    for block in range(12):
        for cpu in ((4, 1) if block % 2 else (1, 4)):
            for case in (("paused", "drain") if block % 4 < 2 else ("drain", "paused")):
                reverse = sys.argv[1:] == ["--repeat"]
                names = ("after", "before") if (block + cpu + int(reverse)) % 2 else ("before", "after")
                for position, name in enumerate(names):
                    group = groups.setdefault((cpu, case, name), [[] for _ in range(12)])
                    for scan in range(9):
                        row = next(rows)
                        assert [int(row[k]) for k in ("cpu", "block", "position", "scan")] == [cpu, block, position, scan]
                        assert (row["case"], row["binary"]) == (case, name)
                        a, b = int(row["stalled_ns"]), int(row["total_ns"])
                        assert 0 <= a < b and (a > 0) == (case == "paused")
                        group[block].append((a, b))
    assert next(rows, None) is None
    return groups


def report(groups, cpu, case, metric):
    def samples(name):
        return [[row[metric] / 1e6 for row in block] for block in groups[cpu, case, name]]

    def stats(blocks):
        values = sorted(v for block in blocks for v in block)
        return f"{median(values):.3f}/{values[math.ceil(len(values) * 0.99)-1]:.3f}"

    before, after = samples("before"), samples("after")
    ratios = [median(a)/median(b) for a, b in zip(before, after)]
    rng = Random(58414)
    draws = sorted(median(rng.choices(ratios, k=len(ratios))) for _ in range(5000))
    print(cpu, case, ("16 blocked polls", "full scan")[metric],
          "p50/p99", stats(before), "->", stats(after),
          f"paired {median(ratios):.3f} [{draws[124]:.3f}, {draws[4874]:.3f}]")


if __name__ == "__main__":
    if not __debug__:
        raise SystemExit("enable Python assertions")
    groups = check()
    for cpu in (4, 1):
        report(groups, cpu, "paused", 0)
        report(groups, cpu, "paused", 1)
        report(groups, cpu, "drain", 1)
