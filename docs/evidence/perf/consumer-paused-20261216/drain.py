"""Balance all execution orders of two builds and identical process controls, drain only."""
import csv
import itertools
import random
from resource import RUSAGE_CHILDREN, getrusage
import subprocess
import sys
from time import monotonic_ns

LABELS = ("before", "after", "before-copy", "after-copy")


def plan():
    orders = list(itertools.permutations(LABELS))
    random.Random(831016).shuffle(orders)
    for block, order in enumerate(orders):
        for cpu in ((4, 1) if block % 2 else (1, 4)):
            for position, label in enumerate(order):
                yield block, cpu, position, label


if __name__ == "__main__":
    before, after = sys.argv[1:]
    writer = csv.writer(sys.stdout, lineterminator="\n")
    writer.writerow(["block", "cpu", "position", "label", "wall_ns", "cpu_us"] +
                    [f"scan{i}_ns" for i in range(9)])
    for block, cpu, position, label in plan():
        path = before if label.startswith("before") else after
        usage = getrusage(RUSAGE_CHILDREN)
        start = monotonic_ns()
        lines = subprocess.check_output(["taskset", "-c", str(cpu), path, "drain"],
                                        text=True, timeout=25).splitlines()
        elapsed = monotonic_ns() - start
        done = getrusage(RUSAGE_CHILDREN)
        if len(lines) != 9 or not all(line.startswith("0,") for line in lines):
            raise ValueError(lines)
        cost = done.ru_utime + done.ru_stime - usage.ru_utime - usage.ru_stime
        writer.writerow([block, cpu, position, label, elapsed, round(cost*1e6)] +
                        [line.split(",")[1] for line in lines])
        sys.stdout.flush()
