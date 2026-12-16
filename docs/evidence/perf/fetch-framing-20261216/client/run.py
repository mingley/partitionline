"""Alternate paired Linux loopback scans on two CPU placements, one core per run."""
import csv
import itertools
import random
import subprocess
import sys

before, after, cpu_a, cpu_b = sys.argv[1:]
cells = list(itertools.product([1, 64], [256, 8192], ["c", "u"]))
rng = random.Random(842)
out = csv.writer(sys.stdout, lineterminator="\n")
out.writerow(["cpu", "pair", "order", "binary", "scan", "batch", "cap",
              "isolation", "records", "payload", "first_ns", "full_ns"])
for pair in range(20):
    cpu = [cpu_a, cpu_b][pair % 2]
    rng.shuffle(cells)
    for batch, cap, level in cells:
        builds = [("before", before), ("after", after)]
        if pair % 4 >= 2:
            builds.reverse()
        for order, (binary, path) in enumerate(builds):
            cmd = ["taskset", "-c", cpu, path, str(batch), str(cap), "11", level]
            lines = subprocess.check_output(cmd, text=True, timeout=15).splitlines()
            assert len(lines) == 11
            for scan, line in enumerate(lines):
                out.writerow([cpu, pair, order, binary, scan, *line.split(",")])
        sys.stdout.flush()
