"""Repeat the three slow fixture cases and the 64-record RF1 workload shape.

Use the original summary.py --controls format. The third label is a new
process running the identical candidate. Each CPU sees every order twice.
"""
import csv
import itertools
import random
import subprocess
import sys

before, after, group = sys.argv[1:]
cases = {"committed": [(64, 256, "c"), (64, 8192, "c")],
         "uncommitted": [(1, 8192, "u"), (64, 256, "u")]}[group]
orders = list(itertools.permutations([("before", before), ("after", after), ("repeat", after)]))
rng = random.Random(89442)
out = csv.writer(sys.stdout, lineterminator="\n")
out.writerow(["cpu", "pair", "order", "binary", "scan", "batch", "cap",
              "isolation", "records", "payload", "first_ns", "full_ns"])
for pair in range(24):
    cpu = (0, 4)[pair % 2]
    for batch, cap, isolation in rng.sample(cases, 2):
        for pos, (label, path) in enumerate(orders[(pair // 2) % 6]):
            cmd = ["taskset", "-c", str(cpu), path, str(batch), str(cap), "11", isolation]
            lines = subprocess.check_output(cmd, text=True, timeout=15).splitlines()
            if len(lines) != 11:
                raise ValueError(lines)
            for run, line in enumerate(lines):
                out.writerow([cpu, pair, pos, label, run, *line.split(",")])
        sys.stdout.flush()
