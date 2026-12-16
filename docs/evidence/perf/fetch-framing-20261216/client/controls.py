"""Repeat the two uncommitted, 256-cap cells with a second identical candidate."""
import csv
import itertools
import random
import subprocess
import sys

before, after, cpu_a, cpu_b = sys.argv[1:]
builds = [("before", before), ("after", after), ("repeat", after)]
permutations = list(itertools.permutations(builds))
rng = random.Random(872)
out = csv.writer(sys.stdout, lineterminator="\n")
out.writerow(["cpu", "pair", "order", "binary", "scan", "batch", "cap",
              "isolation", "records", "payload", "first_ns", "full_ns"])
for pair in range(24):
    cpu = [cpu_a, cpu_b][pair % 2]
    for batch in rng.sample([1, 64], 2):
        for order, (binary, path) in enumerate(permutations[(pair // 2) % 6]):
            cmd = ["taskset", "-c", cpu, path, str(batch), "256", "11", "u"]
            lines = subprocess.check_output(cmd, text=True, timeout=15).splitlines()
            assert len(lines) == 11
            for scan, line in enumerate(lines):
                out.writerow([cpu, pair, order, binary, scan, *line.split(",")])
        sys.stdout.flush()
