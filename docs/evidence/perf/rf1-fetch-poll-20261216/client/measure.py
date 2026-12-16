"""Run both client builds and a second invocation of the same candidate."""
import csv
from itertools import permutations, product
import random
import subprocess
import sys

before, after, cpu_a, cpu_b = sys.argv[1:]
orders = list(permutations([("before", before), ("after", after), ("repeat", after)]))
cells = list(product([1, 64], [1, 256]))
rng = random.Random(872)
out = csv.writer(sys.stdout, lineterminator="\n")
out.writerow(["cpu", "pair", "order", "binary", "scan", "batch", "cap",
              "isolation", "records", "payload", "first_ns", "full_ns"])
for pair in range(24):
    cpu = [cpu_a, cpu_b][pair % 2]
    for batch, cap in rng.sample(cells, len(cells)):
        for order, (binary, path) in enumerate(orders[(pair // 2) % len(orders)]):
            cmd = ["taskset", "-c", cpu, path, str(batch), str(cap), "11", "u"]
            lines = subprocess.check_output(cmd, text=True, timeout=20).splitlines()
            assert len(lines) == 11
            for scan, line in enumerate(lines):
                out.writerow([cpu, pair, order, binary, scan, *line.split(",")])
        sys.stdout.flush()
