"""CPU and wall time of each repeat worker, including all three warmup scans."""
import csv
from statistics import median
import sys

if not __debug__:
    raise SystemExit("enable Python assertions")
groups = {}
rows = csv.DictReader(sys.stdin)
for block in range(12):
    for cpu in ((4, 1) if block % 2 else (1, 4)):
        for case in (("paused", "drain") if block % 4 < 2 else ("drain", "paused")):
            reverse = (block + cpu + 1) % 2
            names = ("after", "before") if reverse else ("before", "after")
            for position, name in enumerate(names):
                row = next(rows)
                assert (row["binary"], row["case"]) == (name, case)
                assert [int(row[k]) for k in ("cpu", "block", "position")] == [cpu, block, position]
                wall = int(row["wall_ns"])/1e6
                cost = (int(row["user_us"]) + int(row["system_us"]))/1e3
                assert wall > 0 and cost > 0
                groups.setdefault((cpu, case, name), []).append((wall, cost))
assert next(rows, None) is None
for key, samples in sorted(groups.items()):
    assert len(samples) == 12
    wall, cpu = zip(*samples)
    print(*key, f"per process median wall {median(wall):.3f} ms, CPU {median(cpu):.3f} ms")
