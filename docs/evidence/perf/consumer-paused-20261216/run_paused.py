"""Paired serial loopback controls on two CPU placements."""
import csv
import subprocess
import sys
from resource import RUSAGE_CHILDREN, getrusage
from time import monotonic_ns

before, after = sys.argv[1:3]
repeat = sys.argv[3:] == ["--repeat"]
resources = csv.writer(sys.stderr, lineterminator="\n")
if repeat:
    resources.writerow("cpu,block,case,position,binary,wall_ns,user_us,system_us".split(","))
writer = csv.writer(sys.stdout, lineterminator="\n")
writer.writerow("cpu,block,case,position,binary,scan,stalled_ns,total_ns".split(","))
for block in range(12):
    for cpu in ((4, 1) if block % 2 else (1, 4)):
        for case in (("paused", "drain") if block % 4 < 2 else ("drain", "paused")):
            order = [("before", before), ("after", after)]
            if (block + cpu + int(repeat)) % 2:
                order.reverse()
            for position, (name, binary) in enumerate(order):
                if repeat:
                    start_usage = getrusage(RUSAGE_CHILDREN)
                    start = monotonic_ns()
                lines = subprocess.check_output(["taskset", "-c", str(cpu), binary, case],
                                                text=True, timeout=25).splitlines()
                if repeat:
                    elapsed = monotonic_ns() - start
                    usage = getrusage(RUSAGE_CHILDREN)
                    resources.writerow([cpu, block, case, position, name, elapsed,
                                        round((usage.ru_utime - start_usage.ru_utime)*1e6),
                                        round((usage.ru_stime - start_usage.ru_stime)*1e6)])
                if len(lines) != 9:
                    raise ValueError(lines)
                for scan, row in enumerate(lines):
                    writer.writerow([cpu, block, case, position, name, scan, *row.split(",")])
                sys.stdout.flush()
