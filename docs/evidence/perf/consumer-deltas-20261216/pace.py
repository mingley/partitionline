"""Apply the drain benchmark's balanced process order to scheduled scans."""
import csv
import runpy
import subprocess
import sys
from pathlib import Path

if __name__ == "__main__":
    drain, before, after = sys.argv[1:]
    plan = runpy.run_path(str(Path(drain) / "drain.py"))["plan"]
    writer = csv.writer(sys.stdout, lineterminator="\n")
    writer.writerow("block,cpu,position,label,round,warmup,due_ns,start_ns,first_ns,scan_ns,cpu_ns,wait_ns".split(","))
    for block, cpu, position, label in plan():
        path = before if label.startswith("before") else after
        lines = subprocess.check_output(["taskset", "-c", str(cpu), path],
                                        text=True, timeout=25).splitlines()
        if len(lines) != 12:
            raise ValueError(lines)
        for line in lines:
            writer.writerow([block, cpu, position, label, *line.split(",")])
        sys.stdout.flush()
