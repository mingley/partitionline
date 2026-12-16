"""Time local clients with all three brokers on the same two CPUs."""
from contextlib import ExitStack
from pathlib import Path
import subprocess
import sys

import verify

if sys.argv[3:] not in ([], ["grid"], ["descending"]):
    raise ValueError("usage: timing.py BEFORE AFTER [grid|descending]")
client_cpu = "4" if sys.argv[3:] == ["descending"] else "0"
verify.compile_peers()
subprocess.run(["java", "com.sun.tools.javac.Main", "-Xlint:all", "-Werror",
                "-cp", f".:{verify.CLIENTS}", "-d", ".", verify.HERE / "TimedDiscovery.java"],
               check=True)
with ExitStack() as stack:
    before = stack.enter_context(verify.broker("before", Path(sys.argv[1]).resolve()))
    after = stack.enter_context(verify.broker("after", Path(sys.argv[2]).resolve()))
    apache = stack.enter_context(verify.broker("apache"))
    with open("timings.csv", "w") as log:
        subprocess.run(["taskset", "-c", client_cpu, "java", "-Xmx128m", "-XX:ActiveProcessorCount=1",
                        "-cp", f".:{verify.K}/libs/*", "TimedDiscovery",
                        before, after, apache, verify.CLUSTER, verify.NODE, *sys.argv[3:]],
                       stdout=log, timeout=150, check=True)
