"""Retain all old and new client outcomes against fresh Kafka coordinators."""
from pathlib import Path
import subprocess
import sys

import verify

verify.compile_peers()
for trial, label in enumerate(("after", "before", "before", "after"), start=1):
    client = Path(sys.argv[1 if label == "before" else 2]).resolve()
    with verify.broker(f"{label}-{trial}") as addr:
        print(trial, label, addr, flush=True)
        subprocess.run(verify.JAVA + ["Discovery", addr, verify.CLUSTER, verify.NODE],
                       check=True, timeout=35)
        result = subprocess.run([client, addr], capture_output=True, text=True, timeout=60)
        print("exit", result.returncode, result.stdout.strip() or result.stderr.strip(), flush=True)
        if result.returncode and (label == "after" or
                                  'Broker { code: 16, message: "JoinGroup" }' not in result.stderr):
            raise RuntimeError("unexpected client failure")
