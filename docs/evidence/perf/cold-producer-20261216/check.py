"""Reproduce repeated ListOffsets on fresh, seeded, disposable brokers."""
from pathlib import Path
import subprocess
import sys

from verify import broker

operator, before, after = [Path(arg).resolve() for arg in sys.argv[1:]]
topic = "repeat-bounds"
for label, server in (("apache", None), ("rf1", operator)):
    with broker(label, server) as address:
        print(label, address, flush=True)
        subprocess.run([before, "create", address, topic], check=True, timeout=40)
        subprocess.run([before, "write", address, topic, "3", "2"], check=True, timeout=50)
        for binary in (before, after):
            test = subprocess.run([binary, "offsets", address, topic, "6"], capture_output=True,
                                  text=True, timeout=35)
            print(binary.name, test.returncode, test.stdout.strip() or test.stderr.strip(), flush=True)
            if binary == before and label == "apache":
                if test.returncode != 1 or "code: 42," not in test.stderr:
                    raise RuntimeError("expected Apache to reject the control with INVALID_REQUEST")
            elif test.returncode or test.stdout.strip() != "[0, 6, 0]":
                raise RuntimeError("unexpected ListOffsets result")
