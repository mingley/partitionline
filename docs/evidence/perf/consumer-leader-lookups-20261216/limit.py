"""Run the same 4096-partition query with the operator's larger request budget."""
import json
from pathlib import Path
import shlex
import subprocess
import sys

from offsets import broker, connect


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("enable assertions")
    operator, before, after = (Path(p).resolve(strict=True) for p in sys.argv[1:4])
    dest = Path(sys.argv[4]).resolve()
    dest.mkdir()
    results = {}
    for mode in ("legacy", "kafka"):
        launcher = dest / (mode + ".sh")
        launcher.write_text("#!/bin/sh\nexec " + shlex.quote(str(operator)) +
                            ' "$@" --max-request-partitions 4096 --max-stores 1 ' +
                            "--list-offsets-mode " + mode + "\n")
        launcher.chmod(0o700)
        with broker(dest / mode, launcher) as addr:
            subprocess.run([before, addr, "create"], check=True, timeout=60)
            results[mode] = {}
            for label, binary in (("before", before), ("after", after)):
                with connect(binary, addr) as query:
                    cases = ("cold 4096", "mixed 4096", "warm 4096")
                    results[mode][label] = {case: query(case) for case in cases}
                print(mode, label, "verified", len(cases) * 4096, "offsets")
    (dest / "limit.json").write_text(json.dumps(results, indent=2) + "\n")
