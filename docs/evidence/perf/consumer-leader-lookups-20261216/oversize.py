"""Exercise a public offset request larger than RF1's per-request limit."""
import json
import os
from pathlib import Path
import re
import subprocess
import sys
from time import monotonic_ns

sys.path.insert(0, str(Path("docs/evidence/perf/rf1-discovery-20261216").resolve()))
from verify import broker


def run(dest, operator, label, binary):
    root = dest / label
    os.sched_setaffinity(0, {3})
    with broker(root, operator) as addr:
        os.sched_setaffinity(0, {4})
        subprocess.run([binary, addr, "create"], timeout=60, check=True)
        start = monotonic_ns()
        proc = subprocess.run([binary, addr], input="cold 4096\n", text=True,
                              capture_output=True, timeout=45)
        elapsed = monotonic_ns() - start
        assert proc.returncode == 1 and proc.stdout == "ready\n" and proc.stderr == "Error: Timeout\n", proc
    stopped = (root / "broker.log").read_text().splitlines()[-1]
    accepted, joined = re.fullmatch(r"stopped accepted=(\d+) joined=(\d+) worker_failures=0",
                                     stopped).groups()
    assert accepted == joined
    return dict(elapsed_ns=elapsed, result=proc.stderr.strip(), accepted=int(accepted), joined=int(joined))


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("enable assertions")
    operator, before, after = (Path(p).resolve(strict=True) for p in sys.argv[1:4])
    dest = Path(sys.argv[4]).resolve()
    dest.mkdir()
    results = {}
    for label, binary in [("before", before), ("after", after)]:
        results[label] = run(dest, operator, label, binary)
        print(label, results[label], flush=True)
    (dest / "oversize.json").write_text(json.dumps(results, indent=2) + "\n")
    assert results["after"]["accepted"] < results["before"]["accepted"]
