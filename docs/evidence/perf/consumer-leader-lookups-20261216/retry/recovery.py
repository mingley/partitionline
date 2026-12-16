"""From repo root: python3 -B recovery.py OPERATOR BEFORE AFTER FRESH_DIR."""
import hashlib
import json
import os
from pathlib import Path
import re
import shlex
import subprocess
import sys
from time import monotonic_ns

# The shared launcher also supports Apache and reads K on import. We only launch RF1.
os.environ.setdefault("K", str(Path.cwd()))
sys.path.insert(0, str(Path("docs/evidence/perf/consumer-leader-lookups-20261216").resolve()))
from offsets import broker


def query(binary, address, case, expect_timeout):
    start = monotonic_ns()
    proc = subprocess.run([binary, address], input=case + "\n", text=True,
                          capture_output=True, timeout=45)
    elapsed = monotonic_ns() - start
    if expect_timeout:
        if (proc.returncode != 1 or proc.stdout != "ready\n"
                or proc.stderr != "Error: Timeout\n" or elapsed < 29_000_000_000):
            raise RuntimeError((case, elapsed, proc))
        return {"outcome": proc.stderr.strip(), "process_ns": elapsed}
    rows = proc.stdout.splitlines()
    if proc.returncode or len(rows) != 2 or rows[0] != "ready":
        raise RuntimeError((case, proc))
    wall, busy, longest, calls = map(int, rows[1].split(","))
    if not elapsed >= wall >= busy >= longest > 0 or calls < 1:
        raise ValueError((case, elapsed, rows))
    return {"outcome": "verified", "process_ns": elapsed, "wall_ns": wall,
            "poll_ns": busy, "longest_ns": longest, "polls": calls}


def run(dest, binaries, label, mode, cap, clients, cases, expect_timeout=False):
    root = dest / label
    launcher = dest / (label + ".sh")
    extra = ["--list-offsets-mode", mode]
    if cap != 1024:
        extra += ["--max-request-partitions", str(cap)]
    launcher.write_text(f'#!/bin/sh\nexec {shlex.quote(str(binaries["operator"]))} "$@" {shlex.join(extra)}\n')
    launcher.chmod(0o700)
    with broker(root, launcher) as addr:
        subprocess.run([binaries["before"], addr, "create"], check=True, timeout=60)
        results = {client: {case: query(binaries[client], addr, case, expect_timeout)
                            for case in cases} for client in clients}
    stopped = (root / "broker.log").read_text().splitlines()[-1]
    match = re.fullmatch(r"stopped accepted=(\d+) joined=(\d+) worker_failures=0", stopped)
    if not match or int(match[1]) == 0 or match[1] != match[2]:
        raise RuntimeError((label, stopped))
    print(label, stopped, results, flush=True)
    return {"mode": mode, "cap": cap, "accepted": int(match[1]), "joined": int(match[2]),
            "worker_failures": 0, "queries": results}


def main(operator, before, after, dest):
    binaries = {k: Path(v).resolve(strict=True) for k, v in
                (("operator", operator), ("before", before), ("after", after))}
    dest = Path(dest).resolve()
    dest.mkdir()
    runs = {}
    for mode in ("legacy", "kafka"):
        for cap in (1024, 4096):
            label = f"{mode}-{cap}"
            cases = [f"{kind} {cap}" for kind in ("cold", "warm", "mixed")]
            runs[label] = run(dest, binaries, label, mode, cap, ("before", "after"), cases)
        # Isolate cold queries so socket counts include identical startup and creation work.
        for group, cases in (("cold", ["cold 4096"]), ("cached", ["warm 2049", "mixed 4096"])):
            label = f"{mode}-recover-{group}"
            runs[label] = run(dest, binaries, label, mode, 1024, ("after",), cases)
    label = "legacy-before-timeout"
    runs[label] = run(dest, binaries, label, "legacy", 1024, ("before",), ["cold 4096"], True)
    hashes = {k: hashlib.sha256(p.read_bytes()).hexdigest() for k, p in binaries.items()}
    (dest / "recovery.json").write_text(json.dumps({"sha256": hashes, "runs": runs}, indent=2) + "\n")


if __name__ == "__main__":
    main(*sys.argv[1:])
