"""Run the public Rust producer and consumer against private, fresh RF1 listeners."""
from pathlib import Path
import hashlib
import json
import re
import shlex
import subprocess
import sys

from recovery import broker

EXPECTED = "ok partitions=2049 records=15 beginning=2049 end=2049 timestamps=8196 hits=10 misses=8186"
MODES = ("legacy", "kafka")


def verify(results):
    assert set(results) == {"operator", "sparse", *MODES}
    for name in ("operator", "sparse"):
        assert re.fullmatch("[0-9a-f]{64}", results[name])
    for mode in MODES:
        row = results[mode]
        assert row["result"] == EXPECTED
        stopped = re.fullmatch(r"stopped accepted=(\d+) joined=(\d+) worker_failures=0", row["stopped"])
        assert stopped and int(stopped[1]) > 0 and stopped[1] == stopped[2]
        print(mode, row["result"], row["stopped"])


def run(operator, sparse, dest):
    dest.mkdir()
    results = {"operator": hashlib.sha256(operator.read_bytes()).hexdigest(),
               "sparse": hashlib.sha256(sparse.read_bytes()).hexdigest()}
    for mode in MODES:
        wrapper = dest / (mode + ".sh")
        wrapper.write_text(f'#!/bin/sh\nexec {shlex.quote(str(operator))} "$@" --list-offsets-mode {mode}\n')
        wrapper.chmod(0o700)
        with broker(dest / mode, wrapper) as addr:
            output = subprocess.check_output([sparse, addr], timeout=60, text=True)
        last = (dest / mode / "broker.log").read_text().splitlines()[-1]
        results[mode] = dict(result=output.strip(), stopped=last)
    verify(results)
    (dest / "sparse.json").write_text(json.dumps(results, indent=2) + "\n")


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("enable assertions")
    run(*(Path(arg).resolve() for arg in sys.argv[1:]))
