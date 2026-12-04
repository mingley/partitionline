"""Exercise pause, seek, replay and pending bytes using a downstream consumer of the actual crate."""

import argparse
import json
from pathlib import Path
import runpy
import subprocess

HERE = Path(__file__).resolve().parent
bench = runpy.run_path(str(HERE.parent / "consumer-drain-20261204/measure.py"))


def run(args):
    measured = bench["single"]["verify_stopped"](args.results)
    if json.loads(json.dumps(measured)) != json.loads((args.results / "layout.json").read_text()):
        raise ValueError("stopped server inputs differ")
    servers = {}
    with bench["serve_copies"](args) as (addresses, _):
        for peer, address in addresses.items():
            servers[peer] = {}
            for level in ("read_uncommitted", "read_committed"):
                proc = subprocess.run(
                    ["taskset", "-c", str(args.client_cpu), str(args.reader.resolve()), address, level],
                    check=True,
                    capture_output=True,
                    text=True,
                    timeout=45,
                )
                row = json.loads(proc.stdout)
                if (
                    row["verified"] != 262144
                    or row["first_fetch_cursor"] != 16384
                    or not row["paused_buffer"]
                ):
                    raise ValueError(f"incomplete public consumer check on {peer}/{level}")
                servers[peer][level] = row
    return {"executable_sha256": bench["sha"](args.reader), "servers": servers}


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    for n in ("output", "results", "kafka", "operator", "reader"):
        p.add_argument("--" + n, type=Path, required=True)
    for n in ("client-cpu", "broker-cpu"):
        p.add_argument("--" + n, type=int, required=True)
    print(json.dumps(run(p.parse_args()), indent=2))
