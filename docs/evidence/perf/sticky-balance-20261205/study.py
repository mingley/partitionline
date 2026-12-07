"""Run eight fresh coordinators with balanced member entry orders and archived Rust clients."""

import argparse
import hashlib
import json
import subprocess
import sys
from pathlib import Path

p = argparse.ArgumentParser(description=__doc__)
for n in ("repo", "kafka", "output", "driver", "before", "after"):
    p.add_argument("--" + n, required=True, type=lambda s: Path(s).resolve())
p.add_argument("--start", type=int, default=0)
p.add_argument("--limit", type=int, default=8)
a = p.parse_args()
cells = [
    ("after", "java-first"),
    ("before", "java-first"),
    ("before", "rust-first"),
    ("after", "rust-first"),
    ("after", "rust-first"),
    ("before", "rust-first"),
    ("before", "java-first"),
    ("after", "java-first"),
]
a.output.mkdir(exist_ok=True, parents=True)


def save():
    runs = []
    for ix, (peer, first) in enumerate(cells):
        path = a.output / f"study-{ix}" / "observations.json"
        if path.exists():
            obs = json.loads(path.read_text())
            runs.append(
                dict(
                    index=ix,
                    peer=peer,
                    first=first,
                    status=obs["status"],
                    stage=obs["phase"],
                    error=obs.get("error"),
                    moved=obs.get("moved_partitions"),
                    records=obs.get("verified_records"),
                    commits=obs.get("final_commits"),
                    receipt_sha256=hashlib.sha256(path.read_bytes()).hexdigest(),
                )
            )
    (a.output / "summary.json").write_text(
        json.dumps({"cells": cells, "runs": runs}, indent=2) + "\n"
    )


for ix in range(a.start, min(a.start + a.limit, len(cells))):
    peer, first = cells[ix]
    work = a.output / f"study-{ix}"
    if work.exists():
        raise ValueError(
            f"{work} exists; choose a fresh root or --start for the next cell"
        )
    cmd = [
        sys.executable,
        "-B",
        Path(__file__).with_name("mixed.py"),
        "--repo",
        a.repo,
        "--kafka",
        a.kafka,
        "--driver",
        a.driver,
        "--rust",
        getattr(a, peer),
        "--output",
        work,
        "--group",
        f"pl-return-{ix}-{peer}",
        "--first",
        first,
    ]
    with (a.output / f"study-{ix}.log").open("w") as log:
        run = subprocess.run(cmd, stdout=log, stderr=subprocess.STDOUT, timeout=145)
    save()
    print(ix, peer, first, run.returncode, flush=True)
    if run.returncode:
        sys.exit(run.returncode)
