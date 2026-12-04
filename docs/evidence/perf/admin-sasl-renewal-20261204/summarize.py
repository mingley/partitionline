"""Compare complete group-offset listings collected after the scheduled idle period."""
import argparse
import gzip
import json
from pathlib import Path
import subprocess
import sys
import tempfile

parser = argparse.ArgumentParser(description=__doc__)
parser.add_argument("inputs", nargs="+", type=Path)
args = parser.parse_args()
with tempfile.TemporaryDirectory() as private:
    selected = []
    for index, source in enumerate(args.inputs):
        target = Path(private) / f"phase-{index}.jsonl.gz"
        with gzip.open(source, "rt") as src, gzip.open(target, "wt") as out:
            for line in src:
                row = json.loads(line)
                if row["round"] >= 1:
                    out.write(line)
        selected.append(str(target))
    analyze = Path.cwd() / "docs/evidence/perf/admin-offset-list-20261204/summarize.py"
    subprocess.run([sys.executable, str(analyze), "live", *selected], check=True)
