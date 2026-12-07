"""Build the public test app using only the libraries Cargo emitted for an unpacked crate."""

import json
import subprocess
import sys
from pathlib import Path

events, app, output = map(Path, sys.argv[1:])
libs = {}
paths = set()
for line in events.read_text().splitlines():
    row = json.loads(line)
    if row["reason"] == "build-script-executed":
        paths.update(row["linked_paths"])
    if row["reason"] == "compiler-artifact":
        for f in map(Path, row["filenames"]):
            if f.suffix in (".rlib", ".so"):
                paths.add("dependency=" + str(f.parent))
            if f.suffix == ".rlib":
                libs[row["target"]["name"]] = f
cmd = ["rustc", "--edition=2021", "-C", "opt-level=3", str(app), "-o", str(output)]
for dep in ("partitionline", "tokio"):
    cmd.extend(["--extern", f"{dep}={libs[dep]}"])
for p in sorted(paths):
    cmd.extend(["-L", p])
subprocess.run(cmd, check=True)
