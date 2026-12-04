"""Build an instrumented copy of each exact Cargo source solely for the routing measurement."""

import argparse
import hashlib
import json
import os
from pathlib import Path
import runpy
import shutil

here = Path(__file__).resolve().parent
parser = argparse.ArgumentParser(description=__doc__)
parser.add_argument(
    "--library", nargs=2, metavar=("LABEL", "PACKAGE"), required=True, action="append"
)
parser.add_argument("--out", type=Path, required=True)
args = parser.parse_args()
out = args.out.resolve()
(out / "bin").mkdir(parents=True)
target = Path(os.environ.get("CARGO_TARGET_DIR", out / "target")).resolve()
build_driver = runpy.run_path("docs/evidence/perf/admin-offset-list-20261204/build.py")[
    "build_driver"
]
rows = {}
for name, source in args.library:
    assert name.isidentifier()
    source = Path(source).resolve()
    shadow = out / "instrumented" / name
    shadow.mkdir(parents=True)
    for path in source.iterdir():
        if path.name == "src":
            shutil.copytree(path, shadow / "src")
        else:
            (shadow / path.name).symlink_to(path)
    share = shadow / "src/share.rs"
    original = share.read_bytes()
    hook = (here / "route_hook.rs").read_text()
    await_token = (
        ".await" if b"async fn acquisition_node_for_range(" in original else ""
    )
    with share.open("a") as f:
        f.write("\n" + hook.replace("/*OPTIONAL_AWAIT*/", await_token))
    artifact = build_driver(
        out,
        name,
        shadow,
        "partitionline-share-route-study",
        here / "route_study.rs",
        target,
    )
    exe = out / "bin" / name
    shutil.copy2(artifact, exe)
    rows[name] = {
        "input_share_sha256": hashlib.sha256(original).hexdigest(),
        "executable_sha256": hashlib.sha256(exe.read_bytes()).hexdigest(),
    }
(out / "builds.json").write_text(json.dumps(rows, indent=2) + "\n")
