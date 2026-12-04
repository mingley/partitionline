"""Build the same SASL_SSL offset monitor against three extracted Partitionline crates."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import runpy
import shutil
import subprocess

parser = argparse.ArgumentParser(description=__doc__)
for name in ("before", "candidate", "published", "kafka", "drivers", "output"):
    parser.add_argument("--" + name, type=Path, required=True)
args = parser.parse_args()
repo = Path.cwd()
shared = repo / "docs/evidence/perf/admin-offset-list-20261204"
build_driver = runpy.run_path(str(shared / "build.py"))["build_driver"]
out = args.output.resolve()
out.mkdir(parents=True, exist_ok=False)
(out / "bin").mkdir()
(out / "java").mkdir()
target = Path(os.environ.get("CARGO_TARGET_DIR", out / "target")).resolve()
hashes = {}
for name in ("before", "candidate", "published"):
    executable = build_driver(
        out, name, getattr(args, name).resolve(), "partitionline-secure-offset-check",
        args.drivers / "offset_read.rs", target,
    )
    shutil.copy2(executable, out / "bin" / name)
    hashes[name] = hashlib.sha256(executable.read_bytes()).hexdigest()
subprocess.run([
    "java", "-m", "jdk.compiler/com.sun.tools.javac.Main",
    "-cp", args.kafka / "libs/kafka-clients-4.4.0.jar", "-d", out / "java",
    args.drivers / "OffsetRead.java",
], check=True)
hashes["java_class"] = hashlib.sha256((out / "java/OffsetRead.class").read_bytes()).hexdigest()
(out / "builds.json").write_text(json.dumps(hashes, indent=2) + "\n")
