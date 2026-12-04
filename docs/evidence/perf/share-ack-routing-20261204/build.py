"""Build independent share consumer applications from extracted Cargo packages and Apache Kafka 4.4.0."""

import argparse
import hashlib
import json
import os
from pathlib import Path
import runpy
import shutil
import subprocess

parser = argparse.ArgumentParser(description=__doc__)
for name in ("kafka", "out"):
    parser.add_argument("--" + name, type=Path, required=True)
parser.add_argument(
    "--library", nargs=2, metavar=("LABEL", "PATH"), action="append", required=True
)
parser.add_argument(
    "--fragment",
    type=Path,
    help="also build the interleaved redelivery diagnostic from this Cargo package",
)
args = parser.parse_args()
here = Path(__file__).resolve().parent
base = Path.cwd() / "docs/evidence/perf/admin-offset-list-20261204/build.py"
build_driver = runpy.run_path(str(base))["build_driver"]
out = args.out.resolve()
(out / "bin").mkdir(parents=True, exist_ok=True)
(out / "java").mkdir(exist_ok=True)
digests = {}
target = Path(os.environ.get("CARGO_TARGET_DIR", out / "target")).resolve()
for label, lib in args.library:
    assert label.isidentifier() and label != "java"
    rust = build_driver(
        out,
        label,
        Path(lib).resolve(),
        "partitionline-share-check",
        here / "share_reader.rs",
        target,
    )
    exe = out / "bin" / label
    shutil.copy2(rust, exe)
    digests[label] = hashlib.sha256(exe.read_bytes()).hexdigest()
if args.fragment:
    rust = build_driver(
        out,
        "fragment",
        args.fragment.resolve(),
        "partitionline-fragment-check",
        here / "fragment.rs",
        target,
    )
    exe = out / "bin/fragment"
    shutil.copy2(rust, exe)
    digests["fragment"] = hashlib.sha256(exe.read_bytes()).hexdigest()
jar = args.kafka / "libs/kafka-clients-4.4.0.jar"
subprocess.run(
    [
        "java",
        "-m",
        "jdk.compiler/com.sun.tools.javac.Main",
        "-cp",
        jar,
        "-d",
        out / "java",
        here / "ShareReader.java",
    ],
    check=True,
)
digests["java_class"] = hashlib.sha256(
    (out / "java/ShareReader.class").read_bytes()
).hexdigest()
digests["java_jar"] = hashlib.sha256(jar.read_bytes()).hexdigest()
(out / "builds.json").write_text(json.dumps(digests, indent=2) + "\n")
