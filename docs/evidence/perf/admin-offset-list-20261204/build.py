"""Build the public Admin readers and the instrumented projection comparison."""

import argparse
import hashlib
import json
import os
from pathlib import Path
import shutil
import subprocess

HERE = Path(__file__).resolve().parent


def sha(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def build_driver(build, name, library, driver_name, source, target):
    project = build / "drivers" / name / driver_name
    (project / "src").mkdir(parents=True)
    # Use the library lockfile as the starting point for the external app.
    shutil.copy2(library / "Cargo.lock", project / "Cargo.lock")
    shutil.copy2(source, project / "src/main.rs")
    features = ["rt", "macros"]
    if driver_name == "partitionline-offset-study":
        features.append("time")
    manifest = f"""[package]
name = "{driver_name}"
version = "0.0.0"
edition = "2024"
publish = false
[workspace]
[dependencies]
partitionline = {{ path = {json.dumps(str(library))} }}
tokio = {{ version = "1", features = {json.dumps(features)} }}
"""
    (project / "Cargo.toml").write_text(manifest)
    # Resolve the new local package before using a locked build.
    for command in (
        ["metadata", "--format-version", "1"],
        ["build", "--locked", "--release"],
    ):
        subprocess.run(
            ["cargo", *command, "--manifest-path", project / "Cargo.toml"],
            env={**os.environ, "CARGO_TARGET_DIR": str(target)},
            stdin=subprocess.DEVNULL,
            stdout=subprocess.DEVNULL,
            check=True,
        )
    return target / "release" / driver_name


def private_projection_source(build, name, library):
    private = build / "instrumented" / name
    private.mkdir(parents=True)
    shutil.copytree(library / "src", private / "src")
    for f in ("Cargo.toml", "Cargo.lock", "clippy.toml"):
        if (library / f).exists():
            shutil.copy2(library / f, private / f)
    for f in (
        "README.md",
        "CHANGELOG.md",
        "LICENSE-APACHE",
        "LICENSE-MIT",
        "docs",
        "examples",
        "tests",
        "partitionline-broker",
        "partitionline-schema",
        "scripts",
    ):
        if (library / f).exists():
            (private / f).symlink_to(library / f)
    with (private / "src/lib.rs").open("a") as output:
        output.write("\n")
        output.write((HERE / "projection_hook.rs").read_text())
    return private


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("before", "candidate", "published", "kafka", "output"):
        parser.add_argument("--" + name, type=Path, required=True)
    parser.add_argument(
        "--projection", type=Path, help="include the projection-only comparison"
    )
    parser.add_argument(
        "--extra-reader",
        nargs=2,
        metavar=("NAME", "SOURCE"),
        help="include another Rust library built with the same public application",
    )
    args = parser.parse_args()
    build = args.output.resolve()
    build.mkdir(parents=True, exist_ok=False)
    for sub in ("bin", "java", "projection"):
        (build / sub).mkdir()
    target = Path(os.environ.get("CARGO_TARGET_DIR", build / "target")).resolve()
    sources = {
        n: getattr(args, n).resolve() for n in ("before", "published", "candidate")
    }
    if args.projection:
        sources["projection"] = args.projection.resolve()
    if args.extra_reader:
        name, location = args.extra_reader
        if name in {*sources, "java", ".", ".."} or not name or Path(name).name != name:
            parser.error("use a distinct binary name for the additional reader")
        sources[name] = Path(location).resolve()
    hashes = {}
    for name, library in sources.items():
        exe = build_driver(
            build,
            name,
            library,
            "partitionline-offset-list",
            HERE / "offset_read.rs",
            target,
        )
        shutil.copy2(exe, build / "bin" / name)
        hashes[f"public_{name}"] = sha(exe)
    for name in ("before", "projection") if args.projection else ():
        private = private_projection_source(build, name, sources[name])
        exe = build_driver(
            build,
            name,
            private,
            "partitionline-offset-study",
            HERE / "projection.rs",
            target,
        )
        shutil.copy2(exe, build / "projection" / name)
        hashes[f"internal_{name}"] = sha(exe)
    subprocess.run(
        [
            "java",
            "-m",
            "jdk.compiler/com.sun.tools.javac.Main",
            "-cp",
            args.kafka.resolve() / "libs/kafka-clients-4.4.0.jar",
            "-d",
            build / "java",
            HERE / "OffsetRead.java",
        ],
        check=True,
    )
    hashes["java_class"] = sha(build / "java/OffsetRead.class")
    (build / "builds.json").write_text(json.dumps(hashes, indent=2) + "\n")


if __name__ == "__main__":
    main()
