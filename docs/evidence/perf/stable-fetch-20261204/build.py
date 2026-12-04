"""Build fixed public Kafka readers with the requested isolation level."""

import argparse
import fcntl
import hashlib
import json
import os
from pathlib import Path
import shutil
import subprocess
import tarfile


def sha(path):
    with Path(path).open("rb") as source:
        return hashlib.file_digest(source, "sha256").hexdigest()


def substitute(src, old, new):
    text = src.read_text()
    if text.count(old) != 1:
        raise ValueError(f"driver changed: {src}")
    return text.replace(old, new)


def rust(args):
    srcdir = args.output / ("source-" + args.name)
    srcdir.mkdir()
    with tarfile.open(args.archive) as crate:
        crate.extractall(srcdir, filter="data")
    (src,) = srcdir.iterdir()
    original = args.drivers / "readback.rs"
    driver = src / "examples/comparison_reader.rs"
    driver.write_text(
        substitute(
            original,
            "IsolationLevel::ReadUncommitted",
            'match std::env::var("PL_READER_ISOLATION")?.as_str() { "read_committed" => IsolationLevel::ReadCommitted, "read_uncommitted" => IsolationLevel::ReadUncommitted, value => return Err(format!("unknown isolation level {value}").into()) }',
        )
    )
    with (src / "Cargo.toml").open("a") as manifest:
        manifest.write(
            '\n[workspace]\n\n[[example]]\nname = "committed_fetch_reader"\npath = "examples/comparison_reader.rs"\n'
        )
    for path in [src / "src/lib.rs", src / "src/consumer.rs", driver]:
        path.touch()
    with (args.output / (args.name + "-cargo.jsonl")).open("w") as log:
        subprocess.run(
            [
                "cargo",
                "build",
                "--locked",
                "--release",
                "--manifest-path",
                src / "Cargo.toml",
                "--example",
                "committed_fetch_reader",
                "--message-format=json-render-diagnostics",
            ],
            check=True,
            stdout=log,
            env=dict(os.environ, CARGO_TARGET_DIR=str(args.target)),
        )
    items = [
        r
        for line in (args.output / (args.name + "-cargo.jsonl")).read_text().splitlines()
        if (r := json.loads(line))["reason"] == "compiler-artifact"
        and Path(r["manifest_path"]).resolve() == (src / "Cargo.toml").resolve()
    ]
    (library,) = [r for r in items if r["target"]["kind"] == ["lib"]]
    (example,) = [
        r for r in items if r["target"]["name"] == "committed_fetch_reader" and r["executable"]
    ]
    if library["fresh"] or example["fresh"]:
        raise ValueError("Cargo reused a workspace artifact")
    dest = args.output / "bin" / args.name
    shutil.copy2(example["executable"], dest)
    return {
        "archive_sha256": sha(args.archive),
        "driver_sha256": sha(driver),
        "consumer_sha256": sha(src / "src/consumer.rs"),
        "records_sha256": sha(src / "src/protocol/records.rs"),
        "executable_sha256": sha(dest),
        "recompiled": True,
    }


def peers(args):
    java = args.output / "java"
    java.mkdir(exist_ok=True)
    source = java / "Readback.java"
    source.write_text(
        substitute(
            args.drivers / "Readback.java", '"read_uncommitted"', 'System.getenv("PL_READER_ISOLATION")'
        )
    )
    jar = args.kafka / "libs/kafka-clients-4.4.0.jar"
    subprocess.run(
        ["java", "-m", "jdk.compiler/com.sun.tools.javac.Main", "-cp", jar, "-d", java, source],
        check=True,
    )
    c = args.output / "readback.c"
    c.write_text(
        substitute(args.drivers / "readback.c", '"read_uncommitted"', 'getenv("PL_READER_ISOLATION")')
    )
    binary = args.output / "bin/librdkafka"
    subprocess.run(
        [
            "cc",
            "-std=c11",
            "-O3",
            "-Wall",
            "-Wextra",
            "-Werror",
            "-isystem",
            args.include,
            c,
            args.librdkafka,
            "-Wl,-rpath," + str(args.librdkafka.parent),
            "-o",
            binary,
        ],
        check=True,
    )
    return {
        str(k): sha(v)
        for k, v in {
            "java_source": source,
            "class": java / "Readback.class",
            "kafka_client": jar,
            "c_source": c,
            "executable": binary,
            "header": args.include / "rdkafka.h",
            "library": args.librdkafka,
        }.items()
    }


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    for name in ("drivers", "output", "target"):
        p.add_argument("--" + name, required=True, type=lambda arg: Path(arg).resolve())
    sub = p.add_subparsers(dest="mode", required=True)
    rs = sub.add_parser("rust")
    rs.add_argument("--name", required=True, choices=("published", "before", "candidate"))
    rs.add_argument("--archive", type=Path, required=True)
    cs = sub.add_parser("peers")
    for name in ("kafka", "include", "librdkafka"):
        cs.add_argument("--" + name, required=True, type=lambda arg: Path(arg).resolve())
    args = p.parse_args()
    (args.output / "bin").mkdir(parents=True, exist_ok=True)
    args.target.mkdir(parents=True, exist_ok=True)
    if args.mode == "rust":
        with (args.target / ".first-delivery-benchmark.lock").open("a") as lock:
            fcntl.flock(lock, fcntl.LOCK_EX)
            data = rust(args)
    else:
        data = peers(args)
    name = args.name if args.mode == "rust" else "peers"
    (args.output / (name + ".json")).write_text(json.dumps(data, indent=2) + "\n")
