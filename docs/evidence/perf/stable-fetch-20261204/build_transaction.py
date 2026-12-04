"""Build the public-API transaction reader against an extracted candidate crate."""

import argparse
import json
import os
from pathlib import Path
import shutil
import subprocess
import tarfile

HERE = Path(__file__).resolve().parent


def build(archive, kafka, output, target):
    output.mkdir(parents=True)
    source = output / "crate"
    with tarfile.open(archive) as crate:
        crate.extractall(source, filter="data")
    (package,) = source.iterdir()
    for name in ("src/lib.rs", "src/consumer.rs"):
        (package / name).touch()
    (output / "src").mkdir()
    shutil.copyfile(HERE / "transaction_reader.rs", output / "src/main.rs")
    shutil.copyfile(HERE / "transaction-reader.lock", output / "Cargo.lock")
    (output / "Cargo.toml").write_text(
        f"""[package]
name = "partitionline-committed-window"
version = "0.0.0"
edition = "2021"
publish = false

[dependencies]
partitionline = {{ path = {json.dumps(str(package.resolve()))} }}
tokio = {{ version = "=1.53.3", features = ["rt", "macros"] }}

[profile.release]
lto = "thin"
codegen-units = 1

[workspace]
"""
    )
    with (output / "cargo.jsonl").open("w") as log:
        subprocess.run(
            [
                "cargo",
                "build",
                "--release",
                "--locked",
                "--manifest-path",
                output / "Cargo.toml",
                "--message-format=json-render-diagnostics",
            ],
            env=dict(os.environ, CARGO_TARGET_DIR=str(target.resolve())),
            stdout=log,
            check=True,
        )
    compiled = [
        row
        for line in (output / "cargo.jsonl").read_text().splitlines()
        if (row := json.loads(line))["reason"] == "compiler-artifact"
    ]
    (library,) = [
        row
        for row in compiled
        if Path(row["manifest_path"]).resolve() == package / "Cargo.toml"
        and row["target"]["kind"] == ["lib"]
    ]
    (binary,) = [
        row
        for row in compiled
        if row["executable"] and row["target"]["name"] == "partitionline-committed-window"
    ]
    if library["fresh"] or binary["fresh"]:
        raise ValueError("use a new build directory to verify the extracted library and driver")
    shutil.copy2(binary["executable"], output / "transaction-reader")
    java = output / "java"
    java.mkdir()
    subprocess.run(
        [
            "java",
            "-m",
            "jdk.compiler/com.sun.tools.javac.Main",
            "-cp",
            kafka / "libs/kafka-clients-4.4.0.jar",
            "-d",
            java,
            HERE / "TransactionWindow.java",
        ],
        check=True,
    )


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("archive", "kafka", "output", "target"):
        parser.add_argument("--" + name, type=lambda value: Path(value).resolve(), required=True)
    args = parser.parse_args()
    build(args.archive, args.kafka, args.output, args.target)
