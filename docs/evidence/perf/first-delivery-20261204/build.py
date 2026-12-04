"""Build and identify the same public consumer against two locked crate archives."""
import argparse
import fcntl
import hashlib
import json
import os
from pathlib import Path
import shutil
import subprocess
import tarfile

from instrument import instrument

HERE = Path(__file__).resolve().parent
DRIVER = HERE.parent / "client-fetch-pages-20261203/readback.rs"


def sha(path):
    with path.open("rb") as source:
        return hashlib.file_digest(source, "sha256").hexdigest()


def build(archive, name, args):
    work = args.output / ("source-" + name)
    work.mkdir()
    with tarfile.open(archive) as crate:
        crate.extractall(work, filter="data")
    src, = work.iterdir()
    consumer = src / "src/consumer.rs"
    original = sha(consumer)
    profile = name.startswith("profile-")
    if profile:
        instrument(consumer)
    with (src / "Cargo.toml").open("a") as manifest:
        manifest.write('\n[workspace]\n\n[[example]]\nname = "first_delivery_reader"\npath = "examples/comparison_reader.rs"\n')
    driver = src / "examples/comparison_reader.rs"
    shutil.copyfile(DRIVER, driver)
    # Crate archives normalize mtimes. Require Cargo to rebuild both workspace
    # artifacts even with shared dependencies and an identical package version.
    (src / "src/lib.rs").touch()
    consumer.touch()
    log = args.output / (name + "-cargo.jsonl")
    with log.open("w") as output:
        subprocess.run(["cargo", "build", "--locked", "--release", "--example", "first_delivery_reader",
                        "--manifest-path", str(src / "Cargo.toml"), "--message-format=json-render-diagnostics"],
                       check=True, stdout=output, env=dict(os.environ, CARGO_TARGET_DIR=str(args.target)))
    artifacts = [r for line in log.read_text().splitlines() if (r := json.loads(line))["reason"] == "compiler-artifact"
                 and Path(r["manifest_path"]).resolve() == (src / "Cargo.toml").resolve()]
    lib, = [r for r in artifacts if r["target"]["kind"] == ["lib"]]
    exe, = [r for r in artifacts if r["target"]["name"] == "first_delivery_reader" and r["executable"]]
    if lib["fresh"] or exe["fresh"]:
        raise RuntimeError("Cargo reused a workspace artifact")
    dest = args.output / "bin" / name
    shutil.copy2(exe["executable"], dest)
    if (b"first-drain " in dest.read_bytes()) != profile:
        raise ValueError("executable diagnostics differ from requested build")
    return {"archive_sha256": sha(archive), "consumer_sha256": original, "compiled_consumer_sha256": sha(consumer),
            "driver_sha256": sha(driver), "binary_sha256": sha(dest), "cargo_recompiled_library_and_example": True}


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    for flag in ("before", "candidate", "output", "target"):
        parser.add_argument("--" + flag, type=Path, required=True)
    parser.add_argument("--profiles", action="store_true")
    args = parser.parse_args()
    args.output = args.output.resolve()
    args.target = args.target.resolve()
    (args.output / "bin").mkdir(parents=True, exist_ok=False)
    args.target.mkdir(parents=True, exist_ok=True)
    results = {}
    with (args.target / ".first-delivery-benchmark.lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        for prefix in (("", "profile-") if args.profiles else ("",)):
            for name in ("before", "candidate"):
                results[prefix + name] = build(getattr(args, name), prefix + name, args)
    (args.output / "builds.json").write_text(json.dumps(results, indent=2) + "\n")
