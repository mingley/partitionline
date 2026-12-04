"""Build the same downstream programs against an extracted client crate."""

import argparse
import hashlib
import json
from pathlib import Path
import shutil
import subprocess
import tomllib

HERE = Path(__file__).resolve().parent


def build(args):
    package, out = args.package.resolve(), args.output.resolve()
    out.mkdir(parents=True, exist_ok=False)
    work = out / "consumer"
    work.mkdir()
    source_lock = tomllib.loads((package / "Cargo.lock").read_text())
    tokio = next(v["version"] for v in source_lock["package"] if v["name"] == "tokio")
    names = list(args.driver)
    manifest = [
        "[package]",
        'name = "partitionline-group-measurement"',
        'version = "0.0.0"',
        'edition = "2021"',
        "publish = false",
        "",
        "[dependencies]",
        "partitionline = {path = " + json.dumps(str(package)) + "}",
        'tokio = {version = "=' + tokio + '", features = ["rt", "macros", "time"]}',
        "",
        "[profile.release]",
        'lto = "thin"',
        "codegen-units = 1",
        "",
        "[workspace]",
    ]
    for name in names:
        manifest += [
            "",
            "[[bin]]",
            "name = " + json.dumps(name),
            "path = " + json.dumps(str(HERE / (name + ".rs"))),
        ]
    (work / "Cargo.toml").write_text("\n".join(manifest) + "\n")
    shutil.copyfile(package / "Cargo.lock", work / "Cargo.lock")
    common = ["--manifest-path", str(work / "Cargo.toml")]
    with (out / "metadata.json").open("w") as f:
        subprocess.run(
            ["cargo", "metadata", "--offline", "--format-version", "1", *common], check=True, stdout=f
        )
    sources = {(v["name"], v["version"], v["checksum"]) for v in source_lock["package"] if "checksum" in v}
    used = tomllib.loads((work / "Cargo.lock").read_text())["package"]
    if any((v["name"], v["version"], v["checksum"]) not in sources for v in used if "checksum" in v):
        raise ValueError("downstream lock selected dependencies outside the source crate lock")
    with (out / "build.jsonl").open("w") as f:
        subprocess.run(
            [
                "cargo",
                "build",
                "--locked",
                "--offline",
                "--release",
                "--bins",
                "--message-format=json-render-diagnostics",
                *common,
                "--target-dir",
                str(args.target.resolve()),
            ],
            check=True,
            stdout=f,
        )
    identities = {}
    for line in (out / "build.jsonl").read_text().splitlines():
        event = json.loads(line)
        if event.get("executable") and event["target"]["name"] in names:
            name = event["target"]["name"]
            dest = shutil.copy2(event["executable"], out / name)
            identities[name] = hashlib.sha256(Path(dest).read_bytes()).hexdigest()
    if set(identities) != set(names):
        raise ValueError("missing consumer")
    (out / "identity.json").write_text(
        json.dumps(
            {
                "executables": identities,
                "source": json.loads((package / ".cargo_vcs_info.json").read_text()),
                "rustc": subprocess.check_output(["rustc", "-Vv"], text=True),
                "lock": hashlib.sha256((work / "Cargo.lock").read_bytes()).hexdigest(),
            },
            indent=2,
        )
        + "\n"
    )


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    for k in ("package", "target", "output"):
        p.add_argument("--" + k, type=Path, required=True)
    p.add_argument("--driver", action="append", choices=("encode", "live"), required=True)
    build(p.parse_args())
