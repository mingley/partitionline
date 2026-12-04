"""Compile standalone future-poll probes using exactly the libraries emitted by Cargo."""

import argparse
import json
from pathlib import Path
import subprocess

HERE = Path(__file__).resolve().parent


def build(artifacts, output, optimize):
    events = [json.loads(line) for line in artifacts.read_text().splitlines()]
    libs = {}
    search = set()
    native = set()
    for event in events:
        if event["reason"] == "build-script-executed":
            native.update(event["linked_paths"])
        if event["reason"] == "compiler-artifact":
            for name in event["filenames"]:
                path = Path(name)
                if path.suffix in (".rlib", ".so"):
                    search.add("dependency=" + str(path.parent))
                    if path.suffix == ".rlib":
                        libs[event["target"]["name"]] = path
    output.mkdir(parents=True, exist_ok=False)
    for probe in ("first_poll", "group_timer"):
        args = [
            "rustc",
            "--edition=2021",
            str(HERE / (probe + ".rs")),
            "-o",
            str(output / probe),
            "-C",
            f"opt-level={3 if optimize else 0}",
        ]
        for dep in ("partitionline", "tokio"):
            args += ["--extern", f"{dep}={libs[dep]}"]
        for directory in sorted(search | native):
            args += ["-L", directory]
        subprocess.run(args, check=True)


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("artifacts", type=Path)
    p.add_argument("output", type=Path)
    p.add_argument("--release", action="store_true")
    a = p.parse_args()
    build(a.artifacts, a.output, a.release)
