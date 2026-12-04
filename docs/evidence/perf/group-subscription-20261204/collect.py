"""Collect fresh encoding trials in the same layout as the published comparison."""

import argparse
import hashlib
import json
from pathlib import Path
import shutil
import tempfile

from report import summarize


def sha(path):
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def collect(work, kafka, output):
    if output.exists():
        raise FileExistsError(output)
    output.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(dir=output.parent) as temp:
        root = Path(temp) / "receipts"
        root.mkdir()
        labels = ("before", "pilot", "final")
        builds = {label: json.loads((work / label / "identity.json").read_text()) for label in labels}
        before_live = work / "before-live" / "identity.json"
        builds["before_live"] = (
            json.loads(before_live.read_text()) if before_live.exists() else builds["before"]
        )
        builds["java"] = {
            "encode": sha(work / "java" / "EncodeSubscription.class"),
            "live": sha(work / "java" / "LiveGroup.class"),
            "client_jar": sha(kafka / "libs" / "kafka-clients-4.4.0.jar"),
        }
        builds["archives"] = {
            label: sha(work / f"pkg-{label}" / "package" / "partitionline-0.2.2.crate") for label in labels
        }
        (root / "builds.json").write_text(json.dumps(builds, indent=2) + "\n")
        shutil.copyfile(work / "fixtures" / "cases.tsv", root / "cases.tsv")
        shutil.copyfile(work / "fixtures" / "receipts.json", root / "fixtures.json")
        for source, dest, count in (("pin", "pin", 2), ("pilot", "paired", 4), ("final", "final", 4)):
            for phase in range(count):
                src = work / f"{source}-{phase}"
                target = root / f"{dest}-{phase}"
                target.mkdir()
                for name in ("identity.json", "trials.jsonl.gz"):
                    shutil.copyfile(src / name, target / name)
        (root / "summary.json").write_text(json.dumps(summarize(root), indent=2) + "\n")
        root.rename(output)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("work", "kafka", "output"):
        parser.add_argument("--" + name, type=Path, required=True)
    args = parser.parse_args()
    collect(args.work.resolve(), args.kafka.resolve(), args.output.resolve())
