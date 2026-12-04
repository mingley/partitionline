"""Retain raw data, verify stopped Fetch bytes and recompute the comparison."""
import argparse
import gzip
import json
from pathlib import Path
import shutil

from check_disk import check
from report import summarize


def retain(work, out):
    out.mkdir(exist_ok=True, parents=True)
    for source, name in (
        ("tails/tails.jsonl.gz", "tail-scans.jsonl.gz"), ("tails/identity.json", "tail-identity.json"),
        ("matrix/scans.jsonl.gz", "scans.jsonl.gz"), ("matrix/identity.json", "identity.json"),
        ("external/scans.jsonl.gz", "external-scans.jsonl.gz"), ("external/identity.json", "external-identity.json"),
        ("external/api-versions.json", "api-versions.json"), ("short/paired/trials.json", "fresh.json"), ("fresh-triad/fresh-trials.json", "fresh-triad.json"),
        ("fresh-triad/layout.json", "fresh-triad-layout.json"), ("multipart/receipts.json", "multipart-receipts.json"),
    ):
        shutil.copyfile(work / source, out / name)
    for profile in ("short", "multipart"):
        data = json.loads((work / profile / "scans.json").read_text())
        body = "".join(json.dumps(row, separators=(",", ":")) + "\n" for row in data)
        (out / f"{profile}.jsonl.gz").write_bytes(gzip.compress(body.encode(), mtime=0))
    disk = check(work / "short")
    (out / "short-disk-sha256.json").write_text(json.dumps(disk, indent=2) + "\n")
    (out / "summary.json").write_text(json.dumps(summarize(out), indent=2) + "\n")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("work", type=Path)
    parser.add_argument("out", type=Path)
    args = parser.parse_args()
    if not __debug__:
        parser.error("enable the disk and record assertions")
    retain(args.work, args.out)
