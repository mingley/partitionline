"""Build an untimed diagnostic reader or count its actual buffered partition-run visits."""
import argparse
import collections
import json
from pathlib import Path
import re
import runpy
import shutil
import subprocess
import tarfile

HERE = Path(__file__).resolve().parent
multi = runpy.run_path(str(HERE / "prepare_multipart.py"))
probe = """
        struct Visits { available: usize, examined: usize }
        impl Drop for Visits {
            fn drop(&mut self) {
                eprintln!("DRAIN_VISITS {} {}", self.available, self.examined);
            }
        }
        let mut visits = Visits { available: self.order.len(), examined: 0 };
"""


def build(args):
    out = args.output.resolve()
    out.mkdir(parents=True, exist_ok=False)
    with tarfile.open(args.archive) as archive:
        archive.extractall(out, filter="data")
    src, = out.glob("partitionline-*")
    code = src / "src/consumer.rs"
    text = code.read_text()
    start = text.index("    async fn count_runnable(")
    end = text.index("\n    }", start)
    body = text[start:end]
    anchor = "let mut sum = 0usize;"
    loop = "for run in &self.order {"
    if body.count(anchor) != 1 or body.count(loop) != 1:
        raise ValueError("source no longer contains the profiled scan")
    body = body.replace(anchor, probe + "        " + anchor).replace(loop, loop + "\n            visits.examined += 1;")
    code.write_text(text[:start] + body + text[end:])
    shutil.copyfile(HERE / "multipart.rs", src / "examples/drain_multipart.rs")
    with (src / "Cargo.toml").open("a") as manifest:
        manifest.write('\n[workspace]\n\n[[example]]\nname = "drain_multipart"\npath = "examples/drain_multipart.rs"\n')
    target = args.target.resolve()
    subprocess.run(["cargo", "build", "--release", "--locked", "--example", "drain_multipart",
                    "--manifest-path", str(src / "Cargo.toml"), "--target-dir", str(target)], check=True)
    shutil.copy2(target / "release/examples/drain_multipart", out / "reader")


def check(args):
    canonical = json.loads((args.results / "layout.json").read_text())
    if multi["verify"](args.results) != canonical:
        raise ValueError("multipart history changed")
    results = []
    with multi["serve_copies"](args) as (addresses, _):
        for peer, address in addresses.items():
            for name in ("before", "candidate"):
                for cap in (8, 256):
                    count = multi["PARTITIONS"] * multi["DEPTH"]
                    run = subprocess.run([str(getattr(args, name).resolve()), address],
                                         input=f"{multi['TOPIC']} {count} 1048576 {cap}\n",
                                         capture_output=True, text=True, timeout=40)
                    if run.returncode:
                        raise RuntimeError((name, peer, run.stderr[-600:]))
                    row = json.loads(run.stdout)
                    pairs = [(int(a), int(n)) for a, n in re.findall(r"^DRAIN_VISITS (\d+) (\d+)$", run.stderr, re.M)]
                    if not pairs or row["records"] != count or sum(row["poll_records"]) != count or max(row["poll_records"]) > cap:
                        raise ValueError((peer, name, cap))
                    histogram = collections.Counter(pairs)
                    results.append({"broker": peer, "client": name, "cap": cap, "verified_records": count,
                                    "positive_polls": sum(n > 0 for n in row["poll_records"]),
                                    "drains": len(pairs), "queued_runs_sum": sum(a for a, _ in pairs),
                                    "examined_runs_sum": sum(n for _, n in pairs),
                                    "histogram_queued_examined_calls": [[a, n, k] for (a, n), k in sorted(histogram.items())]})
    (args.output / "run-visits.json").write_text(json.dumps(results, indent=2) + "\n")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="action", required=True)
    builder = sub.add_parser("build")
    for name in ("archive", "output", "target"):
        builder.add_argument("--" + name, type=Path, required=True)
    sample = sub.add_parser("check")
    for name in ("before", "candidate", "results", "output", "kafka", "operator"):
        sample.add_argument("--" + name, type=Path, required=True)
    for name in ("broker-cpu", "client-cpu"):
        sample.add_argument("--" + name, type=int, required=True)
    args = parser.parse_args()
    (build if args.action == "build" else check)(args)
