"""Record the wall duration of each Future::poll on the two-million-record drain in a temporary checkout."""
import argparse
import json
from pathlib import Path
import re
import subprocess

HERE = Path(__file__).resolve().parent
TEST = "consumer::tests::profile_pending_drain_slices"
ORIGINAL = "consumer::tests::draining_many_fetched_records_does_not_hold_the_caller"
ANCHOR = '    #[tokio::test(flavor = "current_thread")]\n    async fn draining_many_fetched_records_does_not_hold_the_caller() {'


def profile(args):
    root = args.checkout.resolve()
    path = root / "src/consumer.rs"
    subprocess.run(["git", "diff", "--exit-code", "HEAD", "--", "src/consumer.rs"], cwd=root, check=True)
    source = path.read_bytes()
    anchor = ANCHOR.encode()
    if source.count(anchor) != 1:
        raise ValueError("expected exactly one existing drain test")
    order = json.loads((HERE / "consumer-order.json").read_text()) if args.ordered else [ORIGINAL]
    if order[-1] != ORIGINAL:
        raise ValueError("unexpected consumer order")
    rows = []
    try:
        path.write_bytes(source.replace(anchor, (HERE / "profile.rs").read_bytes() + b"\n" + anchor))
        build = subprocess.run(["cargo", "test", "--locked", "--lib", "--no-run", "--message-format=json"],
                               cwd=root, capture_output=True, text=True, check=True)
        executable, = (m["executable"] for m in map(json.loads, build.stdout.splitlines())
                       if m.get("reason") == "compiler-artifact" and m.get("executable") and m["profile"]["test"])
        for rep in range(args.rounds):
            run = subprocess.run([executable, "--exact", "--test-threads=1", "--nocapture", *order[:-1], TEST],
                                 cwd=root, capture_output=True, text=True, timeout=240)
            result = re.search(r"DRAIN_SLICES (\{.*?\})", run.stdout)
            if result is None:
                raise RuntimeError((run.returncode, (run.stdout + run.stderr)[-1000:]))
            rows.append({"repeat": rep, "exit": run.returncode, **json.loads(result[1])})
            args.output.write_text(json.dumps(rows) + "\n")
    finally:
        path.write_bytes(source)


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("checkout", type=Path)
    p.add_argument("output", type=Path)
    p.add_argument("--ordered", action="store_true")
    p.add_argument("--rounds", type=int, default=3)
    args = p.parse_args()
    if args.rounds <= 0:
        p.error("rounds must be positive")
    profile(args)
