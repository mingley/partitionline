"""Private stopped-journal RF1 Fetch v6 A/B probe. Run from repository root, Linux and Python 3.11+."""

import argparse
import contextlib
import hashlib
import json
import os
import random
import runpy
import shutil
import socket
import statistics
import struct
import subprocess
import tempfile
import time
from pathlib import Path

EVIDENCE = Path("docs/evidence/perf").resolve()
WINDOW = EVIDENCE / "rf1-window-reads-20261204"
B = Path(__file__).resolve().parent
scan = runpy.run_path(str(EVIDENCE / "rf1-fetch-readback-20261203" / "fetch_v6.py"))[
    "scan"
]
match = runpy.run_path(str(WINDOW / "stages.py"))["matched"]
verify = runpy.run_path(str(WINDOW / "report.py"))
ORDERS = (
    ("before", "candidate", "copy"),
    ("candidate", "copy", "before"),
    ("copy", "before", "candidate"),
    ("copy", "candidate", "before"),
    ("before", "copy", "candidate"),
    ("candidate", "before", "copy"),
)


def sha(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


@contextlib.contextmanager
def operator(binary, root, data, cpu, sample):
    root.mkdir()
    with (
        tempfile.TemporaryDirectory(dir=root) as temp,
        (root / "operator.log").open("wb") as out,
    ):
        private = Path(temp) / "data"
        shutil.copytree(data, private)
        with socket.socket() as reserve:
            reserve.bind(("127.0.0.1", 0))
            port = reserve.getsockname()[1]
        address = f"127.0.0.1:{port}"
        command = ["taskset", "-c", str(cpu)]
        if sample:
            command += [
                "env",
                "LD_PRELOAD=" + str(B / "sample.so"),
                "PL_FETCH_SAMPLE_FILE=" + str(root / "socket-samples.bin"),
            ]
        command += [
            binary,
            "serve",
            "--data",
            private,
            "--listen",
            address,
            "--advertise-host",
            "127.0.0.1",
            "--cluster",
            "scan-study",
        ]
        proc = subprocess.Popen(
            command,
            stderr=out,
            stdout=out,
            env={**os.environ, "TOKIO_WORKER_THREADS": "1", "LC_ALL": "C"},
        )
        try:
            for _ in range(400):
                if proc.poll() is not None:
                    raise RuntimeError(out.name)
                try:
                    with socket.create_connection(("127.0.0.1", port), timeout=0.2):
                        break
                except OSError:
                    time.sleep(0.01)
            else:
                raise RuntimeError("startup timed out")
            yield address
        finally:
            if proc.poll() is None:
                proc.terminate()
            proc.wait(timeout=10)


def run(args):
    root = B / args.output
    root.mkdir(exist_ok=False)
    ops = {
        "before": B / args.before,
        "candidate": B / args.candidate,
        "copy": B / args.candidate,
    }
    hashes = {name: sha(path) for name, path in ops.items()}
    assert (
        __debug__
        and args.client != args.broker
        and {args.client, args.broker} <= os.sched_getaffinity(0)
    )
    os.sched_setaffinity(0, {args.client})
    if args.fixed:
        assert not args.sample
        data = args.fixed / "rf1-data"
        identity = json.loads((args.fixed / "layout.json").read_text())["rf1"]
        cases = [
            (topic, layout["records"], kib * 1024, layout["sha256"])
            for topic, layout in identity.items()
            for kib in (64, 1024)
        ]
        warmups = 1
    else:
        data = args.seed / "candidate-data"
        identity = json.loads((args.seed / "native-identity.json").read_text())[
            "batches"
        ]["rf1"]
        assert set(verify["layout"](args.seed)) == set(identity.values())
        cases = [
            (topic, 4500, 1024 * 1024, digest)
            for topic, digest in sorted(identity.items())
        ]
        assert len(cases) == 6
        warmups = 2
    observations = []
    for block in range(args.blocks):
        rows = {name: [] for name in ops}
        with contextlib.ExitStack() as contexts:
            addresses = {
                name: contexts.enter_context(
                    operator(
                        ops[name],
                        root / f"{block}-{name}",
                        data,
                        args.broker,
                        args.sample,
                    )
                )
                for name in ORDERS[block % 6]
            }
            for repeat in range(-warmups, args.rounds):
                for slot in range(len(cases)):
                    topic, count, page, digest = cases[
                        (slot + repeat + block) % len(cases)
                    ]
                    for name in ORDERS[(block + repeat * 2 + slot) % 6]:
                        first = time.monotonic_ns()
                        result = scan(addresses[name], topic, count, page)
                        last = time.monotonic_ns()
                        assert (
                            result["batch_sha256"] == digest
                            and result["partial_bytes"] == 0
                        )
                        assert args.fixed or len(result["fetch_ns"]) == 1
                        framing = (
                            4 + 12 + 2 + len(topic) + struct.calcsize(">iihqqqi") + 4
                        )
                        rows[name].append(
                            dict(
                                block=block,
                                slot=name,
                                repeat=repeat,
                                topic=topic,
                                records=count,
                                page_bytes=page,
                                first_mono_ns=first,
                                last_mono_ns=last,
                                wire_response_bytes=framing * len(result["fetch_ns"])
                                + result["record_bytes"],
                                **result,
                            )
                        )
        for name, values in rows.items():
            if args.sample:
                stages = match(root / f"{block}-{name}", values)
                for row in values:
                    if row["repeat"] >= 0:
                        row["stage_ns"] = stages[row["topic"], row["repeat"]][
                            "read_to_first_write"
                        ]
            observations.extend(values)
        print("complete block", block, flush=True)
    settings = {k: str(v) for k, v in vars(args).items()}
    (root / "rows.json").write_text(
        json.dumps(
            {"settings": settings, "hashes": hashes, "rows": observations}, indent=2
        )
    )
    return summarize(root)


def interval(ratios):
    # Resample process blocks to keep scans from the same start together.
    rng = random.Random(6942)
    bootstrap = sorted(
        statistics.median(rng.choices(ratios, k=len(ratios))) for _ in range(10_000)
    )
    return [bootstrap[249], bootstrap[9749]]


def summarize(root):
    raw = json.loads((root / "rows.json").read_text())
    rows = [v for v in raw["rows"] if v["repeat"] >= 0]
    estimators = {"wire": lambda v: sum(v["fetch_ns"])}
    if "stage_ns" in rows[0]:
        estimators["request_to_write"] = lambda v: v["stage_ns"]
    result = {}
    for records, page in sorted({(v["records"], v["page_bytes"]) for v in rows}):
        subset = [v for v in rows if (v["records"], v["page_bytes"]) == (records, page)]
        for metric, value in estimators.items():
            buckets = {
                k: {
                    (v["block"], v["repeat"], v["topic"]): value(v)
                    for v in subset
                    if v["slot"] == k
                }
                for k in raw["hashes"]
            }
            key = f"{records} records {page // 1024} KiB {metric}"
            result[key] = {}
            for name, times in buckets.items():
                assert times.keys() == buckets["before"].keys()
                overall = verify["tails"](list(times.values()))
                groups = sorted({k[0] for k in times})
                ratios = []
                for block in groups:
                    local = [k for k in times if k[0] == block]
                    ratios.append(
                        statistics.median(buckets["before"][k] for k in local)
                        / statistics.median(times[k] for k in local)
                    )
                result[key][name] = {
                    "count": len(times),
                    "p50_p95_p99_ms": overall,
                    "median_block_speedup": statistics.median(ratios),
                    "win_count": sum(v > 1 for v in ratios),
                    "block_ratios": ratios,
                    "block_median_95": interval(ratios),
                }
                print(
                    key,
                    name,
                    len(times),
                    overall,
                    round(statistics.median(ratios), 3),
                    sum(v > 1 for v in ratios),
                    "/",
                    len(ratios),
                )
    (root / "summary.json").write_text(json.dumps(result, indent=2))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("output")
    parser.add_argument("--sample", action="store_true")
    parser.add_argument("--fixed", type=Path)
    parser.add_argument(
        "--seed", type=Path, default=Path("target/broker-fetch-stage-goal/seed")
    )
    parser.add_argument("--blocks", type=int, default=6)
    parser.add_argument("--rounds", type=int, default=12)
    parser.add_argument("--client", type=int, default=4)
    parser.add_argument("--broker", type=int, default=3)
    parser.add_argument("--before", default="before")
    parser.add_argument("--candidate", default="candidate")
    parser.add_argument(
        "--summarize",
        action="store_true",
        help="recompute the timing summary from rows.json in an existing output directory",
    )
    args = parser.parse_args()
    if args.summarize:
        summarize(B / args.output)
    else:
        run(args)
