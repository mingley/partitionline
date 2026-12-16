"""Compare two private RF1 operators with a duplicate operator and two fixed readers."""
import gzip
import hashlib
import json
import os
from contextlib import ExitStack
from itertools import permutations
from pathlib import Path
import random
import runpy
import sys
import time
from statistics import median

PERF = Path("docs/evidence/perf").resolve()
sys.path[:0] = [str(PERF / n) for n in ("consumer-deltas-20261216", "rf1-discovery-20261216")]
from history import COUNT, populate, verify_one
from live import children, PAGE, POLL
from summarize import paired

BROKERS = ("before", "trial", "copy")
READERS = ("librdkafka", "java")


def read_calls(pid):
    lines = Path(f"/proc/{pid}/io").read_text().splitlines()
    return int(dict(line.split(": ") for line in lines)["syscr"])


def schedule():
    rng = random.Random(119519)
    orders = list(permutations(BROKERS)) * 4
    rng.shuffle(orders)
    for name in READERS:
        for block in range(-4, 24):
            for server in orders[block]:
                yield name, block, server


def main(before, trial, readers, work, cpu):
    from verify import broker
    api = runpy.run_path(str(PERF / "client-fetch-pages-20261203" / "run.py"))
    work.mkdir()
    os.environ["PL_READER_ISOLATION"] = "read_uncommitted"
    cmd = {"librdkafka": [readers / "bin/librdkafka"],
           "java": ["java", "-Xms96m", "-Xmx128m", "-cp",
                    f"{readers}/java:{os.environ['K']}/libs/*", "Readback"]}
    stamp = time.time_ns() // 1_000_000
    addresses, pids = {}, {}
    paths = {"before": before, "trial": trial, "copy": trial}
    with ExitStack() as stack:
        for server in BROKERS:
            prev = children()
            addresses[server] = stack.enter_context(broker(work / server, paths[server]))
            pids[server], = children() - prev
            populate(addresses[server], stamp)
        with gzip.open(work / "scans.jsonl.gz", "xt") as raw:
            it = iter(schedule())
            for reader in READERS:
                group = {}
                try:
                    for name, addr in addresses.items():
                        group[name] = api["Reader"](["taskset", "-c", cpu, *cmd[reader], addr],
                                                   work / name / f"{reader}.log")
                    for _ in range(28 * len(group)):
                        name, block, server = next(it)
                        assert name == reader
                        calls = read_calls(pids[server])
                        row = api["scan"](group[server], pids[server], "delta-large", PAGE,
                                          count=COUNT, limit=POLL, lifecycle_timeout=25)
                        delta = read_calls(pids[server]) - calls
                        row.update(client=name, server=server, block=block, syscr=delta)
                        raw.write(json.dumps(row, separators=(",", ":")) + "\n")
                finally:
                    codes = []
                    for worker in group.values():
                        codes.append(worker.stop(interrupted=False))
                        worker.log.close()
                    if any(codes):
                        raise RuntimeError(codes)
    hashes = {k: hashlib.sha256(p.read_bytes()).hexdigest() for k, p in paths.items()}
    layouts = {name: verify_one("rf1", work / name / "data", stamp) for name in BROKERS}
    assert all(layout == layouts["before"] for layout in layouts.values())
    (work / "proof.json").write_text(json.dumps(dict(sha256=hashes, layouts=layouts), indent=2) + "\n")


def report(work):
    data = json.loads((work / "proof.json").read_text())
    assert data["sha256"]["trial"] == data["sha256"]["copy"] != data["sha256"]["before"]
    assert set(data["layouts"]) == set(BROKERS)
    assert all(layout == data["layouts"]["before"] for layout in data["layouts"].values())
    layout = data["layouts"]["before"]["delta-large"]
    assert layout["batches"] == 2 and layout["records_per_batch"] == 16_384
    assert layout["bytes"] == 210_071 + 221_181 and layout["records"] == COUNT
    cells = {(name, server): [] for name in READERS for server in BROKERS}
    with gzip.open(work / "scans.jsonl.gz", "rt") as stream:
        for expected, line in zip(schedule(), stream, strict=True):
            row = json.loads(line)
            assert tuple(row[k] for k in ("client", "block", "server")) == expected
            assert row["outcome"] == "verified" and row["verified_scans"] == 1
            assert sum(row["poll_records"]) == row["records"] == COUNT
            assert 0 <= min(row["poll_records"]) <= max(row["poll_records"]) <= POLL
            assert len(row["poll_ns"]) == len(row["poll_records"]) and min(row["poll_ns"]) >= 0
            assert 0 < row["first_ns"] <= row["scan_ns"] <= row["lifecycle_ns"]
            assert row["syscr"] > 0
            if row["block"] >= 0:
                cells[row["client"], row["server"]].append(row)
    rng = random.Random(123)
    samples = [rng.choices(range(24), k=24) for _ in range(5000)]
    for reader in READERS:
        for s in BROKERS:
            rows = cells[reader, s]
            print(reader, s, "median syscr", median(r["syscr"] for r in rows),
                  "scan us p50/max", round(median(r["scan_ns"] for r in rows) / 1000),
                  round(max(r["scan_ns"] for r in rows) / 1000),
                  "first us p50/max", round(median(r["first_ns"] for r in rows) / 1000),
                  round(max(r["first_ns"] for r in rows) / 1000))
        for a, b in (("before", "trial"), ("before", "copy"), ("trial", "copy")):
            print(reader, b, "vs", a, "rate, inverse p50", paired(cells[reader,a], cells[reader,b], samples))


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("enable assertions")
    if len(sys.argv) == 2:
        report(Path(sys.argv[1]))
    else:
        main(*map(Path, sys.argv[1:5]), sys.argv[5])
