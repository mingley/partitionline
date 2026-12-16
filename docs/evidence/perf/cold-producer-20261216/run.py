"""Matched first-send bursts against two fresh single-node Apache deployments."""
import csv
import hashlib
import os
from pathlib import Path
import subprocess
import sys

from verify import broker, CLIENTS, K

HERE = Path(__file__).resolve().parent
JAVA = ["java", "-Xmx256m", "-XX:ActiveProcessorCount=1", "-cp", f".:{K}/libs/*", "ColdProducer"]
TRIALS = 72
SIZES = (1, 8, 32)
PEERS = ("before", "after", "java")
ORDERS = ((0, 1, 2), (1, 2, 0), (2, 0, 1))
fields = ["trial", "id", "offset", "start_ns", "end_ns", "release_ns", "done_ns"]


def check_receipts(receipts, records, n):
    with open(receipts) as f:
        reader = csv.DictReader(f)
        assert reader.fieldnames == fields
        rows = [tuple(int(row[k]) for k in fields) for row in reader]
    with open(records) as f:
        expected = [(int(r["offset"]), int(r["trial"]), int(r["id"])) for r in csv.DictReader(f)]
    assert len(rows) == len(expected) == TRIALS * n
    assert sorted((off, trial, i) for trial, i, off, *_ in rows) == expected
    assert [r[0] for r in expected] == list(range(len(expected)))
    for sample in range(TRIALS):
        block = rows[sample*n:(sample+1)*n]
        assert sorted((trial, i) for trial, i, *_ in block) == [(sample, i) for i in range(n)]
        assert all(sample*n <= off < (sample+1)*n and 0 <= start < end <= done-release
                   for _, _, off, start, end, release, done in block)
        assert len({row[-2:] for row in block}) == 1


def selected_sizes(args):
    if not args:
        return SIZES
    if len(args) == 1 and int(args[0]) in SIZES:
        return (int(args[0]),)
    raise ValueError(f"expected one of {SIZES}")


def run(directory, rep, sizes):
    driver, servers = [(0, {1, 2}), (4, {2, 3})][rep]
    os.sched_setaffinity(0, servers)
    matrix = [(n, PEERS[i]) for n, order in zip(SIZES, ORDERS) if n in sizes for i in order]
    if rep:
        matrix.reverse()
    with broker("apache-" + str(rep)) as addr:
        names = [f"cold-{rep}-{n}-{peer}" for n, peer in matrix]
        subprocess.run([directory / "after", "create", addr, *names], check=True, timeout=50)
        for (n, peer), topic in zip(matrix, names):
            cmd = JAVA if peer == "java" else [directory / peer]
            print(topic, "write", flush=True)
            with open(topic + ".csv", "w") as data:
                subprocess.run(["taskset", "-c", str(driver), *cmd, "write", addr, topic,
                                str(n), str(TRIALS)], stdout=data, check=True, timeout=90)
        for (n, peer), topic in zip(matrix, names):
            with open(topic + ".read", "w") as data:
                subprocess.run(JAVA + ["read", addr, topic], stdout=data, check=True, timeout=55)
            check_receipts(topic + ".csv", topic + ".read", n)
            print(topic, "verified", n * TRIALS, flush=True)


if __name__ == "__main__":
    directory = Path(sys.argv[1]).resolve()
    selected = selected_sizes(sys.argv[2:])
    digests = {}
    for name, path in [("before", directory / "before"), ("after", directory / "after"),
                       ("client jar", CLIENTS)]:
        digests[name] = hashlib.sha256(path.read_bytes()).hexdigest()
        print(name, digests[name], flush=True)
    assert digests["before"] != digests["after"]
    assert digests["client jar"] == "9e4514622675f9b24c83373d0d5b35dd7a4dba34bad69762fe90a9e54cfb71de"
    subprocess.run(["java", "com.sun.tools.javac.Main", "-cp", CLIENTS, "-Xlint:all", "-Werror",
                    "-d", ".", HERE / "ColdProducer.java"], check=True)
    for placement in range(2):
        run(directory, placement, selected)
