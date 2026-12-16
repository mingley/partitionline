"""Compare public client calls against the same ordinary RF1 server on a warm socket."""
from contextlib import ExitStack, contextmanager
import csv
import gzip
import json
import os
from pathlib import Path
import select
import subprocess
import sys

ROLES = ("admin", "consumer")
COUNTS = (1, 64, 1024)
PEERS = ("before", "after", "control")
CASES = [(role, n) for n in COUNTS for role in ROLES]
BLOCKS, REPS = 24, 12
# Revisit the two conspicuous tail losses with fresh processes and longer bursts.
if os.environ.get("RECHECK_OFFSETS") == "1":
    CASES = [("admin", 1), ("consumer", 1024)]
    BLOCKS, REPS = 72, 24


def plan():
    for block in range(BLOCKS):
        k = block % len(CASES)
        for j, (role, count) in enumerate(CASES[k:] + CASES[:k]):
            b = (2 * block + j) % len(PEERS)
            for peer in PEERS[b:] + PEERS[:b]:
                yield block, role, count, peer


@contextmanager
def driver(path, address):
    proc = subprocess.Popen([path, address], text=True, stdin=subprocess.PIPE, stdout=subprocess.PIPE)

    def line():
        if not select.select([proc.stdout], [], [], 45)[0]:
            raise TimeoutError(path)
        result = proc.stdout.readline()
        if not result:
            raise EOFError(path)
        return result.strip()

    def run(role, count):
        print(role, count, REPS, file=proc.stdin, flush=True)
        times = json.loads(line())
        assert len(times) == REPS and all(ns > 0 for ns in times)
        return times

    try:
        assert line() == "ready"
        yield run
        proc.stdin.close()
        assert proc.wait(30) == 0
    finally:
        if proc.poll() is None:
            proc.kill()
            proc.wait()


def run(cpu, cores, operator, before, after):
    from verify import broker

    os.sched_setaffinity(0, cores)
    rows = []
    with broker(f"rf1-{cpu}", Path(operator).resolve()) as address:
        os.sched_setaffinity(0, {cpu})
        subprocess.run([before, address, "create"], timeout=60, check=True)
        with ExitStack() as stack:
            clients = {key: stack.enter_context(driver(path, address))
                       for key, path in zip(PEERS, (before, after, before))}
            for role, count in CASES:
                for client in clients.values():
                    client(role, count)
            for block, role, count, peer in plan():
                sample = clients[peer](role, count)
                rows.extend((block, role, count, peer, i, ns) for i, ns in enumerate(sample))
    with gzip.open(f"cpu-{cpu}.csv.gz", "wt", newline="") as f:
        writer = csv.writer(f)
        writer.writerow(("block", "api", "partitions", "peer", "rep", "ns"))
        writer.writerows(rows)
    print(cpu, len(rows), "calls", sum(r[2] for r in rows), "verified offsets")


if __name__ == "__main__":
    run(int(sys.argv[1]), set(map(int, sys.argv[2].split(","))), *sys.argv[3:])
