"""Measure public Consumer.end_offsets across missing and cached leaders on RF1."""
from contextlib import contextmanager, ExitStack
import csv
import gzip
import itertools
import os
from pathlib import Path
import random
import subprocess
import sys

sys.path.insert(0, str(Path("docs/evidence/perf/rf1-discovery-20261216").resolve()))
from verify import broker

CASES = ("cold 1", "warm 1", "cold 1024", "mixed 1024", "warm 1024")
REPS = 6


@contextmanager
def connect(binary, addr):
    proc = subprocess.Popen([binary, addr], text=True, stdin=subprocess.PIPE, stdout=subprocess.PIPE)

    def query(case):
        print(case, file=proc.stdin, flush=True)
        wall, busy, longest, polls = map(int, proc.stdout.readline().split(","))
        assert wall >= busy >= longest > 0 and polls > 0
        return wall, busy, longest, polls

    try:
        assert proc.stdout.readline().strip() == "ready"
        yield query
        proc.stdin.close()
        assert proc.wait(10) == 0
    finally:
        if proc.poll() is None:
            proc.kill()
            proc.wait()


def run(dest, operator, before, after, server_cpu, cpu, blocks):
    rng = random.Random(643 + cpu)
    rows = []
    os.sched_setaffinity(0, {server_cpu})
    with broker(dest / f"rf1-{cpu}", operator) as addr:
        os.sched_setaffinity(0, {cpu})
        subprocess.run([before, addr, "create"], check=True, timeout=60)
        with ExitStack() as stack:
            clients = {name: stack.enter_context(connect(binary, addr)) for name, binary in
                       (("before", before), ("after", after), ("copy", after))}
            orders = list(itertools.permutations(clients))
            schedules = {}
            for case in CASES:
                for query in clients.values():
                    for _ in range(3):
                        query(case)
                schedule = orders * (blocks // 6)
                rng.shuffle(schedule)
                schedules[case] = schedule
            for block in range(blocks):
                for case in rng.sample(CASES, len(CASES)):
                    for pos, name in enumerate(schedules[case][block]):
                        for rep in range(REPS):
                            rows.append((block, *case.split(), pos, name, rep, *clients[name](case)))
    with gzip.open(dest / f"cpu-{cpu}.csv.gz", "wt", newline="") as out:
        writer = csv.writer(out)
        writer.writerow(("block", "case", "n", "position", "peer", "rep", "wall_ns",
                         "poll_ns", "longest_ns", "polls"))
        writer.writerows(rows)
    print(cpu, len(rows), "calls", sum(int(row[2]) for row in rows), "verified offsets", flush=True)


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("enable assertions")
    operator, before, after = (Path(p).resolve(strict=True) for p in sys.argv[1:4])
    dest = Path(sys.argv[4]).resolve()
    blocks = int(sys.argv[5]) if len(sys.argv) > 5 else 24
    assert blocks > 0 and blocks % 6 == 0
    dest.mkdir()
    for server_cpu, cpu in ((3, 4), (0, 1)):
        run(dest, operator, before, after, server_cpu, cpu, blocks)
