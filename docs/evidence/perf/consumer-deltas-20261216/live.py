"""Balanced, serial client and broker comparisons on fresh identical local logs."""
from contextlib import ExitStack, contextmanager
from itertools import permutations
import json
import os
from pathlib import Path
import random
import runpy
import sys
import time

import history

CLIENTS = ("before", "after", "java", "librdkafka")
SERVERS = ("rf1", "apache")
LEVELS = ("read_uncommitted", "read_committed")
PAGE = 1_048_576
POLL = 256


def plan():
    orders = list(permutations(CLIENTS))
    random.Random(831019).shuffle(orders)
    for block in range(-2, len(orders)):
        for i in range(2):
            topic = tuple(history.BATCHES)[(i + block) % 2]
            for position, name in enumerate(orders[block]):
                order = SERVERS if (i + CLIENTS.index(name)) % 2 else SERVERS[::-1]
                for server in order:
                    yield block, topic, position, name, server


def children():
    result = set()
    for path in Path("/proc").glob("[0-9]*/stat"):
        try:
            fields = path.read_text().rsplit(") ", 1)[1].split()
        except (FileNotFoundError, ProcessLookupError, PermissionError):
            continue
        if int(fields[1]) == os.getpid():
            result.add(int(path.parent.name))
    return result


@contextmanager
def readers(api, location, addr, cpu, work):
    commands = {name: [location / "bin" / name] for name in CLIENTS if name != "java"}
    commands["java"] = ["java", "-Xms96m", "-Xmx128m", "-cp",
                        f"{location}/java:{os.environ['K']}/libs/*", "Readback"]
    group = {}
    work.mkdir()
    try:
        for name, cmd in commands.items():
            group[name] = api["Reader"](["taskset", "-c", str(cpu), *cmd, addr], work / f"{name}.log")
        yield group
    finally:
        codes = {}
        for name, worker in group.items():
            codes[name] = worker.stop(interrupted=False)
            worker.log.close()
        if sys.exc_info()[0] is None and any(codes.values()):
            raise RuntimeError(codes)


def main(drivers, operator, location, work, cpu):
    from verify import broker
    api = runpy.run_path(str(drivers / "run.py"))
    work.mkdir()
    stamp = time.time_ns() // 1_000_000
    addresses, pids, receipts = {}, {}, {}
    with ExitStack() as stack:
        for server in SERVERS:
            prev = children()
            binary = operator if server == "rf1" else None
            addresses[server] = stack.enter_context(broker(work / server, binary))
            pids[server], = children() - prev
            receipts[server] = history.populate(addresses[server], stamp)
        (work / "receipts.json").write_text(json.dumps(receipts, indent=2) + "\n")
        for level in LEVELS:
            os.environ["PL_READER_ISOLATION"] = level
            with ExitStack() as owned, (work / f"{level}.jsonl").open("x") as raw:
                groups = {s: owned.enter_context(readers(api, location, addresses[s], cpu, work / f"{s}-{level}"))
                          for s in SERVERS}
                for block, topic, position, name, server in plan():
                    row = api["scan"](groups[server][name], pids[server], topic, PAGE,
                                      count=history.COUNT, limit=POLL, lifecycle_timeout=25)
                    row.update(block=block, topic=topic, position=position, client=name, server=server)
                    print(json.dumps(row, separators=(",", ":")), file=raw, flush=True)
            print(work.name, level, "complete", flush=True)
    logs = history.verify(work / "rf1/data", work / "apache/data", stamp)
    (work / "layout.json").write_text(json.dumps(logs, indent=2) + "\n")


if __name__ == "__main__":
    main(*map(Path, sys.argv[1:5]), int(sys.argv[5]))
