"""One Linux core per active client. Pin the broker separately with taskset."""
from contextlib import ExitStack
from itertools import permutations
from pathlib import Path
import hashlib
import json
import random
import select
import subprocess
import sys

HERE = Path(__file__).resolve().parent
ROLES = ("before", "after", "repeat", "java")
MODES = {"serial": (32, 0), "500rps": (24, 2_000_000)}


def schedule(cpu):
    rng = random.Random(19918 + cpu)
    for phase, cycles in [("prime", 1), ("measure", 5)]:
        for cycle in range(cycles):
            orders = list(permutations(ROLES))
            rng.shuffle(orders)
            for index, order in enumerate(orders):
                modes = list(MODES)
                rng.shuffle(modes)
                for mode in modes:
                    for role in order:
                        yield phase, cycle * len(orders) + index, mode, role


def validate(mode, times):
    count, interval = MODES[mode]
    if len(times) != 3 + 2 * count or any(type(t) is not int or t < 0 for t in times):
        raise ValueError("bad response")
    if min(times[0], times[1], times[-1], *times[3:-1:2]) <= 0:
        raise ValueError("zero duration")
    if interval == 0 and any(times[2:-1:2]):
        raise ValueError("unexpected queue time")
    if interval:
        for i in range(2, len(times) - 3, 2):
            if times[i] + times[i+1] > interval + times[i+2]:
                raise ValueError("overlapping scheduled calls")


def stop(process):
    if process.stdin:
        process.stdin.close()
    try:
        status = process.wait(15)
    except subprocess.TimeoutExpired:
        process.kill()
        process.wait()
        raise
    if status:
        raise RuntimeError((process.args, status))


def run(cpu, commands):
    from verify import broker

    with ExitStack() as scope:
        addr = scope.enter_context(broker(f"apache-{cpu}"))
        children = {}
        for role, command in commands.items():
            log = scope.enter_context(open(f"{role}-{cpu}.log", "x"))
            child = subprocess.Popen(["taskset", "-c", str(cpu), *command, addr],
                                     stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=log, text=True)
            scope.callback(stop, child)
            children[role] = child
        with open(f"cpu-{cpu}.jsonl", "x") as output:
            for phase, block, mode, role in schedule(cpu):
                child = children[role]
                count, interval = MODES[mode]
                child.stdin.write(f"{count} {interval}\n")
                child.stdin.flush()
                if not select.select([child.stdout], [], [], 45)[0]:
                    raise TimeoutError((cpu, phase, block, mode, role))
                times = json.loads(child.stdout.readline())
                validate(mode, times)
                output.write(json.dumps([phase, block, mode, role, times], separators=(",", ":")) + "\n")
                output.flush()
    print("completed", cpu, flush=True)


if __name__ == "__main__":
    sys.path.insert(0, str(HERE.parent / "rf1-discovery-20261216"))
    from verify import JAVA, CLIENTS

    if hashlib.sha256(CLIENTS.read_bytes()).hexdigest() != "9e4514622675f9b24c83373d0d5b35dd7a4dba34bad69762fe90a9e54cfb71de":
        raise ValueError("unexpected Kafka SDK")
    subprocess.run(["java", "com.sun.tools.javac.Main", "-Xlint:all", "-Werror", "-cp", CLIENTS,
                    "-d", ".", HERE / "ListLive.java"], check=True)
    before, after = (Path(arg).resolve() for arg in sys.argv[1:])
    commands = {"before": [before], "after": [after], "repeat": [after], "java": [*JAVA, "ListLive"]}
    for core in (0, 4):
        run(core, commands)
