"""Measure complete subscription encoding with pinned readers, Python fixtures and balanced order."""

import argparse
from contextlib import ExitStack
import gzip
import hashlib
import json
import os
from pathlib import Path
import platform
import random
import selectors
import subprocess

from fixtures import CASES


def sha(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


class Worker:
    def __init__(self, command, directory, label):
        self.log = (directory / (label + ".log")).open("w")
        self.process = subprocess.Popen(
            command, stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=self.log, text=True, bufsize=1
        )
        self.select = selectors.DefaultSelector()
        self.select.register(self.process.stdout, selectors.EVENT_READ)

    def line(self, timeout):
        if not self.select.select(timeout):
            raise TimeoutError("subscription worker did not respond")
        result = self.process.stdout.readline().strip()
        if not result:
            raise RuntimeError("subscription driver exited before verification")
        return result

    def close(self):
        self.process.stdin.close()
        try:
            self.process.wait(timeout=5)
        except subprocess.TimeoutExpired:
            self.process.kill()
            self.process.wait()
        self.process.stdout.close()
        self.select.close()
        self.log.close()


def measure(args):
    if not __debug__ or args.rounds < 1 or args.warmups < 0 or args.cpu not in os.sched_getaffinity(0):
        raise ValueError("enable assertions and choose a valid CPU, round count and warmup count")
    work = args.output.resolve()
    work.mkdir(parents=True, exist_ok=False)
    fix = args.fixtures.resolve()
    before = args.before.resolve()
    programs = {"before": [str(before)]}
    hashes = {
        "before": sha(before),
        "fixture_cases": sha(fix / "cases.tsv"),
        "fixture_bytes": sha(fix / "receipts.json"),
    }
    if args.candidate:
        candidate = args.candidate.resolve()
        if sha(candidate) == hashes["before"]:
            raise ValueError("expected distinct before and candidate readers")
        java = args.java.resolve()
        kafka = args.kafka.resolve()
        programs.update(
            candidate=[str(candidate)],
            copy=[str(candidate)],
            java=[
                "java",
                "-XX:ActiveProcessorCount=1",
                "-XX:+UseSerialGC",
                "-Xms192m",
                "-Xmx512m",
                "-cp",
                f"{java}:{kafka}/libs/*",
                "EncodeSubscription",
            ],
        )
        hashes.update(
            candidate=sha(candidate),
            copy=sha(candidate),
            java=sha(java / "EncodeSubscription.class"),
            kafka=sha(kafka / "libs/kafka-clients-4.4.0.jar"),
        )
    info = {
        "hashes": hashes,
        "rounds": args.rounds,
        "warmups": args.warmups,
        "phase": args.phase,
        "cpu": args.cpu,
        "kernel": platform.release(),
        "quota": Path("/sys/fs/cgroup/cpu.max").read_text().strip(),
        "cpu_model": next(
            x.split(":", 1)[1].strip()
            for x in Path("/proc/cpuinfo").read_text().splitlines()
            if x.startswith("model name")
        ),
        "java": subprocess.run(
            ["java", "-version"], capture_output=True, text=True, check=True
        ).stderr.strip(),
    }
    (work / "identity.json").write_text(json.dumps(info, indent=2, sort_keys=True) + "\n")
    with ExitStack() as stack, gzip.open(work / "trials.jsonl.gz", "xt") as out:
        workers = {}
        for name, command in programs.items():
            worker = Worker(["taskset", "-c", str(args.cpu), *command, str(fix)], work, name)
            stack.callback(worker.close)
            if worker.line(60) != "ready":
                raise ValueError("driver failed its wire check")
            workers[name] = worker
        for repeat in range(-args.warmups, args.rounds):
            for j in range(len(CASES)):
                index = (j + repeat + args.phase) % len(CASES)
                name, _, _, _, calls = CASES[index]
                order = sorted(workers)
                random.Random(7043 + index * 13 + args.phase * 701 + repeat // len(order)).shuffle(order)
                shift = (repeat + args.phase) % len(order)
                for position, peer in enumerate(order[shift:] + order[:shift]):
                    worker = workers[peer]
                    worker.process.stdin.write(f"{name} {calls}\n")
                    worker.process.stdin.flush()
                    durations = list(map(int, worker.line(30).split(",")))
                    if len(durations) != calls or min(durations) <= 0:
                        raise ValueError("incomplete verified encodes")
                    out.write(
                        json.dumps(
                            dict(
                                case=name,
                                repeat=repeat,
                                phase=args.phase,
                                peer=peer,
                                position=position,
                                ns=durations,
                            ),
                            separators=(",", ":"),
                        )
                        + "\n"
                    )
        if any(w.process.poll() is not None for w in workers.values()):
            raise RuntimeError("worker exited during comparison")


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    for n in ("output", "before", "fixtures"):
        p.add_argument("--" + n, type=Path, required=True)
    for n in ("candidate", "kafka", "java"):
        p.add_argument("--" + n, type=Path)
    for n in ("rounds", "warmups", "phase", "cpu"):
        p.add_argument("--" + n, type=int, required=True)
    a = p.parse_args()
    if a.candidate and (not a.kafka or not a.java):
        p.error("comparison requires the Kafka distribution and compiled Java driver")
    measure(a)
