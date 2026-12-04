"""Measure full verified catch-up through fixed Java and native consumers on stopped-log copies."""
import argparse
import contextlib
import copy
import gzip
import hashlib
import itertools
import json
import os
from pathlib import Path
import platform
import random
import runpy
import shutil
import sys

from prepare import EVIDENCE, HISTORIES, broker, free_ports, save, verify_stopped, wait_ready
sys.path.insert(0, str(EVIDENCE / "capped-consumer-20261204"))
from wire import serve_copies, study
from compare import io_counts

PAGES = [65_536, 1_048_576]
CLIENTS = ["java", "native"]
POLL = 256


def sha(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def measure(args):
    work, source = args.output.resolve(), args.results.resolve()
    if json.loads(json.dumps(verify_stopped(source))) != json.loads((source / "layout.json").read_text()):
        raise ValueError("input histories differ from the verified layout")
    build, kafka = args.build.resolve(), args.kafka.resolve()
    commands = {"java": ["java", "-Xms96m", "-Xmx128m", "-cp", f"{build}/java:{kafka}/libs/*", "Readback"],
                "native": [build / "bin/librdkafka"]}
    hashes = {"rf1": sha(args.operator), "java_consumer": sha(build / "java/Readback.class"),
              "native_consumer": sha(build / "bin/librdkafka"),
              "java_client_jar": sha(kafka / "libs/kafka-clients-4.4.0.jar"),
              "layout": sha(source / "layout.json")}
    if args.candidate:
        hashes["candidate"] = sha(args.candidate)
    if args.repeat_control:
        hashes["candidate_copy"] = hashes["candidate"]
    if args.mode == "pin":
        work.mkdir(parents=True, exist_ok=False)
    with contextlib.ExitStack() as stack:
        if args.mode == "pin":
            os.environ["TOKIO_WORKER_THREADS"] = "1"
            os.sched_setaffinity(0, {args.client_cpu})
            data = work / "rf1-data"
            shutil.copytree(source / "rf1-data", data)
            addr = f"127.0.0.1:{free_ports()[0]}"
            proc = stack.enter_context(broker(args.operator.resolve(), data, addr, args.broker_cpu, work / "rf1.log"))
            wait_ready(addr, proc)
            addresses, processes = {"rf1": addr}, {"rf1": proc}
        else:
            first = copy.copy(args)
            additional = {}
            if args.candidate:
                if hashes["candidate"] == hashes["rf1"]:
                    raise ValueError("expected distinct before and candidate executables")
                additional["candidate"] = args.candidate
            if args.repeat_control:
                if args.phase % 2:
                    first.operator = args.candidate
                    additional = {"rf1": args.operator}
                additional["candidate_copy"] = args.candidate
            addresses, processes = stack.enter_context(serve_copies(first))
            if args.repeat_control and args.phase % 2:
                addresses["candidate"] = addresses.pop("rf1")
                processes["candidate"] = processes.pop("rf1")
            for name, binary in additional.items():
                data = work / f"extra-{name}-data"
                shutil.copytree(source / "rf1-data", data)
                addr = f"127.0.0.1:{free_ports()[0]}"
                proc = stack.enter_context(broker(binary.resolve(), data, addr, args.broker_cpu, work / f"{name}.log"))
                wait_ready(addr, proc)
                addresses[name], processes[name] = addr, proc
        readers = {}
        for peer, addr in addresses.items():
            for client in CLIENTS:
                cmd = ["taskset", "-c", str(args.client_cpu), *commands[client], addr]
                reader = study["Reader"](cmd, work / f"{peer}-{client}.log")
                readers[peer, client] = reader
                stack.callback(reader.log.close)
                stack.callback(reader.stop, False)
        cases = list(itertools.product(HISTORIES, PAGES, CLIENTS))
        if args.repeat_control == "batched-mib":
            cases = [(64, 1_048_576, client) for client in CLIENTS]
        elif args.repeat_control:
            cases = [(1, 1_048_576, "java"), (64, 1_048_576, "java"), (64, 65_536, "native")]
        peers = sorted(addresses)
        save(work / "identity.json", {"mode": args.mode, "phase": args.phase, "warmups": args.warmups,
             "rounds": args.rounds, "hashes": hashes, "broker_cpu": args.broker_cpu, "client_cpu": args.client_cpu,
             "cpu_model": next(line.split(":", 1)[1].strip() for line in Path("/proc/cpuinfo").read_text().splitlines()
                               if line.startswith("model name")), "kernel": platform.release(),
             "cpu_quota": Path("/sys/fs/cgroup/cpu.max").read_text().strip(), "poll_limit": POLL,
             "clock_ticks_per_second": os.sysconf("SC_CLK_TCK"), "lifecycle_timeout_s": 15,
             "host_topology": {str(cpu): Path(f"/sys/devices/system/cpu/cpu{cpu}/topology/thread_siblings_list").read_text().strip()
                               for cpu in (args.client_cpu, args.broker_cpu)}})
        with (work / "scans.jsonl.gz").open("xb") as raw, gzip.GzipFile(filename="", mode="wb", fileobj=raw, mtime=0) as out:
            for repeat in range(-args.warmups, args.rounds):
                for slot in range(len(cases)):
                    case = (slot + repeat + args.phase) % len(cases)
                    batch, page, client = cases[case]
                    # A complete block places every broker in every position for this cell.
                    order = peers.copy()
                    random.Random(8311 + 97 * case + repeat // len(order) + 89 * args.phase).shuffle(order)
                    first = (repeat + args.phase) % len(order)
                    for position, peer in enumerate(order[first:] + order[:first]):
                        pid = processes[peer]
                        before = io_counts(pid)
                        row = study["scan"](readers[peer, client], pid.pid, f"catchup-b{batch}", page,
                                            count=HISTORIES[batch], limit=POLL, lifecycle_timeout=15)
                        after = io_counts(pid)
                        row.update(peer=peer, client=client, batch=batch, page=page, phase=args.phase,
                                   repeat=repeat, position=position,
                                   broker_read_syscalls=after["syscr"] - before["syscr"],
                                   broker_write_syscalls=after["syscw"] - before["syscw"])
                        out.write((json.dumps(row, separators=(",", ":")) + "\n").encode())
                if (repeat + 1) % 8 == 0:
                    print(f"phase {args.phase} completed round {repeat + 1}", flush=True)
        if args.mode == "compare":
            get_versions = runpy.run_path(str(EVIDENCE.parent / "client/apache-4.4.0-20261203/smoke.py"))["api_versions"]
            save(work / "api-versions.json", {peer: get_versions(address) for peer, address in addresses.items()})
        if any(p.poll() is not None for p in processes.values()):
            raise RuntimeError("a server exited before the final scan")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    for key in ("kafka", "operator", "build", "results", "output"):
        parser.add_argument("--" + key, type=Path, required=True)
    parser.add_argument("--candidate", type=Path)
    parser.add_argument("--repeat-control", nargs="?", const="original", choices=("original", "batched-mib"),
                        help="repeat the original three cells or both 64-record, 1 MiB readers with a second identical candidate broker")
    parser.add_argument("--mode", choices=("pin", "compare"), required=True)
    for key in ("phase", "broker-cpu", "client-cpu", "rounds", "warmups"):
        parser.add_argument("--" + key, type=int, required=True)
    args = parser.parse_args()
    if (not __debug__ or args.broker_cpu == args.client_cpu or not {args.broker_cpu, args.client_cpu} <= os.sched_getaffinity(0)
            or args.phase < 0 or args.rounds < 1 or args.warmups < 0 or (args.mode == "pin" and args.candidate)
            or (args.repeat_control and not args.candidate)):
        parser.error("enable assertions, use two distinct available CPUs and supply valid phase counts")
    measure(args)
