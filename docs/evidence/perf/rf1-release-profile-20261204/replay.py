"""Compare two installed RF1 servers and Apache with identical external readers."""
import argparse
import contextlib
import gzip
import hashlib
import importlib.metadata
import json
import os
from pathlib import Path
import platform
import random
import runpy
import shutil
import sys

EVIDENCE = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(EVIDENCE / "capped-consumer-20261204"))
from wire import disk_hashes, scan as fetch_v6, serve_copies, study

readback = runpy.run_path(str(EVIDENCE / "fixed-java-rf1-20261203/run.py"))["readback"]
PEERS = ("apache", "before", "candidate")
COUNT = study["COUNT"]


def sha256(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def run(args):
    work = args.output.resolve()
    digests = disk_hashes(args.results)
    builds = {name: sha256(path) for name, path in (
        ("before", args.operator), ("candidate", args.candidate), ("reader", args.reader))}
    if builds["before"] == builds["candidate"]:
        raise ValueError("choose distinct before and candidate executables")
    cases = [(batch, page, profile) for batch, page in study["CASES"]
             for profile in args.readers
             if profile != "librdkafka" or page == 1048576]
    with serve_copies(args) as (addresses, processes), contextlib.ExitStack() as stack:
        addresses["before"] = addresses.pop("rf1")
        processes["before"] = processes.pop("rf1")
        data = work / "candidate-data"
        shutil.copytree(args.results / "rf1-data", data)
        addresses["candidate"] = f"127.0.0.1:{study['free_ports']()[0]}"
        processes["candidate"] = stack.enter_context(study["serve_rf1"](
            args.candidate.resolve(), data, addresses["candidate"], args.broker_cpu, work / "candidate.log"))
        study["wait_ready"](addresses["candidate"], processes["candidate"])
        commands = {"rust": [args.reader.resolve()]}
        if "java" in args.readers or "native" in args.readers:
            build = args.external_build.resolve()
            commands["java"] = ["java", "-Xms96m", "-Xmx128m", "-cp", f"{build}/java:{args.kafka.resolve()}/libs/*", "Readback"]
            commands["native"] = [build / "bin/librdkafka"]
            builds.update(java_class=sha256(build / "java/Readback.class"), native=sha256(build / "bin/librdkafka"),
                          kafka_clients_jar=sha256(args.kafka / "libs/kafka-clients-4.4.0.jar"))
        readers = {}
        for name, address in addresses.items():
            for profile in args.readers:
                if profile in commands:
                    reader = study["Reader"](["taskset", "-c", str(args.client_cpu), *commands[profile], address],
                                             work / f"reader-{name}-{profile}.log")
                    readers[name, profile] = reader
                    stack.callback(reader.log.close)
                    stack.callback(reader.stop, False)
        with (work / "scans.jsonl.gz").open("xb") as data_file, gzip.GzipFile(
                filename="", mode="wb", fileobj=data_file, mtime=0) as output:
            for repeat in range(-args.warmups, args.rounds):
                for slot in range(len(cases)):
                    case = (repeat + slot) % len(cases)
                    batch, page, profile = cases[case]
                    topic = f"scan-b{batch}"
                    # Each of the three peers occupies every position once per block.
                    order = list(PEERS)
                    random.Random(4711 + 83 * case + repeat // len(order)).shuffle(order)
                    first = repeat % len(order)
                    for position, name in enumerate(order[first:] + order[:first]):
                        address = addresses[name]
                        try:
                            if profile in commands:
                                row = study["scan"](readers[name, profile], processes[name].pid, topic, page)
                            elif profile == "librdkafka":
                                row = readback(address, topic, COUNT)
                                row["outcome"] = "verified"
                            else:
                                row = fetch_v6(address, topic, COUNT, page)
                                expected = digests["apache" if name == "apache" else "rf1"][topic]
                                if row["batch_sha256"] != expected:
                                    raise ValueError(f"{name} returned different stored bytes for {topic}")
                                row.update(outcome="verified", records=COUNT, scan_ns=sum(row["fetch_ns"]))
                        except TimeoutError as error:
                            row = {"outcome": "timeout", "records": 0, "detail": str(error)}
                        row.update(peer=name, repeat=repeat, position=position, batch=batch, page=page, profile=profile)
                        output.write((json.dumps(row, separators=(",", ":")) + "\n").encode())
        get_versions = runpy.run_path(str(EVIDENCE.parent / "client/apache-4.4.0-20261203/smoke.py"))["api_versions"]
        ranges = {name: get_versions(address) for name, address in addresses.items()}
        (work / "api-versions.json").write_text(json.dumps(ranges, indent=2) + "\n")
        if any(process.poll() is not None for process in processes.values()):
            raise RuntimeError("a measured broker exited during replay")
    host = {"kernel": platform.release(), "machine": platform.machine(), "cpu_quota": Path("/sys/fs/cgroup/cpu.max").read_text().strip(),
            "model": next(line.split(":", 1)[1].strip() for line in Path("/proc/cpuinfo").read_text().splitlines()
                          if line.startswith("model name")), "python_binding": importlib.metadata.version("confluent-kafka")}
    identity = {"binary_sha256": builds, "disk_sha256": digests, "host": host,
                "broker_cpu": args.broker_cpu, "reader_cpu": args.client_cpu, "warmups": args.warmups, "rounds": args.rounds, "readers": args.readers}
    (work / "identity.json").write_text(json.dumps(identity, indent=2) + "\n")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    for arg in ("kafka", "operator", "candidate", "reader", "results", "output"):
        parser.add_argument("--" + arg, required=True, type=Path)
    parser.add_argument("--readers", nargs="+", choices=("rust", "librdkafka", "fetch_v6", "java", "native"),
                        default=["rust", "librdkafka", "fetch_v6"])
    parser.add_argument("--external-build", type=Path, help="pinned Java and native reader build from the five-client comparison")
    parser.add_argument("--broker-cpu", required=True, type=int)
    parser.add_argument("--client-cpu", required=True, type=int)
    parser.add_argument("--rounds", type=int, default=120)
    parser.add_argument("--warmups", type=int, default=12)
    args = parser.parse_args()
    if (not __debug__ or args.broker_cpu == args.client_cpu
            or not {args.broker_cpu, args.client_cpu}.issubset(os.sched_getaffinity(0))
            or args.rounds < 3 or args.rounds % 3 or args.warmups < 0):
        parser.error("enable assertions, select two available CPUs and use complete three-round measurement blocks")
    if len(set(args.readers)) != len(args.readers) or (set(args.readers) & {"java", "native"} and args.external_build is None):
        parser.error("select distinct readers and supply --external-build for Java and native clients")
    run(args)
