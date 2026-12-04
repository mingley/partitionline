"""Repeat higher observed p99 cells across RF1 releases with reversed process startup order."""
import argparse
import contextlib
import gzip
import json
import os
from pathlib import Path
import random
import shutil

from replay import disk_hashes, fetch_v6, readback, sha256, study

CASES = (("fetch_v6", 64, 65536), ("fetch_v6", 64, 1048576), ("rust", 1, 1048576),
         ("librdkafka", 1, 1048576), ("native", 1, 1048576), ("native", 64, 65536),
         ("native", 64, 1048576), ("java", 1, 1048576), ("java", 64, 1048576))


def run(args, cases=CASES):
    work, source = args.output.resolve(), args.results.resolve()
    work.mkdir(parents=True, exist_ok=False)
    digests = disk_hashes(source)["rf1"]
    os.sched_setaffinity(0, {args.client_cpu})
    os.environ["TOKIO_WORKER_THREADS"] = "1"
    build, kafka = args.build.resolve(), args.kafka.resolve()
    commands = {"rust": [build / "bin/candidate"], "native": [build / "bin/librdkafka"],
                "java": ["java", "-Xms96m", "-Xmx128m", "-cp", f"{build}/java:{kafka}/libs/*", "Readback"]}
    paths = {"before": args.before.resolve(), "candidate": args.candidate.resolve()}
    with (work / "tails.jsonl.gz").open("xb") as target, gzip.GzipFile(
            filename="", fileobj=target, mode="wb", mtime=0) as output:
        for phase, launch in enumerate((("before", "candidate"), ("candidate", "before"))):
            with contextlib.ExitStack() as stack:
                servers, addresses, readers = {}, {}, {}
                for name in launch:
                    data = work / f"{phase}-{name}-data"
                    shutil.copytree(source / "rf1-data", data)
                    address = f"127.0.0.1:{study['free_ports']()[0]}"
                    server = stack.enter_context(study["serve_rf1"](paths[name], data, address, args.broker_cpu,
                                                                    work / f"{phase}-{name}.log"))
                    study["wait_ready"](address, server)
                    servers[name], addresses[name] = server, address
                    for profile, command in commands.items():
                        reader = study["Reader"](["taskset", "-c", str(args.client_cpu), *command, address],
                                                 work / f"{phase}-{name}-{profile}.log")
                        readers[name, profile] = reader
                        stack.callback(reader.log.close)
                        stack.callback(reader.stop, False)
                for repeat in range(-12, args.rounds_per_phase):
                    for slot in range(len(cases)):
                        case = (slot + repeat) % len(cases)
                        profile, batch, page = cases[case]
                        topic = f"scan-b{batch}"
                        first = (random.Random(811 + 73 * case + repeat // 2 + phase).randrange(2) + repeat) % 2
                        for position, name in enumerate(launch[first:] + launch[:first]):
                            addr = addresses[name]
                            try:
                                if profile == "fetch_v6":
                                    result = fetch_v6(addr, topic, 4500, page)
                                    if result["batch_sha256"] != digests[topic]:
                                        raise ValueError(f"{name} returned different stopped batch bytes")
                                    row = {"scan_ns": sum(result["fetch_ns"]), "records": 4500, "outcome": "verified"}
                                elif profile == "librdkafka":
                                    row = readback(addr, topic, 4500)
                                    row["outcome"] = "verified"
                                else:
                                    row = study["scan"](readers[name, profile], servers[name].pid, topic, page)
                            except TimeoutError as error:
                                row = {"records": 0, "outcome": "timeout", "detail": str(error)}
                            sample = {k: row[k] for k in ("records", "outcome", "scan_ns", "detail") if k in row}
                            sample.update(phase=phase, repeat=repeat, position=position, peer=name,
                                          profile=profile, batch=batch, page=page)
                            output.write((json.dumps(sample, separators=(",", ":")) + "\n").encode())
                if any(server.poll() is not None for server in servers.values()):
                    raise RuntimeError("RF1 exited during the tail repeat")
    identity = {"rf1_sha256": {n: sha256(path) for n, path in paths.items()}, "disk_sha256": digests,
                "rounds_per_phase": args.rounds_per_phase, "warmups_per_phase": 12,
                "startup_order": [["before", "candidate"], ["candidate", "before"]]}
    (work / "identity.json").write_text(json.dumps(identity, indent=2) + "\n")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("kafka", "before", "candidate", "build", "results", "output"):
        parser.add_argument("--" + name, type=Path, required=True)
    parser.add_argument("--broker-cpu", type=int, required=True)
    parser.add_argument("--client-cpu", type=int, required=True)
    parser.add_argument("--rounds-per-phase", type=int, default=300)
    supported = {f"{reader}/{batch}/{page}": (reader, batch, page)
                 for reader in ("rust", "java", "native", "fetch_v6", "librdkafka")
                 for batch in (1, 64) for page in (65536, 1048576)
                 if reader != "librdkafka" or page == 1048576}
    parser.add_argument("--case", choices=sorted(supported), action="append",
                        help="repeat this reader/batch/page case; repeat the flag for more cases")
    args = parser.parse_args()
    if (not __debug__ or args.client_cpu == args.broker_cpu or args.rounds_per_phase < 2 or args.rounds_per_phase % 2
            or not {args.client_cpu, args.broker_cpu}.issubset(os.sched_getaffinity(0))):
        parser.error("enable assertions, select two available CPUs and use complete two-round blocks")
    cases = [supported[name] for name in args.case] if args.case else CASES
    if len(set(cases)) != len(cases):
        parser.error("choose each tail case once")
    run(args, cases)
