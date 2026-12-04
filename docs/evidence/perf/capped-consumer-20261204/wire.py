"""Replay matched Fetch v6 requests on copies of the stopped consumer study histories."""
import argparse
import collections
import contextlib
import gzip
import hashlib
import json
import os
from pathlib import Path
import re
import runpy
import shutil
import socket
import struct
import subprocess

HERE = Path(__file__).resolve().parent
study = runpy.run_path(str(HERE.parent / "client-fetch-pages-20261203" / "run.py"))
from fetch_v6 import scan


def disk_hashes(source):
    """Hash the original complete Kafka batch bytes in each stopped partition."""
    apache = {topic: row["log_sha256"] for topic, row in study["layout"](source / "apache-data").items()}
    rf1 = {}
    for journal in (source / "rf1-data/partitions").glob("*.journal"):
        raw = memoryview(journal.read_bytes())
        if raw[:8] != b"PLJRNL01":
            raise ValueError(f"bad journal header in {journal}")
        at = 24
        counts = collections.Counter()
        digest = hashlib.sha256()
        while at < len(raw):
            if raw[at:at + 8] != b"PLENTRY1":
                raise ValueError(f"bad entry header at {at} in {journal}")
            size, = struct.unpack_from(">I", raw, at + 8)
            at += 32
            batch = raw[at:at + size]
            if len(batch) != size:
                raise ValueError(f"short journal entry in {journal}")
            study["count_batches"](batch, counts)
            digest.update(batch)
            at += size
        if sum(n * groups for n, groups in counts.items()) != study["COUNT"]:
            raise ValueError(f"incomplete journal history in {journal}")
        topic = f"scan-b{max(counts)}"
        if topic in rf1:
            raise ValueError(f"ambiguous history for {topic}")
        rf1[topic] = digest.hexdigest()
    if set(rf1) != set(apache):
        raise ValueError("different topic layouts on the two peers")
    return {"rf1": rf1, "apache": apache}


@contextlib.contextmanager
def serve_copies(args):
    source, work = args.results.resolve(), args.output.resolve()
    # layout.json is written after both server subprocesses have stopped.
    if not (source / "layout.json").is_file():
        raise ValueError("run the consumer study to completion first")
    work.mkdir(parents=True, exist_ok=False)
    original = (source / "server.properties").read_text()
    apache_addr = re.search(r"^advertised.listeners=PLAINTEXT://(127\.0\.0\.1:\d+)$", original, re.M)[1]
    controller = re.search(r"^controller.quorum.bootstrap.servers=(127\.0\.0\.1:\d+)$", original, re.M)[1]
    # The stored single-node dynamic quorum uses its original controller endpoint.
    for addr in (apache_addr, controller):
        host, port = addr.split(":")
        with socket.socket() as probe:
            probe.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            probe.bind((host, int(port)))
    for name in ("apache-data", "rf1-data"):
        shutil.copytree(source / name, work / name)
    props = work / "server.properties"
    props.write_text(re.sub(r"^log.dirs=.*$", f"log.dirs={work / 'apache-data'}", original, flags=re.M))
    os.environ.update(KAFKA_HEAP_OPTS="-Xms192m -Xmx256m", TOKIO_WORKER_THREADS="1")
    os.sched_setaffinity(0, {args.client_cpu})
    with contextlib.ExitStack() as servers:
        apache = servers.enter_context(study["server"]([args.kafka / "bin/kafka-server-start.sh", props],
                                                       work / "apache.log", args.broker_cpu))
        subprocess.run([args.kafka / "bin/kafka-topics.sh", "--bootstrap-server", apache_addr, "--list"],
                       check=True, timeout=45, stdout=subprocess.DEVNULL)
        rf1_addr = f"127.0.0.1:{study['free_ports']()[2]}"
        rf1 = servers.enter_context(study["serve_rf1"](args.operator.resolve(), work / "rf1-data",
                                                       rf1_addr, args.broker_cpu, work / "rf1.log"))
        study["wait_ready"](rf1_addr, rf1)
        addresses = {"apache": apache_addr, "rf1": rf1_addr}
        yield addresses, {"apache": apache, "rf1": rf1}
        if apache.poll() is not None or rf1.poll() is not None:
            raise RuntimeError("broker exited during replay")


def run(args):
    work = args.output.resolve()
    expected = disk_hashes(args.results.resolve())
    rows = []
    with serve_copies(args) as (addresses, _):
        cases = study["CASES"]
        for repeat in range(-10, 30):
            for slot in range(len(cases)):
                case = (slot + repeat) % len(cases)
                batch, page = cases[case]
                topic = f"scan-b{batch}"
                peers = ("apache", "rf1") if (repeat + case) % 2 == 0 else ("rf1", "apache")
                for peer in peers:
                    result = scan(addresses[peer], topic, study["COUNT"], page)
                    if result["batch_sha256"] != expected[peer][topic]:
                        raise ValueError(f"wire bytes differ from stopped log for {peer} {topic}")
                    rows.append(dict(result, repeat=repeat, server=peer, batch=batch, page=page))
    result = {"disk_sha256": expected, "client_cpu": args.client_cpu, "broker_cpu": args.broker_cpu, "scans": rows}
    (work / "wire.json.gz").write_bytes(gzip.compress((json.dumps(result, indent=2) + "\n").encode(), mtime=0))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    for arg in ("kafka", "operator", "results", "output"):
        parser.add_argument(arg, type=Path)
    parser.add_argument("--broker-cpu", required=True, type=int)
    parser.add_argument("--client-cpu", required=True, type=int)
    args = parser.parse_args()
    if not __debug__ or args.broker_cpu == args.client_cpu:
        parser.error("enable assertions and use separate CPUs")
    run(args)
