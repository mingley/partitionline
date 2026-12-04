"""Time a broker restart through the first verified Fetch and full native consumer readback."""
import argparse
import contextlib
import hashlib
import json
import os
from pathlib import Path
import random
import re
import shutil
import socket
import struct
import sys
import tempfile
import time

from prepare import EVIDENCE, HISTORIES, broker, entries, free_ports, save, server
sys.path.insert(0, str(EVIDENCE / "capped-consumer-20261204"))
from wire import study
from compare import io_counts
from fetch_v6 import kafka_string, receive


def first_batch(path):
    data = next(entries(path))
    length, = struct.unpack_from(">i", data, 8)
    return bytes(data[:12 + length])


def first_fetch(address, expected, process):
    """Require the complete first Kafka batch and actual high watermark before declaring ready."""
    topic = kafka_string("catchup-b1")
    request = struct.pack(">hhi", 1, 6, 1) + kafka_string("restart")
    request += struct.pack(">iiiiBi", -1, 0, 1, len(expected), 0, 1) + topic
    request += struct.pack(">iiqqi", 1, 0, 0, -1, len(expected))
    frame = struct.pack(">i", len(request)) + request
    until = time.monotonic() + 45
    transient = {}
    host, port = address.split(":")
    while time.monotonic() < until:
        if process.poll() is not None:
            raise RuntimeError(f"server exited {process.returncode} during recovery")
        try:
            with socket.create_connection((host, int(port)), timeout=.25) as sock:
                sock.sendall(frame)
                size, = struct.unpack(">i", receive(sock, 4))
                if not 4 <= size <= 65536:
                    raise ValueError(f"invalid first Fetch frame length {size}")
                reply = receive(sock, size)
            prefix = struct.pack(">iii", 1, 0, 1) + topic + struct.pack(">ii", 1, 0)
            if reply[:len(prefix)] != prefix:
                raise ValueError("unexpected Fetch topic or partition")
            at = len(prefix)
            code, high, stable, low, aborted = struct.unpack_from(">hqqqi", reply, at)
            if code in (3, 5, 6, 7, 9):
                reason = f"Kafka error {code}"
            elif code:
                raise ValueError(f"unexpected first Fetch error {code}")
            else:
                at += struct.calcsize(">hqqqi")
                size, = struct.unpack_from(">i", reply, at)
                if ((high, stable, low) != (HISTORIES[1], HISTORIES[1], 0) or aborted not in (-1, 0)
                        or size != len(expected) or reply[at + 4:] != expected):
                    raise ValueError("first Fetch disagrees with verified batch or watermarks")
                return transient
        except (ConnectionError, TimeoutError, EOFError) as error:
            reason = type(error).__name__
        transient[reason] = transient.get(reason, 0) + 1
        time.sleep(.002)
    raise TimeoutError(f"no verified first Fetch in 45s: {transient}")


def run(args):
    out, source = args.output.resolve(), args.results.resolve()
    out.mkdir(parents=True, exist_ok=False)
    props = (source / "server.properties").read_text()
    apache_addr = re.search(r"^advertised.listeners=PLAINTEXT://(127\.0\.0\.1:\d+)$", props, re.M)[1]
    expected, = (first_batch(p) for p in (source / "rf1-data/partitions").glob("*.journal")
                 if struct.unpack_from(">i", first_batch(p), 57)[0] == 1)
    peers = {"rf1": args.operator.resolve()}
    if args.mode == "compare":
        peers["apache"] = args.kafka.resolve() / "bin/kafka-server-start.sh"
    if args.candidate:
        peers["candidate"] = args.candidate.resolve()
    os.environ.update(KAFKA_HEAP_OPTS="-Xms192m -Xmx256m", TOKIO_WORKER_THREADS="1")
    os.sched_setaffinity(0, {args.client_cpu})
    image = args.build.resolve() / "bin/librdkafka"
    hashes = {name: hashlib.sha256(p.read_bytes()).hexdigest() for name, p in peers.items()}
    hashes["native_consumer"] = hashlib.sha256(image.read_bytes()).hexdigest()
    hashes["first_batch"] = hashlib.sha256(expected).hexdigest()
    hashes["layout"] = hashlib.sha256((source / "layout.json").read_bytes()).hexdigest()
    save(out / "identity.json", dict(phase=args.phase, rounds=args.rounds, warmups=args.warmups,
         broker_cpu=args.broker_cpu, client_cpu=args.client_cpu, hashes=hashes, cpu_quota=Path("/sys/fs/cgroup/cpu.max").read_text().strip()))
    completed = 0
    with (out / "restarts.jsonl").open("x") as log:
        for repeat in range(-args.warmups, args.rounds):
            order = sorted(peers)
            random.Random(920 + 37 * args.phase + repeat // len(peers)).shuffle(order)
            first = (repeat + args.phase) % len(peers)
            for position, peer in enumerate(order[first:] + order[:first]):
                with tempfile.TemporaryDirectory(dir=out) as temp, contextlib.ExitStack() as stack:
                    work = Path(temp)
                    subprocess_log = out / f"{peer}-{repeat}.log"
                    if peer == "apache":
                        data = work / "apache-data"
                        shutil.copytree(source / "apache-data", data)
                        config = work / "server.properties"
                        config.write_text(re.sub(r"^log.dirs=.*$", f"log.dirs={data}", props, flags=re.M))
                        address = apache_addr
                        manager = server([peers[peer], config], subprocess_log, args.broker_cpu)
                    else:
                        data = work / "rf1-data"
                        shutil.copytree(source / "rf1-data", data)
                        address = f"127.0.0.1:{free_ports()[0]}"
                        manager = broker(peers[peer], data, address, args.broker_cpu, subprocess_log)
                    # Use the same resident native command, which stays idle until ready.
                    reader = study["Reader"](["taskset", "-c", str(args.client_cpu), image, address],
                                             out / f"{peer}-{repeat}-reader.log")
                    stack.callback(reader.log.close)
                    stack.callback(reader.stop, False)
                    start = time.monotonic_ns()
                    proc = stack.enter_context(manager)
                    transient = first_fetch(address, expected, proc)
                    ready = time.monotonic_ns() - start
                    counts = io_counts(proc)
                    ticks = study["process_ticks"](proc.pid)
                    scans = []
                    for batch, count in HISTORIES.items():
                        scan = study["scan"](reader, proc.pid, f"catchup-b{batch}", 1_048_576,
                                             count=count, limit=256, lifecycle_timeout=15)
                        if scan["outcome"] != "verified":
                            raise ValueError(f"{peer} failed post-recovery full read: {scan['outcome']}")
                        scans.append({k: scan[k] for k in ("records", "first_ns", "scan_ns", "lifecycle_ns")})
                    row = dict(peer=peer, repeat=repeat, phase=args.phase, position=position, ready_ns=ready,
                               verified_ns=time.monotonic_ns() - start, broker_io_at_ready=counts,
                               broker_cpu_ticks_at_ready=ticks, transient=transient, scans=scans)
                    log.write(json.dumps(row, separators=(",", ":")) + "\n")
                    log.flush()
                    completed += 1
        print(f"verified readiness and both full reads on {completed} starts", flush=True)


if __name__ == "__main__":
    arg = argparse.ArgumentParser(description=__doc__)
    for name in ("kafka", "operator", "build", "results", "output"):
        arg.add_argument("--" + name, type=Path, required=True)
    arg.add_argument("--candidate", type=Path)
    arg.add_argument("--mode", choices=("pin", "compare"), required=True)
    for name in ("phase", "broker-cpu", "client-cpu", "rounds", "warmups"):
        arg.add_argument("--" + name, type=int, required=True)
    args = arg.parse_args()
    if (not __debug__ or args.broker_cpu == args.client_cpu or not {args.broker_cpu, args.client_cpu} <= os.sched_getaffinity(0)
            or args.rounds < 1 or args.warmups < 0 or args.phase < 0 or (args.mode == "pin" and args.candidate)):
        arg.error("enable assertions, use two distinct available CPUs and supply valid phase counts")
    run(args)
