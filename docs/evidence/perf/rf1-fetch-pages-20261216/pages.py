"""Compare identical committed Fetch v6 pages on four private servers. Run from repo root."""
import argparse
from contextlib import ExitStack
import gzip
import itertools
import json
import os
from pathlib import Path
import random
import runpy
import socket
from struct import pack, unpack_from
from time import monotonic_ns

PERF = Path("docs/evidence/perf")
STUDY = runpy.run_path(str(PERF / "consumer-drain-20261204/measure.py"))
OPERATOR = runpy.run_path(str(PERF / "fetch-framing-20261216/broker/run.py"))["operator"]
WIRE = runpy.run_path(str(PERF / "rf1-fetch-readback-20261203/fetch_v6.py"))
PAGE = 1 << 20
BROKERS = ("before", "candidate", "copy", "apache")
REPEATS = 4
WARM_BLOCKS = 2
SEED = 38107


def pages(root, topic, count):
    """Precompute requests and exact expected responses from the verified stopped log."""
    files = sorted((root / "apache-data" / (topic + "-0")).glob("*.log"))
    data = b"".join(path.read_bytes() for path in files)
    name = WIRE["kafka_string"](topic)
    pos = correlation = 0
    while pos < len(data):
        start = pos
        offset, = unpack_from(">q", data, start)
        limit = min(start + PAGE, len(data))
        while pos < limit:
            size = 12 + unpack_from(">i", data, pos + 8)[0]
            if pos + size > limit:
                break
            pos += size
        assert pos > start
        correlation += 1
        body = pack(">hhi", 1, 6, correlation) + WIRE["kafka_string"]("scan")
        body += pack(">iiiiBi", -1, 10, 1, PAGE, 1, 1) + name + pack(">iiqqi", 1, 0, offset, -1, PAGE)
        header = pack(">iii", correlation, 0, 1) + name + pack(">iihqqqi", 1, 0, 0, count, count, 0, 0)
        # A legacy Kafka response can include a prefix of the following batch.
        # Verify that prefix too, then ask again from the first incomplete offset.
        full = header + pack(">i", pos - start) + data[start:pos]
        partial = header + pack(">i", limit - start) + data[start:limit] if limit > pos else None
        yield offset, pack(">i", len(body)) + body, full, partial


def scan(address, broker, topic, frames):
    host, port = address.split(":")
    fetch_ns, extra = [], []
    with socket.create_connection((host, int(port)), timeout=5) as sock:
        sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        for offset, request, full, partial in frames:
            start = monotonic_ns()
            sock.sendall(request)
            length, = unpack_from(">i", WIRE["receive"](sock, 4))
            if not 0 < length <= PAGE + 256:
                raise ValueError((broker, topic, offset, length))
            reply = WIRE["receive"](sock, length)
            fetch_ns.append(monotonic_ns() - start)
            if reply != full and not (broker == "apache" and reply == partial):
                raise ValueError((broker, topic, offset, length, reply[:72].hex(), full[:72].hex()))
            extra.append(length - len(full))
    return dict(fetch_ns=fetch_ns, scan_ns=sum(fetch_ns), partial_bytes=sum(extra), partial_per_page=extra)


def run(args):
    layout = json.loads((args.results / "layout.json").read_text())
    assert json.loads(json.dumps(STUDY["single"]["verify_stopped"](args.results))) == layout
    assert "log.retention.ms=-1" in (args.results / "server.properties").read_text().splitlines()
    frames = {topic: list(pages(args.results, topic, spec["records"]))
              for topic, spec in layout["apache"].items()}
    orders = list(itertools.permutations(BROKERS))
    random.Random(SEED).shuffle(orders)
    binaries = {"before": args.operator, "candidate": args.candidate, "copy": args.candidate,
                "apache": args.kafka / "libs/kafka_2.13-4.4.0.jar"}
    info = dict(sha256={name: STUDY["sha"](path) for name, path in binaries.items()},
                layout=layout, offsets={k: [f[0] for f in v] for k, v in frames.items()},
                broker_cpu=args.broker_cpu, client_cpu=args.client_cpu, blocks=args.blocks,
                repeats=REPEATS, warm_blocks=WARM_BLOCKS, page_bytes=PAGE, order_seed=SEED,
                version=6, isolation="read_committed", wait_ms=10, min_bytes=1,
                quota=Path("/sys/fs/cgroup/cpu.max").read_text().strip())
    with ExitStack() as stack:
        addresses, _ = stack.enter_context(STUDY["serve_copies"](args))
        addresses["before"] = addresses.pop("rf1")
        for name in ("candidate", "copy"):
            addresses[name] = stack.enter_context(OPERATOR(
                args.candidate, args.output / name, args.results / "rf1-data", args.broker_cpu, False))
        (args.output / "identity.json").write_text(json.dumps(info, indent=2) + "\n")
        log = stack.enter_context(gzip.open(args.output / "scans.jsonl.gz", "xt"))
        for block in range(-WARM_BLOCKS, args.blocks):
            order = orders[block % len(orders)]
            for repeat in range(REPEATS):
                topics = sorted(frames, reverse=bool((block + repeat) % 2))
                for topic in topics:
                    for position, name in enumerate(order[repeat:] + order[:repeat]):
                        result = scan(addresses[name], name, topic, frames[topic])
                        row = dict(block=block, repeat=repeat, position=position, broker=name,
                                   topic=topic, records=layout["apache"][topic]["records"], **result)
                        print(json.dumps(row, separators=(",", ":")), file=log)
            log.flush()
            print("completed block", block, flush=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    for flag in ("results", "output", "operator", "candidate", "kafka"):
        parser.add_argument("--" + flag, type=lambda s: Path(s).resolve(), required=True)
    for flag in ("broker-cpu", "client-cpu"):
        parser.add_argument("--" + flag, type=int, required=True)
    parser.add_argument("--blocks", type=int, default=24)
    args = parser.parse_args()
    cpus = {args.broker_cpu, args.client_cpu}
    if not __debug__ or args.blocks < 1 or len(cpus) != 2 or not cpus <= os.sched_getaffinity(0):
        parser.error("enable assertions and supply distinct available CPUs and at least one block")
    run(args)
