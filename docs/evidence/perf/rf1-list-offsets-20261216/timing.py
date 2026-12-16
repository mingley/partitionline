"""Warm single-connection ListOffsets v3 latency under a fixed arrival schedule."""
from contextlib import ExitStack
import csv
import gzip
import os
from pathlib import Path
import socket
from struct import pack
import subprocess
import sys
from time import perf_counter_ns as clock

PEERS = ["before", "default", "kafka", "apache"]
RATES = [4000, 10000, 20000, 40000]
ROUNDS, CALLS = 24, 100
TOPIC = "offset-probe"
NAME = pack(">h", len(TOPIC)) + TOPIC.encode()


def frame(body):
    return pack(">i", len(body)) + body


# Ordinary consumer, read uncommitted, partition zero, latest offset.
REQUEST = frame(pack(">hhihiBi", 2, 3, 77, -1, -1, 0, 1) + NAME + pack(">iiq", 1, 0, -1))
EXPECTED = frame(pack(">iii", 77, 0, 1) + NAME + pack(">iihqq", 1, 0, 0, -1, 6))


def block(sock, rate, count):
    observed = []
    epoch = clock()
    for i in range(count):
        due = i * (1_000_000_000 // rate)
        while (start := clock() - epoch) < due:
            pass
        sock.sendall(REQUEST)
        data = sock.recv(len(EXPECTED))
        while len(data) < len(EXPECTED):
            rest = sock.recv(len(EXPECTED) - len(data))
            if not rest:
                raise EOFError("incomplete response")
            data += rest
        end = clock() - epoch
        if data != EXPECTED:
            raise ValueError(data.hex())
        observed.append((i, due, start, end))
    return observed


def schedule():
    for n in range(ROUNDS):
        a = n % len(RATES)
        for j, rate in enumerate(RATES[a:] + RATES[:a]):
            b = (2 * n + j) % len(PEERS)
            for label in PEERS[b:] + PEERS[:b]:
                yield n, rate, label


def run(driver, cores, client, before, after, strict):
    from verify import broker

    rows = []
    targets = [Path(p).resolve() for p in (before, after, strict)] + [None]
    os.sched_setaffinity(0, cores)
    with ExitStack() as stack:
        sockets = {}
        for label, target in zip(PEERS, targets):
            addr = stack.enter_context(broker(label, target))
            for cmd, *args in [("create",), ("write", "3", "2"), ("offsets", "6")]:
                subprocess.run([client, cmd, addr, TOPIC, *args], check=True, timeout=40,
                               stdout=subprocess.DEVNULL)
            sock = stack.enter_context(socket.create_connection(
                ("127.0.0.1", int(addr.split(":")[1])), timeout=5))
            sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
            sockets[label] = sock

        os.sched_setaffinity(0, {driver})
        for _ in range(4):
            for sock in sockets.values():
                block(sock, 10000, 1000)
        for n, rate, label in schedule():
            sample = block(sockets[label], rate, CALLS)
            rows.extend((n, rate, label, *row) for row in sample)

    with gzip.open(f"cpu-{driver}.csv.gz", "wt", newline="") as f:
        writer = csv.writer(f)
        writer.writerow(("block", "rate", "peer", "i", "due_ns", "start_ns", "end_ns"))
        writer.writerows(rows)
    print(driver, len(rows), "timed responses verified")


if __name__ == "__main__":
    run(int(sys.argv[1]), set(map(int, sys.argv[2].split(","))), *sys.argv[3:])
