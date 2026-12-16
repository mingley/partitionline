"""Local operator Metadata v13, controls and interleaved one-record Produce v3."""
from contextlib import ExitStack
import csv
import itertools
from pathlib import Path
import socket
import struct
import subprocess
import sys
from time import monotonic_ns

from verify import broker

fixtures = Path(sys.argv[1]).resolve()
labels = ("old", "new", "control")
selectors = ("empty", "named", "all")
orders = list(itertools.permutations(range(3)))


def frame(body):
    return struct.pack(">i", len(body)) + body


def read(sock):
    size, = struct.unpack(">i", sock.recv(4, socket.MSG_WAITALL))
    assert 4 <= size < 65536
    body = sock.recv(size, socket.MSG_WAITALL)
    assert len(body) == size
    return body


def wire(stack, address):
    s = stack.enter_context(socket.create_connection(("127.0.0.1", int(address.split(":")[1]))))
    s.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
    return s


calls = []
for selector in selectors:
    raw = (fixtures / "metadata/4.3.1" / f"metadata-v13-{selector}.request.bin").read_bytes()
    if selector == "empty":
        raw = raw[:-3] + b"\x01\0\0"
    calls.append(frame(raw))
append = frame((fixtures / "produce/4.3.1/produce-v3-acks-1.request.bin").read_bytes())
ack = (fixtures / "produce/4.3.1/produce-v3-acks-1.response.bin").read_bytes()

with ExitStack() as stack:
    control, candidate, admin = [Path(p).resolve() for p in sys.argv[2:5]]
    peers = []
    for peer, binary in zip(labels, (control, candidate, control)):
        addr = stack.enter_context(broker(peer, binary))
        subprocess.run([admin, "create", addr, "alpha"], check=True, timeout=30)
        s = wire(stack, addr)
        p = wire(stack, addr)
        replies = []
        for k, req in zip(selectors, calls):
            s.sendall(req)
            reply = read(s)
            assert reply[:5] == b"\0\0\0\x07\0"
            assert (b"\x06alpha" in reply) == (k != "empty")
            replies.append(reply)
        assert replies[1] == replies[2]
        peers.append((s, p, replies))
        normalized = []
        for response in replies:
            host = response.index(b"127.0.0.1") + len("127.0.0.1")
            assert struct.unpack_from(">i", response, host)[0] == int(addr.split(":")[1])
            response = response[:host] + bytes(4) + response[host+4:]
            if b"\x06alpha" in response:
                start = response.index(b"\x06alpha") + 6
                response = response[:start] + bytes(16) + response[start+16:]
            normalized.append(response)
        if peer == "old":
            reference = normalized
        assert reference == normalized
    rows = []
    offsets = [0, 0, 0]
    for block in range(25):
        for i in range(20):
            for a in orders[(block + i) % 6]:
                for b in orders[(block + a + i) % 6]:
                    s, p, expected = peers[b]
                    for writing in (0, 1):
                        if writing:
                            p.sendall(append)
                        start = monotonic_ns()
                        s.sendall(calls[a])
                        body = read(s)
                        ns = monotonic_ns() - start
                        if body != expected[a]:
                            raise RuntimeError("metadata response changed")
                        if writing:
                            assert read(p) == ack[:25] + struct.pack(">q", offsets[b]) + ack[33:]
                            offsets[b] += 1
                        rows.append((block, i, labels[b], selectors[a], writing, ns))
    assert offsets == [1500] * 3
    with open("metadata.csv", "w") as f:
        writer = csv.writer(f)
        writer.writerow(["block", "i", "peer", "selector", "writing", "ns"])
        writer.writerows(rows)
    print(len(rows), "verified responses and Produce acks", offsets)
