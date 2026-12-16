"""Exercise repeated topic blocks on three fresh, local RF1 brokers or replay saved frames."""
import gzip
import hashlib
import json
import os
from pathlib import Path
import socket
from struct import pack_into
import subprocess
import sys
from time import monotonic_ns, sleep

HERE = Path(__file__).resolve().parent
for study in ("rf1-fetch-poll-20261216", "rf1-create-topics-20261216", "rf1-discovery-20261216"):
    sys.path.insert(0, str(HERE.parent / study))

if len(sys.argv) == 1:
    os.environ.setdefault("K", str(HERE))  # Offline replay does not need a JVM.

import poll
import probe
from verify import CLIENTS, JAVA, broker


class Blocks(list):
    """Use the original Fetch encoder, preserving repeated topic names."""

    def items(self):
        return iter(self)


def setup(addr, sock):
    rows = [("alpha", 2, 0), ("bravo", 1, 0)]
    result = probe.capture(addr, probe.request(4, rows, False))
    assert result == probe.response(rows, None)
    topics = {"alpha": [0, 1], "bravo": [0]}
    for _ in range(100):
        sock.sendall(poll.request(6, topics, wait=0))
        ready = poll.decode(poll.receive(sock), 6, topics)
        if all(row == [0, 0, -1, 0] for row in ready.values()):
            return
        sleep(.05)
    raise TimeoutError(ready)


def drive(label, rows, addr=None, client=None, sock=None, frames=None):
    if sock:
        setup(addr, sock)
    n = 0
    mismatches = 0
    waits = []
    for phase in ("empty", "written", "limited"):
        if phase == "written" and sock:
            for name in ("alpha", "bravo"):
                log = subprocess.check_output([client, "write", addr, name, "1", "1"],
                                              text=True, timeout=40)
                assert log.splitlines()[1].split(",")[2] == "0"
        wait = 80 if phase == "empty" else 0
        for version in (4, 5, 6):
            for isolation in (0, 1):
                for a, b in ((0, 1), (1, 0), (0, 2), (2, 0)):
                    groups = Blocks([("alpha", [a]), ("bravo", [0]), ("alpha", [b])])
                    req = bytearray(poll.request(version, groups, wait=wait, isolation=isolation))
                    if phase == "limited":
                        # MaxBytes after the v1 header, replica, wait and minimum.
                        pack_into(">i", req, 26, 1)
                    if sock:
                        assert frames[n] == req.hex()
                        payload = bytes.fromhex(frames[n])
                        start = monotonic_ns()
                        sock.sendall(payload)
                        data = poll.receive(sock)
                        ns = monotonic_ns() - start
                        rows.append([req.hex(), data.hex(), ns])
                    encoded, reply, elapsed = rows[n]
                    assert req.hex() == encoded and elapsed > 0
                    actual = poll.decode(bytes.fromhex(reply), version,
                                         {"alpha": [a, b], "bravo": [0]})
                    expected = {}
                    delivered = False
                    for topic, (part,) in groups:
                        key = f"{topic}/{part}"
                        if part == 2:
                            expected[key] = [3, -1, 0, 0]
                        else:
                            high = int(phase != "empty" and part == 0)
                            size = 198 if high and (phase != "limited" or not delivered) else 0
                            expected[key] = [0, high, isolation - 1, size]
                            delivered |= bool(size)
                    mismatches += int(actual != expected)
                    if label == "before":
                        expected[f"alpha/{a}"] = expected[f"alpha/{b}"] = [42, -1, 0, 0]
                        if phase != "empty":
                            expected["bravo/0"][-1] = 198
                    assert actual == expected, (n, label, phase, version, groups, actual, expected)
                    if wait:
                        waits.append(elapsed / 1e6)
                    n += 1
    assert n == len(rows) == 72 and mismatches == (72 if label == "before" else 0)
    print(f"{label}  {n} requests  {mismatches} differences  "
          f"empty range {min(waits):.3f}–{max(waits):.3f} ms")
    if label != "before":
        assert min(waits) >= 80


def digest(path):
    return hashlib.sha256(path.read_bytes()).hexdigest() if path else None


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("enable assertions")
    if len(sys.argv) == 1:
        with gzip.open(HERE / "frames.json.gz", "rt") as fh:
            saved = json.load(fh)
        for label in ("before", "after", "apache"):
            drive(label, saved[label]["rows"])
    else:
        before, after, writer = (Path(s).resolve(strict=True) for s in sys.argv[1:])
        assert digest(CLIENTS) == "9e4514622675f9b24c83373d0d5b35dd7a4dba34bad69762fe90a9e54cfb71de"
        subprocess.run(["java", "com.sun.tools.javac.Main", "-Xlint:all", "-Werror",
                        "-cp", CLIENTS, "-d", ".", HERE / "SplitFetch.java"], check=True)
        frames = subprocess.check_output([*JAVA, "SplitFetch"], text=True).splitlines()
        assert len(frames) == 72
        saved = {"writer": digest(writer), "java_client": digest(CLIENTS)}
        for label, binary in (("before", before), ("after", after), ("apache", None)):
            saved[label] = {"sha256": digest(binary), "rows": []}
            with broker(label, binary) as addr:
                with socket.create_connection(("127.0.0.1", int(addr.split(":")[1])), 8) as sock:
                    sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
                    drive(label, saved[label]["rows"], addr, writer, sock, frames)
        with gzip.open("frames.json.gz", "xt") as out:
            json.dump(saved, out, separators=(",", ":"))
