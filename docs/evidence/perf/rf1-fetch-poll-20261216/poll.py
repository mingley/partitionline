"""Fetch v4–6 long-poll controls on fresh local RF1 and Kafka brokers."""
import hashlib
import json
from pathlib import Path
import select
import socket
from struct import calcsize, pack, unpack_from
import subprocess
import sys
from time import monotonic_ns, sleep

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "rf1-discovery-20261216"))
from verify import broker


def request(version, groups, offset=0, wait=120, isolation=0):
    data = pack(">hhihiiiiBi", 1, version, 99, -1, -1, wait, 1, 1048576, isolation, len(groups))
    for topic, keys in groups.items():
        data += pack(">h", len(topic)) + topic.encode() + pack(">i", len(keys))
        for key in keys:
            data += (pack(">iqqi", key, offset, -1, 1048576) if version >= 5 else
                     pack(">iqi", key, offset, 1048576))
    return pack(">i", len(data)) + data


def read_exact(sock, size):
    data = bytearray()
    while len(data) < size:
        chunk = sock.recv(size - len(data))
        if not chunk:
            raise EOFError((len(data), size))
        data.extend(chunk)
    return data


def receive(sock):
    size, = unpack_from(">i", read_exact(sock, 4))
    assert 12 <= size <= 1048576
    return read_exact(sock, size)


def decode(data, version, groups):
    correlation, delay, count = unpack_from(">iii", data)
    # Apache can split a topic across live and prefiltered result blocks.
    total = sum(map(len, groups.values()))
    assert (correlation, delay) == (99, 0) and len(groups) <= count <= total, data.hex()
    fmt = ">ihqqqii" if version >= 5 else ">ihqqii"
    pos = 12
    result = {}
    for _ in range(count):
        length, = unpack_from(">h", data, pos)
        pos += 2
        name = data[pos:pos + length].decode()
        pos += length
        parts, = unpack_from(">i", data, pos)
        pos += 4
        assert 0 < parts <= len(groups[name])
        for _ in range(parts):
            index, error, high, stable, *start, aborted, length = unpack_from(fmt, data, pos)
            pos += calcsize(fmt)
            key = f"{name}/{index}"
            assert key not in result and index in groups[name] and length >= 0
            assert aborted in (-1, 0)
            assert high == stable and start == ([] if version == 4 else [-1 if error else 0])
            if length:
                batch = data[pos:pos + length]
                base, declared = unpack_from(">qi", batch)
                assert base == 0 and declared + 12 == length and batch[16] == 2
                assert unpack_from(">i", batch, 57) == (1,) and batch[-129:-1] == bytes(128)
            result[key] = [error, high, aborted, length]
            pos += length
    assert pos == len(data) and len(result) == total
    return result


def check(label, sock, phase, version, groups, expected, **params):
    payload = request(version, groups, **params)
    start = monotonic_ns()
    sock.sendall(payload)
    data = receive(sock)
    ns = monotonic_ns() - start
    result = decode(data, version, groups)
    assert {k: row[0] for k, row in result.items()} == expected, result
    for error, high, aborted, length in result.values():
        assert length == 0 and high == (-1 if error else 0)
        if error == 0:
            assert aborted == params.get("isolation", 0) - 1
        elif error == 3:
            assert aborted == 0
    emit(label, phase, ns=ns, version=version, groups=groups, rows=result, **params)
    delayed = 0 in expected.values() and not (label == "before" and 3 in expected.values())
    if delayed:
        assert ns >= 120_000_000
    else:
        assert ns < 120_000_000
    return data


def emit(label, phase, **results):
    print(json.dumps(dict(server=label, phase=phase, **results), separators=(",", ":")), flush=True)


def drive(label, addr, client):
    def admin(topic):
        subprocess.run([client, "create", addr, topic], check=True, timeout=40)

    admin("alpha")
    with socket.create_connection(("127.0.0.1", int(addr.split(":")[1])), timeout=8) as sock:
        sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        # A CreateTopics response can precede local leader readiness.
        pending = []
        for _ in range(100):
            sock.sendall(request(6, {"alpha": [0]}, wait=0))
            row = decode(receive(sock), 6, {"alpha": [0]})["alpha/0"]
            pending.append(row[0])
            if row == [0, 0, -1, 0]:
                break
            assert row[0] in (3, 6), row
            sleep(.05)
        else:
            raise TimeoutError(pending)
        emit(label, "ready", codes=pending)
        for version in (6, 5, 4):
            for isolation in (0, 1):
                for keys, offset in [([0], 0), ([1], 0), ([0, 1], 0), ([1, 0], 0), ([0], 1)]:
                    codes = {f"alpha/{i}": 3 if i else offset for i in keys}
                    check(label, sock, "empty", version, {"alpha": keys}, codes,
                          isolation=isolation, offset=offset)
        groups = {"alpha": [0, 1]}
        frame = request(6, groups, wait=100)
        sample = check(label, sock, "control", 6, groups, {"alpha/0": 0, "alpha/1": 3})
        for trial in range(3):
            start = monotonic_ns()
            replies = 0
            while monotonic_ns() - start < 300_000_000:
                sock.sendall(frame)
                assert receive(sock) == sample
                replies += 1
            emit(label, "idle", trial=trial, ns=monotonic_ns() - start, replies=replies,
                 wait=100, response_bytes=len(sample) + 4, request_bytes=len(frame))

        groups = {"bravo": [0], "alpha": [0, 1]}
        start = monotonic_ns()
        sock.sendall(request(6, groups, wait=5000))
        early = bool(select.select([sock], [], [], .1)[0])
        if early:
            data = receive(sock)
            elapsed = monotonic_ns() - start
        admin("bravo")
        created = monotonic_ns() - start
        with subprocess.Popen([client, "write", addr, "alpha", "1", "1"],
                              stdout=subprocess.PIPE, text=True) as writer:
            if not early:
                data = receive(sock)
                elapsed = monotonic_ns() - start
            out, _ = writer.communicate(timeout=40)
            assert writer.returncode == 0 and out.splitlines()[1].split(",")[2] == "0"
        result = decode(data, 6, groups)
        emit(label, "append", ns=elapsed, created_ns=created, early=early, rows=result,
             response=data.hex())
        assert early == (label == "before")
        assert result["bravo/0"] == result["alpha/1"] == [3, -1, 0, 0]
        assert result["alpha/0"][:3] == [0, int(not early), -1]
        assert bool(result["alpha/0"][-1]) == (not early)
        assert elapsed < 5_000_000_000
        sock.sendall(request(6, groups, wait=0))
        fresh = decode(receive(sock), 6, groups)
        assert fresh["bravo/0"] == [0, 0, -1, 0] and fresh["alpha/1"] == [3, -1, 0, 0]
        assert fresh["alpha/0"][:3] == [0, 1, -1] and fresh["alpha/0"][-1] > 0
        emit(label, "fresh", rows=fresh)
        subprocess.run([client, "offsets", addr, "alpha", "1"], check=True,
                       stdout=subprocess.PIPE, timeout=40)


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("run with assertions enabled")
    before, after, client = (Path(arg).resolve(strict=True) for arg in sys.argv[1:])
    for label, binary in [("before", before), ("after", after), ("apache", None)]:
        emit(label, "start", sha256=hashlib.sha256(binary.read_bytes()).hexdigest() if binary else None,
             client=hashlib.sha256(client.read_bytes()).hexdigest())
        with broker(label, binary) as addr:
            drive(label, addr, client)
