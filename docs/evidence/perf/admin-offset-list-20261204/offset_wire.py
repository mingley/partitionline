"""Read exact offset metadata bytes using Apache's flexible OffsetFetch v7 schema."""

import socket, struct


def receive(sock, n):
    data = bytearray()
    while len(data) < n:
        chunk = sock.recv(n - len(data))
        if not chunk:
            raise EOFError("short frame")
        data.extend(chunk)
    return bytes(data)


def unsigned(n):
    buf = bytearray()
    while n > 127:
        buf.append((n & 127) | 128)
        n >>= 7
    buf.append(n)
    return bytes(buf)


def readback(address, group):
    client = b"pl-offset-wire"
    request = struct.pack(">hhih", 9, 7, 817, len(client)) + client + b"\0"
    group = group.encode()
    request += unsigned(len(group) + 1) + group + b"\0\0\0"
    host, port = address.split(":")
    with socket.create_connection((host, int(port)), timeout=10) as s:
        s.sendall(struct.pack(">i", len(request)) + request)
        length = struct.unpack(">i", receive(s, 4))[0]
        if not 0 < length <= 4_194_304:
            raise ValueError("unexpected response length")
        data = receive(s, length)
    pos = 0

    def take(n):
        nonlocal pos
        if n < 0 or n > len(data) - pos:
            raise ValueError("field outside response")
        out = data[pos : pos + n]
        pos += n
        return out

    def fixed(fmt):
        return struct.unpack(fmt, take(struct.calcsize(fmt)))[0]

    def var():
        n = 0
        for shift in range(0, 35, 7):
            b = take(1)[0]
            n |= (b & 127) << shift
            if b < 128:
                return n
        raise ValueError("invalid compact length")

    def tags():
        for _ in range(var()):
            var()
            take(var())

    assert fixed(">i") == 817
    tags()
    fixed(">i")
    rows = {}
    for _ in range(var() - 1):
        name = take(var() - 1).decode()
        for _ in range(var() - 1):
            p = fixed(">i")
            o = fixed(">q")
            ep = fixed(">i")
            length = var()
            metadata = take(length - 1) if length else None
            assert fixed(">h") == 0 and (name, p) not in rows
            tags()
            rows[(name, p)] = (o, ep, metadata)
        tags()
    assert fixed(">h") == 0
    tags()
    assert pos == len(data)
    return rows
