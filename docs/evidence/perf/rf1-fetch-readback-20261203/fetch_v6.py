"""Fixed Fetch v6 diagnostic for the single ordinary RF1 partition in this study."""

import hashlib
import socket
import struct
import time


def kafka_string(value):
    data = value.encode()
    return struct.pack(">h", len(data)) + data


def receive(sock, length):
    data = bytearray(length)
    view = memoryview(data)
    while view:
        n = sock.recv_into(view)
        if not n:
            raise EOFError("broker closed during Fetch")
        view = view[n:]
    return data


def scan(address, topic, count, page_bytes):
    """Time each full wire reply. Check the frame, HW, batch boundaries and digest afterward."""
    durations = []
    digest = hashlib.sha256()
    offset = 0
    total_bytes = 0
    partial_bytes = 0
    host, port = address.split(":")
    with socket.create_connection((host, int(port)), timeout=5) as sock:
        sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        while offset < count:
            correlation = len(durations) + 1
            header = struct.pack(">hhi", 1, 6, correlation) + kafka_string("scan")
            body = struct.pack(">iiiiBi", -1, 0, 1, page_bytes, 0, 1)
            body += kafka_string(topic) + struct.pack(">iiqqi", 1, 0, offset, -1, page_bytes)
            request = struct.pack(">i", len(header) + len(body)) + header + body
            start = time.monotonic_ns()
            sock.sendall(request)
            length, = struct.unpack(">i", receive(sock, 4))
            if not 0 < length <= 2 * 1024 * 1024:
                raise ValueError(f"unexpected response size {length}")
            reply = receive(sock, length)
            durations.append(time.monotonic_ns() - start)

            data = memoryview(reply)
            expected = struct.pack(">iii", correlation, 0, 1) + kafka_string(topic)
            assert data[:len(expected)] == expected
            at = len(expected)
            parts, partition, error, high, stable, low, aborted = struct.unpack_from(">iihqqqi", data, at)
            assert (parts, partition, error, high, stable, low) == (1, 0, 0, count, count, 0)
            assert aborted in (-1, 0)
            at += struct.calcsize(">iihqqqi")
            size, = struct.unpack_from(">i", data, at)
            at += 4
            assert len(reply) == at + size and size > 0
            first = at
            requested = offset
            while at < len(reply):
                # Apache can end a legacy Fetch page part-way through the next
                # batch. The next request starts at that batch's first offset.
                if len(reply) - at < 12:
                    break
                base, length = struct.unpack_from(">qi", data, at)
                assert base == offset and length >= 49
                if at + 12 + length > len(reply):
                    break
                assert data[at + 16] == 2
                delta, = struct.unpack_from(">i", data, at + 23)
                records, = struct.unpack_from(">i", data, at + 57)
                assert delta + 1 == records > 0
                offset += records
                at += 12 + length
            assert offset > requested
            digest.update(data[first:at])
            total_bytes += at - first
            partial_bytes += len(reply) - at
    assert offset == count
    return {"fetch_ns": durations, "record_bytes": total_bytes, "partial_bytes": partial_bytes,
            "batch_sha256": digest.hexdigest()}
