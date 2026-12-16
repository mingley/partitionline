"""Compare raw CreateTopics frames on owned, fresh, single-broker processes."""
from pathlib import Path
from struct import pack
import json
import socket
import sys

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent / "rf1-discovery-20261216"))


def request(version, rows, validate):
    body = pack(">hhihi", 19, version, 77, -1, len(rows))
    for name, count, assignments in rows:
        body += string(name) + pack(">ihi", count, -1 if assignments else 1, assignments)
        for partition in range(assignments):
            body += pack(">iii", partition, 1, 7)
        body += pack(">i", 0)
    return frame(body + pack(">i?", 30000, validate))


def string(name):
    raw = name.encode("ascii")
    return pack(">h", len(raw)) + raw


def frame(body):
    return pack(">i", len(body)) + body


RECORDS = "Unable to perform excessively large batch operation."
PARTITIONS = "Excessively large number of partitions per request."


def response(rows, policy):
    result = []
    seen = set()
    for name, count, _ in rows:
        if policy:
            error = pack(">h", 44) + string(policy)
        elif count > 10000:  # Old RF1 rejected individual large topics as local budget errors.
            error = pack(">h", 89) + string("Local catalog resource budget exceeded.")
        elif name == "__cluster_metadata":
            error = pack(">h", 42) + string("Creation of internal topic __cluster_metadata is prohibited.")
        elif sum(r[0] == name for r in rows) > 1:
            if name in seen:
                continue
            seen.add(name)
            error = pack(">h", 42) + string("Duplicate topic name.")
        else:
            error = pack(">hh", 0, -1)
        result.append(string(name) + error)
    return frame(pack(">iii", 77, 0, len(result)) + b"".join(result))


def cases(label):
    for version in range(2, 5):
        def pair(a, b, assignments=0):
            return [("a" + str(version), a, 0), ("b" + str(version), b, assignments)]

        for suffix, rows, policy in [
            ("exact", pair(6000, 3998), None),
            ("records-over", pair(6000, 3999), RECORDS),
            ("partitions-exact", pair(6000, 4000), RECORDS),
            ("partitions-over", pair(6000, 4001), PARTITIONS),
            ("assigned-exact", pair(9996, -1, 2), None),
            ("assigned-records-over", pair(9998, -1, 2), RECORDS),
            ("assigned-partitions-over", pair(9999, -1, 2), PARTITIONS),
        ]:
            yield version, suffix, rows, True, policy
        if version == 4:
            yield version, "default-exact", pair(9997, -1), True, None
            yield version, "default-records-over", pair(9999, -1), True, RECORDS
            yield version, "default-partitions-over", pair(10000, -1), True, PARTITIONS
            filtered = [("bravo", 1, 0)] * 2 + [("__cluster_metadata", 1, 0)]
            for count, policy in [(9999, None), (10000, RECORDS), (10001, PARTITIONS)]:
                yield version, f"filtered-{count}", [("alpha", count, 0), *filtered], True, policy
        if label != "before":
            # Validation must already have rejected both requests before trying writes.
            yield version, "create-records-over", pair(6000, 3999), False, RECORDS
            yield version, "create-partitions-over", pair(6000, 4001), False, PARTITIONS
            yield version, "reuse-names", pair(1, 1), False, None


def capture(addr, payload):
    with socket.create_connection(("127.0.0.1", int(addr.split(":")[1])), timeout=35) as conn:
        conn.sendall(payload)
        with conn.makefile("rb") as reply:
            header = reply.read(4)
            size = int.from_bytes(header, "big")
            if len(header) != 4 or not 12 <= size <= 4096:
                raise ValueError(header)
            return header + reply.read(size)


def check(label, addr=None):
    path = Path(label + ".json") if addr else HERE / (label + ".json")
    records = {} if addr else json.loads(path.read_text())
    for version, suffix, rows, validate, policy in cases(label):
        key = f"v{version}-{suffix}"
        payload = request(version, rows, validate)
        expected = response(rows, policy if label != "before" else None)
        if addr:
            actual = capture(addr, payload)
            records[key] = [payload.hex(), actual.hex()]
            path.write_text(json.dumps(records, indent=2) + "\n")
        if records[key] != [payload.hex(), expected.hex()]:
            raise AssertionError((label, key, bytes.fromhex(records[key][1]), expected))
    if len(records) != len(list(cases(label))):
        raise AssertionError("unexpected extra frames")
    print(label, len(records), "checked", flush=True)
    return records


if __name__ == "__main__":
    if len(sys.argv) == 1:
        check("before")
        if check("apache") != check("after"):
            raise AssertionError("different wire bytes")
    else:
        from verify import broker
        for label, binary in [("before", Path(sys.argv[1]).resolve()), ("after", Path(sys.argv[2]).resolve()),
                              ("apache", None)]:
            with broker(label, binary) as address:
                check(label, address)
