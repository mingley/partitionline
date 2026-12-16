"""Verify CreateTopics result isolation through public Admin and wire v2-4."""
import json
from pathlib import Path
import struct
import subprocess
import sys
import tempfile

from probe import HERE, capture, request

PHASES = ("dry_run", "persist", "retry")
FILE = "siblings.json"


def replies(data):
    size, correlation, throttle, count = struct.unpack_from(">iiii", data)
    if (size, correlation, throttle, count) != (len(data) - 4, 77, 0, 2):
        raise ValueError("unexpected response header")
    pos = 16
    results = {}
    for _ in range(count):
        length, = struct.unpack_from(">h", data, pos)
        pos += 2
        name = data[pos:pos + length].decode()
        pos += length
        code, length = struct.unpack_from(">hh", data, pos)
        pos += 4
        if length < -1 or (code == 0 and length != -1) or name in results:
            raise ValueError("unexpected topic result")
        results[name] = code
        pos += max(0, length)
    if pos != len(data):
        raise ValueError("unexpected response length")
    return results


def check(saved, label):
    for i, phase in enumerate(PHASES):
        a, b = (37, 17) if label == "before" else (17, 36) if i == 2 else (37, 0)
        if saved["admin"][i] != dict(phase=phase, validate_only=i == 0, codes={"a.b": a, "a_b": b}):
            raise ValueError((label, phase, saved["admin"]))
        for version in (2, 3, 4):
            rows = [(f"v{version}.b", 0, 0), (f"v{version}_b", 1, 0)]
            sent, answer = saved[f"v{version}-{phase}"]
            if (sent != request(version, rows, i == 0).hex() or
                    replies(bytes.fromhex(answer)) != {rows[0][0]: a, rows[1][0]: b}):
                raise ValueError((label, version, phase, answer))
    if len(saved["admin"]) != 3 or len(saved) != 10:
        raise ValueError("unexpected results")


def collect(addr, client):
    rows = subprocess.check_output([client, addr], text=True, timeout=60).splitlines()
    result = {"admin": [json.loads(line) for line in rows]}
    for version in (2, 3, 4):
        topics = [(f"v{version}.b", 0, 0), (f"v{version}_b", 1, 0)]
        for phase in PHASES:
            data = request(version, topics, phase == "dry_run")
            result[f"v{version}-{phase}"] = [data.hex(), capture(addr, data).hex()]
    return result


if __name__ == "__main__":
    labels = ("before", "after", "apache")
    if len(sys.argv) == 1:
        records = json.loads((HERE / FILE).read_text())
    else:
        from verify import broker
        before, after, client = map(Path.resolve, map(Path, sys.argv[1:]))
        work = Path(tempfile.mkdtemp())
        print("Output", work, flush=True)
        records = {}
        for name, binary in zip(labels, (before, after, None)):
            with broker(work / name, binary) as address:
                records[name] = collect(address, client)
            (work / FILE).write_text(json.dumps(records, indent=2) + "\n")
    if set(records) != set(labels):
        raise ValueError("unexpected broker labels")
    for label in labels:
        check(records[label], label)
        print(label, "3 Admin calls and 9 wire results verified")
    for key in records["after"]:
        if not key.endswith("-retry") and records["after"][key] != records["apache"][key]:
            raise ValueError(("different validation or create response", key))
