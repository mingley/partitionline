"""Count records per stored Kafka v2 batch in stopped plaintext benchmark data."""

import argparse
import collections
import json
import struct
from pathlib import Path


def count_batches(data, counts):
    at = 0
    while at < len(data):
        size, = struct.unpack_from(">i", data, at + 8)
        end = at + 12 + size
        assert size >= 49 and end <= len(data) and data[at + 16] == 2
        records, = struct.unpack_from(">i", data, at + 57)
        assert records > 0
        counts[records] += 1
        at = end


def report(rf1, apache, prefix):
    result = {"rf1": {}, "apache": {}}
    for path in sorted((rf1 / "partitions").glob("*.journal")):
        raw = memoryview(path.read_bytes())
        assert raw[:8] == b"PLJRNL01"
        at = 24
        counts = collections.Counter()
        while at < len(raw):
            assert raw[at:at + 8] == b"PLENTRY1"
            size, = struct.unpack_from(">I", raw, at + 8)
            at += 32
            assert at + size <= len(raw)
            count_batches(raw[at:at + size], counts)
            at += size
        result["rf1"][path.name] = dict(sorted(counts.items()))
    for partition in sorted(apache.glob(prefix + "*")):
        counts = collections.Counter()
        for segment in sorted(partition.glob("*.log")):
            count_batches(segment.read_bytes(), counts)
        assert counts
        result["apache"][partition.name] = dict(sorted(counts.items()))
    assert result["rf1"] and result["apache"]
    return result


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("layout validation requires assertions")
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("rf1", type=Path)
    parser.add_argument("apache", type=Path)
    parser.add_argument("prefix")
    args = parser.parse_args()
    print(json.dumps(report(args.rf1, args.apache, args.prefix), indent=2))
