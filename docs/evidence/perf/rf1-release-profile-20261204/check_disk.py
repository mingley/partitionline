"""Match every Java-written Fetch replay to the complete batches in the stopped logs."""
from collections import Counter
import hashlib
import json
from pathlib import Path
import struct
import sys


def rf1_histories(data_dir):
    digests = []
    for journal in sorted((data_dir / "partitions").glob("*.journal")):
        data = memoryview(journal.read_bytes())
        assert data[:8] == b"PLJRNL01"
        at = 24
        records = 0
        batches = hashlib.sha256()
        while at < len(data):
            assert data[at:at + 8] == b"PLENTRY1"
            length, offset, count = struct.unpack_from(">IQI", data, at + 8)
            assert offset == records and count > 0
            at += 32
            payload = data[at:at + length]
            assert len(payload) == length
            batches.update(payload)
            records += count
            at += length
        if records == 4500:
            digests.append(batches.hexdigest())
    return Counter(digests)


def check(work):
    rows = json.loads((work / "scans.json").read_text())
    expected = {"apache": {}, "rf1": {}}
    for row in rows:
        group = "apache" if row["peer"] == "apache" else "rf1"
        topic = row["topic"]
        for result in row["wire"].values():
            digest = result["batch_sha256"]
            assert digest == expected[group].setdefault(topic, digest)
    assert all(len(topics) == 4 for topics in expected.values())
    for group in ("seed", "base-data", "nodelay-data", "candidate-data"):
        assert rf1_histories(work / group) == Counter(expected["rf1"].values())
    for topic, digest in expected["apache"].items():
        segments = sorted((work / "apache-data" / (topic + "-0")).glob("*.log"))
        assert segments
        batches = hashlib.sha256()
        for segment in segments:
            batches.update(segment.read_bytes())
        assert batches.hexdigest() == digest
    return expected


if __name__ == "__main__":
    if not __debug__:
        raise SystemExit("the disk comparison requires Python assertions")
    print(json.dumps(check(Path(sys.argv[1])), indent=2))
