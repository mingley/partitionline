"""Generate independent, byte-exact ConsumerProtocolSubscription v3 fixtures."""

from pathlib import Path
import argparse
import hashlib
import json
import struct

# Name, incoming order, owned topic/partition pairs, topics, calls per scheduled trial.
CASES = (
    ("small", "ordered", 16, 2, 32),
    ("one-topic", "ordered", 65_536, 1, 1),
    ("reverse", "reverse", 65_536, 64, 1),
    ("grouped", "ordered", 65_536, 64, 1),
    ("shuffled", "shuffle", 65_536, 64, 1),
    ("duplicates", "duplicates", 32_768, 32, 1),
    ("wide", "shuffle", 32_768, 32_768, 1),
)


def string(text):
    data = text.encode("utf-8")
    return struct.pack(">h", len(data)) + data


def generate(out):
    out.mkdir(parents=True, exist_ok=False)
    receipts = {}
    for name, shape, count, topics, calls in CASES:
        names = [f"g{i:05}" for i in range(topics)]
        width = (count + topics - 1) // topics
        # All input permutations cover the entire power-of-two range. The oracle
        # constructs the canonical Kafka fields directly, independently of either sort.
        data = bytearray(struct.pack(">hi", 3, topics))
        for topic in names:
            data.extend(string(topic))
        data.extend(struct.pack(">ii", -1, topics))
        for index, topic in enumerate(names):
            parts = min(width, count - index * width)
            data.extend(string(topic))
            data.extend(struct.pack(">i", parts))
            for part in range(parts):
                data.extend(struct.pack(">i", part // 2 if shape == "duplicates" else part))
        data.extend(struct.pack(">i", 7) + string("rack-a"))
        (out / (name + ".bin")).write_bytes(data)
        receipts[name] = dict(bytes=len(data), sha256=hashlib.sha256(data).hexdigest())
    (out / "cases.tsv").write_text("".join("\t".join(map(str, row)) + "\n" for row in CASES))
    (out / "receipts.json").write_text(json.dumps(receipts, indent=2, sort_keys=True) + "\n")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("output", type=Path)
    generate(parser.parse_args().output)
