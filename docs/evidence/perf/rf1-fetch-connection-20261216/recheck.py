"""Validate process blocks, retained bytes and reported timing summaries."""
from pathlib import Path
import gzip
import json
import sys
import wire


def check(name):
    root = Path(name)
    with gzip.open(root / "rows.json.gz", "rt") as raw:
        data = json.load(raw)
    settings, hashes, rows = data["settings"], data["binaries"], data["rows"]
    assert hashes["before"] != hashes["candidate"] == hashes["copy"]
    assert {slot for slot in hashes} == set(wire.ORDER[0])
    topics = wire.histories()
    pages = [1 << 20, 65536] if settings["small_pages"] else [1 << 20]
    cases = [(i, size) for size in pages for i in range(len(topics))]
    counts = {}
    for n, pg in cases:
        stream, starts = topics[n][1]
        ends = [start for _, start in starts[1:]] + [len(stream)]
        pages_used = 1
        start = previous = 0
        for end in ends:
            if end - start > pg:
                start = previous
                pages_used += 1
            previous = end
        counts[n, pg] = pages_used
    cursor = 0
    for b in range(settings["blocks"]):
        for rep in range(-1, settings["rounds"]):
            for k in range(len(cases)):
                n, pg = cases[(k + rep + 1 + b) % len(cases)]
                for slot in wire.ORDER[(b + 2 * rep + k) % 6]:
                    row = rows[cursor]
                    cursor += 1
                    assert row[:6] == [b, rep, k, topics[n][0], slot, pg]
                    assert len(row[6]) == counts[n, pg]
                    assert all(isinstance(ns, int) and ns > 0 for ns in row[6])
    assert cursor == len(rows)
    assert wire.summary(rows) == json.loads((root / "summary.json").read_text())
    print(name, cursor, "scans,", cursor * 4500, "records, all controls passed")


if __name__ == "__main__":
    if not __debug__:
        raise ValueError("use normal Python, never -O")
    for name in sys.argv[1:] or ["C", "C-rep"]:
        check(name)
