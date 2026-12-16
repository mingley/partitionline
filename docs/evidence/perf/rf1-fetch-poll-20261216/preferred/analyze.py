"""Check the two snapshot modes, keeping each CPU and the overlap run separate."""
import csv
import json
from pathlib import Path
from statistics import median
import random
import sys


def stats(values):
    return [round(median(values), 4), round(max(values), 4)]


def paired(before, after):
    ratios = [a / b for a, b in zip(before, after)]
    rng = random.Random(912)
    boot = sorted(median(rng.choices(ratios, k=len(ratios))) for _ in range(4000))
    return [round(v, 4) for v in (boot[99], median(ratios), boot[3899])]


def analyze(path):
    with path.open() as stream:
        rows = list(csv.DictReader(stream))
    assert len(rows) == 56
    result = {}
    for mode in ("timer", "fixed"):
        entries = [r for r in rows if r["mode"] == mode]
        assert len(entries) == 28
        for i, row in enumerate(entries):
            assert int(row["pair"]) == i // 2
            assert row["build"] == ("before", "after")[(i // 2 + i) % 2]
            assert int(row["total_ns"]) >= int(row["wake_ns"]) >= int(row["max_poll_ns"]) > 0
            assert int(row["polls"]) > 0
            if mode == "fixed":
                assert int(row["polls"]) == 64
        samples = {}
        for name in ("before", "after"):
            timed = [r for r in entries if r["build"] == name and int(r["pair"]) >= 2]
            assert len(timed) == 12 and len({r["item_bytes"] for r in timed}) == 1
            samples[name] = {
                "item_bytes": [int(r["item_bytes"]) for r in timed],
                "polls": [int(r["polls"]) for r in timed],
                "max_poll_ms": [int(r["max_poll_ns"]) / 1e6 for r in timed],
                "wake_ms": [int(r["wake_ns"]) / 1e6 for r in timed],
                "cleanup_ms": [(int(r["total_ns"]) - int(r["wake_ns"])) / 1e6 for r in timed],
                "total_ms": [int(r["total_ns"]) / 1e6 for r in timed],
            }
        result[mode] = {name: {field: stats(obs) for field, obs in record.items()}
                        for name, record in samples.items()}
        result[mode]["paired_before_over_after"] = {
            field: paired(samples["before"][field], samples["after"][field])
            for field in ("wake_ms", "cleanup_ms", "total_ms")
        }
    return result


if not __debug__:
    raise RuntimeError("run with assertions enabled")
inputs = [Path(v) for v in sys.argv[1:]] or sorted(Path(__file__).parent.glob("*.csv"))
print(json.dumps({path.name: analyze(path) for path in inputs}, indent=2))
