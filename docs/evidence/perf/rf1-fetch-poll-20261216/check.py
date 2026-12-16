"""Verify the saved Fetch controls without launching brokers."""
from collections import Counter
from itertools import product
import json
from pathlib import Path
import sys

if not __debug__:
    raise RuntimeError("run with assertions enabled")

path = Path(sys.argv[1]) if sys.argv[1:] else Path(__file__).with_name("poll.jsonl")
data = list(map(json.loads, path.read_text().splitlines()))
assert {r["server"] for r in data} == {"before", "after", "apache"}
assert len({r["client"] for r in data if r["phase"] == "start"}) == 1
for server in ("before", "after", "apache"):
    events = [r for r in data if r["server"] == server]
    assert Counter(r["phase"] for r in events) == dict(
        start=1, ready=1, empty=30, control=1, idle=3, append=1, fresh=1)
    cases = set(product(range(4, 7), (0, 1), (((0,), 0), ((1,), 0),
                                            ((0, 1), 0), ((1, 0), 0), ((0,), 1))))
    mixed, idle = [], []
    for r in events:
        if r["phase"] == "empty":
            keys = tuple(r["groups"]["alpha"])
            cases.remove((r["version"], r["isolation"], (keys, r["offset"])))
            expected = {}
            for key in keys:
                error = 3 if key else r["offset"]
                aborted = (r["isolation"] - 1 if not error else
                           -1 if server == "apache" and error == 1 else 0)
                expected[f"alpha/{key}"] = [error, -1 if error else 0, aborted, 0]
            assert r["rows"] == expected
            waits = 0 in keys and not r["offset"] and (server != "before" or len(keys) == 1)
            assert (r["ns"] >= 120_000_000) == waits
            if len(keys) == 2:
                mixed.append(r["ns"] / 1e6)
        elif r["phase"] == "idle":
            assert r["wait"] == 100 and r["ns"] >= 300_000_000
            assert (r["request_bytes"], r["response_bytes"]) == (94, 103)
            assert r["replies"] > 0
            idle.append(r["replies"])
        elif r["phase"] in ("append", "fresh"):
            early = r["phase"] == "append" and server == "before"
            if r["phase"] == "append":
                assert r["early"] == early and r["ns"] < 5_000_000_000
            assert r["rows"] == {
                "alpha/0": [0, 0, -1, 0] if early else [0, 1, -1, 198],
                "alpha/1": [3, -1, 0, 0],
                "bravo/0": [3, -1, 0, 0] if r["phase"] == "append" else [0, 0, -1, 0],
            }
    assert not cases and len(mixed) == 12
    print(f"{server} mixed range {min(mixed):.3f}–{max(mixed):.3f} ms, idle replies {idle}")
