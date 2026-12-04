"""Join traced RPCs to serial, already-verified public calls using the monotonic clock."""

import collections
import gzip
import json
import sys
from pathlib import Path

trace = Path(sys.argv[1])


def lines(path):
    opener = gzip.open if path.suffix == ".gz" else open
    with opener(path, "rt") as src:
        return [json.loads(line) for line in src]


events = sorted(
    (
        event
        for path in [trace, *map(Path, sys.argv[3:])]
        for event in lines(path)
        if event["kind"] == "reply"
    ),
    key=lambda event: event["request_ns"],
)
calls = [c for c in lines(Path(sys.argv[2])) if c["round"] >= 0]
results = collections.defaultdict(collections.Counter)
for c in calls:
    if c["status"] != "verified":
        raise ValueError("incomplete diagnostic call")
    expected_id = "adminclient-" if c["client"] == "java" else "partitionline"
    replies = [
        e
        for e in events
        if e["client_id"].startswith(expected_id)
        and c["call_start_ns"] <= e["request_ns"] <= e["reply_ns"] <= c["call_end_ns"]
    ]
    pattern = " ".join(f"{e['key']}v{e['version']}" for e in replies)
    if sum(e["key"] == 9 for e in replies) != 1:
        raise ValueError("cannot isolate a unique OffsetFetch")
    results[c["client"]][pattern] += 1
print(json.dumps(dict(results), indent=2, sort_keys=True))
