"""Count client TCP connect attempts to Kafka inside each verified public call."""

import argparse
from collections import Counter
import gzip
import json
from pathlib import Path
import re


def connection_events(trace, nodes):
    pattern = re.compile(r"\b(\d+)\.(\d{6}) connect\(.*?sin6?_port=htons\((\d+)\)")
    events = []
    for line in trace.read_text().splitlines():
        match = pattern.search(line)
        if match and int(match[3]) in nodes:
            when_ns = int(match[1]) * 1_000_000_000 + int(match[2]) * 1_000
            events.append((when_ns, nodes[int(match[3])]))
    return events


def summarize(calls, events):
    node_counts = Counter()
    call_counts = Counter()
    for row in calls:
        nodes = [
            node for when, node in events
            if row["wall_start_ns"] <= when <= row["wall_end_ns"]
        ]
        node_counts.update(nodes)
        call_counts[len(nodes)] += 1
    return {
        "verified_calls": len(calls),
        "connects_by_node": dict(node_counts),
        "connects_per_call": dict(sorted(call_counts.items())),
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("folder", type=Path)
    folder = parser.parse_args().folder
    placement = json.loads((folder / "secure-placement.json").read_text())
    nodes = {int(addr.rsplit(":", 1)[1]): node for node, addr in placement["brokers"].items()}
    with gzip.open(folder / "calls.jsonl.gz", "rt") as stream:
        rows = [json.loads(line) for line in stream]
    if not rows or any(row["status"] != "verified" for row in rows):
        raise ValueError("the TCP trace requires a verified result for every call")
    summary = {}
    for client in sorted({row["client"] for row in rows}):
        events = connection_events(folder / f"{client}-connect.log", nodes)
        calls = [row for row in rows if row["client"] == client]
        summary[client] = {
            "warm_before_pause": summarize([r for r in calls if r["round"] == 0], events),
            "first_round_after_pause": summarize([r for r in calls if r["round"] == 1], events),
            "later_rounds": summarize([r for r in calls if r["round"] >= 2], events),
        }
    print(json.dumps({"placement": placement, "summary": summary}, indent=2))


if __name__ == "__main__":
    main()
