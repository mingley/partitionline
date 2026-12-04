"""Match successful socket syscalls to verified Fetch v6 requests in a sampled release binary."""

from collections import Counter, defaultdict
import json
from statistics import median
import struct


def matched(directory, rows):
    data = (directory / "socket-samples.bin").read_bytes()
    magic, used = struct.unpack_from("=QQ", data)
    if magic != 0x504C534F434B3031 or used >= 16384:
        raise ValueError("invalid or truncated socket samples")
    events = [struct.unpack_from("=QQqii", data, 16 + 32 * i) for i in range(used)]
    total = 0
    timings = {}
    for row in rows:
        selected = sorted(e for e in events if row["first_mono_ns"] <= e[0] < row["last_mono_ns"])
        reads = [e for e in selected if e[4] == 1]
        writes = [e for e in selected if e[4] == 2]
        if (
            not reads
            or not writes
            or len({e[3] for e in selected}) != 1
            or sum(e[2] for e in reads) != len(row["topic"]) + 69
            or sum(e[2] for e in writes) != row["wire_response_bytes"]
            or writes[0][0] < reads[-1][1]
        ):
            raise ValueError("socket samples do not account for the request and response")
        total += len(selected)
        if row["repeat"] >= 0:
            timings[row["topic"], row["repeat"]] = {
                "read_to_first_write": writes[0][0] - reads[-1][1],
                "write_calls": sum(e[1] - e[0] for e in writes),
                "first_to_last_write": writes[-1][1] - writes[0][0],
                "positive_writes": len(writes),
            }
    outside = [e for e in events if e[0] < rows[0]["first_mono_ns"] or e[0] >= rows[-1]["last_mono_ns"]]
    if total + len(outside) != len(events) or any(e[2] != 1 or e[4] != 1 for e in outside):
        raise ValueError("unexpected socket activity outside the measured requests")
    return timings


def report(w, identity, hashes, captures, tails):
    groups = defaultdict(lambda: defaultdict(list))
    write_counts = defaultdict(Counter)
    blocks = defaultdict(list)
    samplers = set()
    for phase in range(2):
        for block in range(4):
            stage_times = {}
            for peer in ("before", "candidate"):
                wire = {}
                for mode in ("plain", "sampled"):
                    p = w / "stages" / f"{phase}-{block}-{peer}-{mode}"
                    rows = captures(p, identity, hashes[peer], 8)
                    wire[mode] = {(r["topic"], r["repeat"]): r["fetch_ns"][0] for r in rows}
                    groups[peer][mode + "_rpc"].extend(wire[mode].values())
                    if mode == "sampled":
                        cap = json.loads((p / "observations.json").read_text())
                        samplers.add(cap["sampler"])
                        stage_times[peer] = matched(p, cap["rows"])
                        for sample in stage_times[peer].values():
                            write_counts[peer][sample["positive_writes"]] += 1
                            for name in ("read_to_first_write", "write_calls", "first_to_last_write"):
                                groups[peer][name].append(sample[name])
                overhead = median(wire["sampled"][key] / t for key, t in wire["plain"].items())
                blocks[peer + "_sampled_over_plain"].append(overhead)
            blocks["before_over_candidate_read_to_first_write"].append(
                median(
                    v["read_to_first_write"] / stage_times["candidate"][k]["read_to_first_write"]
                    for k, v in stage_times["before"].items()
                )
            )
    if len(samplers) != 1 or None in samplers:
        raise ValueError("socket sampler changed during the comparison")
    return {
        "sampler_sha256": samplers.pop(),
        "times_ms_p50_p95_p99": {
            peer: {k: tails(v) for k, v in modes.items()} for peer, modes in groups.items()
        },
        "verified_rpc_per_mode": len(groups["before"]["sampled_rpc"]),
        "successful_response_write_counts": write_counts,
        "block_median_ratios": {
            k: {"median": round(median(v), 4), "all": [round(x, 4) for x in v]} for k, v in blocks.items()
        },
    }
