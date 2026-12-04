"""Reconstruct native consumer stalls and logged fetch queue transitions from raw captures."""

from collections import defaultdict
from decimal import Decimal
import gzip
import json
from statistics import median


def long_polls(row):
    events, offset = [], 0
    for duration, count in zip(row["poll_ns"], row["poll_records"], strict=True):
        if duration >= 800_000_000:
            events.append({"offset_before_poll": offset, "returned": count, "ms": round(duration / 1e6, 3)})
        offset += count
    if offset != row["records"]:
        raise ValueError("native reader count differs from its poll receipts")
    return events


def report(root, hashes, tails):
    primary_events, modes = [], defaultdict(list)
    event_rows = []
    sha = None
    for phase in (0, 1):
        for series in ("fixed", "repeat"):
            with gzip.open(root / f"{series}-{phase}/scans.jsonl.gz", "rt") as raw:
                for line in raw:
                    row = json.loads(line)
                    if row["repeat"] >= 0 and row["client"] == "native" and row["outcome"] == "verified":
                        for poll in long_polls(row):
                            primary_events.append(
                                {
                                    "series": series,
                                    **{k: row[k] for k in ("phase", "repeat", "peer", "page", "batch")},
                                    **poll,
                                }
                            )
        directory = root / f"queue-{phase}"
        identity = json.loads((directory / "probe.json").read_text())
        inputs = identity["inputs"]
        if not (
            inputs["original"] == hashes["native_consumer"]
            and inputs["layout"] == hashes["layout"]
            and inputs["operator"] == hashes["candidate"]
            and sha in (None, inputs["logged"])
        ):
            raise ValueError("queue diagnostic changed its inputs")
        sha = inputs["logged"]
        expected = {
            (repeat, peer, mode)
            for repeat in range(-2, identity["rounds"])
            for peer in ("rf1", "apache")
            for mode in ("plain", "logged", "logged_10ms")
        }
        logs = {
            (peer, mode): (directory / f"{peer}-{mode}.log").read_text().splitlines()
            for peer in ("rf1", "apache")
            for mode in ("logged", "logged_10ms")
        }
        with gzip.open(directory / "scans.jsonl.gz", "rt") as raw:
            for line in raw:
                row = json.loads(line)
                peer, mode, repeat = row["peer"], row["mode"], row["repeat"]
                expected.remove((repeat, peer, mode))
                if row["phase"] != phase or row["outcome"] != "verified" or row["records"] != 262_144:
                    raise ValueError("incorrect or incomplete diagnostic scan")
                polls = long_polls(row)
                if repeat < 0:
                    continue
                modes[peer, mode].append(row)
                if polls or row["queue_log"]:
                    recoveries = []
                    for threshold in row["queue_log"]:
                        log = logs[peer, mode]
                        index = log.index(threshold)
                        consumer = threshold.split("|")[3]
                        following = next(
                            (
                                item
                                for item in log[index + 1 :]
                                if item.split("|")[3:4] == [consumer] and item.endswith(" is fetchable")
                            ),
                            None,
                        )
                        if following:
                            interval = Decimal(following.split("|")[1]) - Decimal(threshold.split("|")[1])
                            recoveries.append(int(interval * 1000))
                        else:
                            recoveries.append(None)
                    event_rows.append(
                        dict(
                            phase=phase,
                            peer=peer,
                            mode=mode,
                            repeat=repeat,
                            slow_polls=polls,
                            threshold_logs=row["queue_log"],
                            next_fetchable_ms=recoveries,
                        )
                    )
        if expected:
            raise ValueError("missing queue diagnostic rounds")
    summary = {}
    for (peer, mode), rows in modes.items():
        summary.setdefault(peer, {})[mode] = {
            "verified": len(rows),
            "records_s": round(median(r["records"] * 1e9 / r["scan_ns"] for r in rows)),
            "scan_ms_p50_p95_p99": tails([r["scan_ns"] for r in rows]),
            "first_ms_p50_p95_p99": tails([r["first_ns"] for r in rows]),
            "threshold_scans": sum(bool(r["queue_log"]) for r in rows) if mode != "plain" else None,
            "scans_with_poll_at_least_800ms": sum(bool(long_polls(r)) for r in rows),
        }
    return {
        "logged_driver_sha256": sha,
        "primary_and_repeat_long_polls": primary_events,
        "diagnostic_events": event_rows,
        "diagnostic_scans": summary,
    }
