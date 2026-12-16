"""Verify native Fetch event boundaries and report each placement separately."""
import gzip
import json
from pathlib import Path
import random
import runpy
from statistics import median
import sys

study = runpy.run_path(str(Path(__file__).with_name("native.py")))
COUNT = study["COUNT"]


def verify_events(row):
    events = row["fetch_events"]
    rf1 = row["broker"] == "rf1"
    # One in-flight data Fetch at a time. The library reports zero for
    # response correlation IDs, so require strict alternation on one broker.
    assert len(events) in (8, 10)
    assert len({e["broker"] for e in events}) == 1
    responses = [1048620, 1048634, 1048634, 431346] if rf1 else [1048646]*3 + [431354]
    assert [e["size"] for e in events[1:8:2]] == responses
    assert len({e["corr"] for e in events[::2]}) == len(events)//2
    last = -1
    for i, e in enumerate(events):
        assert e["api"] == 1 and e["version"] == (6 if rf1 else 16)
        assert last < e["ns"]
        last = e["ns"]
        if i < 8:
            assert e["err"] == 0 and e["ns"] < row["scan_ns"]
        if i % 2 == 0:
            assert e["kind"] == "send" and e["size"] == (90 if rf1 else 106)
            assert e["rtt_us"] == -1 and e["err"] == 0
        else:
            assert e["kind"] == "response" and e["corr"] == 0
            if i == 9:
                assert (e["err"], e["rtt_us"], e["size"]) == (-197, -1, 0)
            else:
                assert e["rtt_us"] >= 0
    row["exchange"] = sum(events[i+1]["ns"] - events[i]["ns"] for i in range(0, 8, 2))
    row["gaps"] = sum(events[i+1]["ns"] - events[i]["ns"] for i in (1, 3, 5))
    row["tail"] = row["scan_ns"] - events[7]["ns"]
    assert events[0]["ns"] + row["exchange"] + row["gaps"] + row["tail"] == row["scan_ns"]


def load(root):
    info = json.loads((root / "identity.json").read_text())
    cpus = (info.pop("broker_cpu"), info.pop("client_cpu"))
    assert cpus[0] != cpus[1] and info["layout"]["batch_sizes"] == {"1": COUNT}
    assert info["isolation"] == "read_committed" and info["page"] == study["PAGE"]
    assert info["seed"] == study["SEED"] and info["warmups"] == study["WARMUPS"]
    assert info["topic"] == study["TOPIC"] and info["layout"]["records"] == COUNT
    rows = []
    with gzip.open(root / "scans.jsonl.gz", "rt") as stream:
        for case in study["plan"]():
            row = json.loads(stream.readline())
            assert all(row[k] == value for k, value in case.items())
            assert row["outcome"] == "verified" and row["verified_scans"] == 1
            assert row["records"] == COUNT and row["poll_records"] == [row["cap"]] * (COUNT//row["cap"])
            assert len(row["poll_ns"]) == len(row["poll_records"]) and min(row["poll_ns"]) > 0
            assert 0 < row["assign_ns"] <= row["first_ns"] <= row["scan_ns"] < row["lifecycle_ns"]
            assert sum(row["poll_ns"]) <= row["scan_ns"]
            if row["reader"] == "traced":
                verify_events(row)
            else:
                assert "fetch_events" not in row
            if row["block"] >= 0:
                rows.append(row)
        assert not stream.readline()
    return cpus, info, rows


def summary(rows, cap, reader):
    groups = {}
    for name in study["BROKERS"]:
        group = [r for r in rows if r["cap"] == cap and r["broker"] == name and r["reader"] == reader]
        assert [r["block"] for r in group] == list(range(24))
        groups[name] = [r["scan_ns"] for r in group]
        fields = ["scan_ns", "first_ns"]
        extra = ""
        if reader == "traced":
            fields += ["exchange", "gaps", "tail"]
            extra = " destroy=" + str(sum(len(r["fetch_events"]) == 10 for r in group))
        values = " ".join(f"{k.removesuffix('_ns')}={median(r[k] for r in group)/1e6:.3f}" for k in fields)
        print(f"{cap:4} {reader} {name:6} {values} max={max(groups[name])/1e6:.3f}{extra}")

    def ratio(blocks):
        a, b = (median(times[i] for i in blocks) for times in (groups["apache"], groups["rf1"]))
        return a / b

    rng = random.Random(16218)
    draws = sorted(ratio(rng.choices(range(24), k=24)) for _ in range(5000))
    print(f"Apache/RF1 scan median {ratio(range(24)):.3f} [{draws[124]:.3f}, {draws[4874]:.3f}]")


if __name__ == "__main__":
    if not __debug__ or len(sys.argv) != 3:
        raise SystemExit("Use python3 -B native_report.py DIR1 DIR2 with assertions enabled")
    first, second = [load(Path(arg)) for arg in sys.argv[1:]]
    assert first[0] != second[0] and first[1] == second[1]
    for placement, _, data in (first, second):
        print("Broker and reader CPUs", placement, "medians in ms, 24 scans each")
        for cap in (256, 8192):
            for reader in study["CLIENTS"]:
                summary(data, cap, reader)
