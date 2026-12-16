"""Check the complete balanced run and compare clients and brokers separately."""
from collections import defaultdict
import json
from pathlib import Path
from random import Random
from statistics import median
import sys

from history import BATCHES, COUNT
from live import CLIENTS, LEVELS, POLL, SERVERS, plan


def check_storage(path):
    layout, receipts = (json.loads((path / f"{name}.json").read_text()) for name in ("layout", "receipts"))
    for item in layout, receipts:
        assert set(item) == set(SERVERS) and item["rf1"] == item["apache"]
        assert set(item["rf1"]) == set(BATCHES)
    for topic, size in BATCHES.items():
        log = layout["rf1"][topic]
        assert log["records"] == COUNT and log["records_per_batch"] == size
        assert log["batches"] == COUNT // size and len(bytes.fromhex(log["sha256"])) == 32
        assert receipts["rf1"][topic] == dict(records=COUNT, first_offset=0, last_offset=COUNT - 1,
                                               timestamp_ms=log["timestamp_ms"], records_per_batch=size)


def load(path, level):
    data = defaultdict(list)
    with (path / f"{level}.jsonl").open() as stream:
        for expected, line in zip(plan(), stream, strict=True):
            r = json.loads(line)
            assert tuple(r[k] for k in ("block", "topic", "position", "client", "server")) == expected
            assert r["outcome"] == "verified" and r["verified_scans"] == 1
            assert r["records"] == sum(r["poll_records"]) == COUNT
            assert 0 <= min(r["poll_records"]) <= max(r["poll_records"]) <= POLL
            assert len(r["poll_ns"]) == len(r["poll_records"]) and min(r["poll_ns"]) >= 0
            assert 0 <= r["assign_ns"] <= r["first_ns"] <= r["scan_ns"] <= r["lifecycle_ns"]
            if r["block"] >= 0:
                cell = data[r["topic"], r["server"], r["client"]]
                assert len(cell) == r["block"]
                cell.append(r)
    return data


def paired(reference, candidate, samples):
    # Equal record counts. Ratio of rates is the inverse ratio of cumulative times.
    old = [r["scan_ns"] for r in reference]
    new = [r["scan_ns"] for r in candidate]
    assert len(old) == len(new) == 24

    def ratio(ids):
        a, b = [old[i] for i in ids], [new[i] for i in ids]
        return sum(a) / sum(b), median(a) / median(b)

    point = ratio(range(24))
    bounds = [sorted(vals) for vals in zip(*(ratio(ids) for ids in samples))]
    return "  ".join(f"{x:.3f} [{ci[124]:.3f},{ci[4874]:.3f}]" for x, ci in zip(point, bounds))


def report(data, cpu, level, topic, samples):
    print(f"CPU {cpu - 1}/{cpu}  {level}  {topic}  24 serial scans per reader and broker")
    print("server client  records/s  scan p50/max ms  first p50/max ms  lifecycle p50/max ms")
    for server in SERVERS:
        for name in CLIENTS:
            cell = data[topic, server, name]
            rate = COUNT * len(cell) * 1e9 / sum(r["scan_ns"] for r in cell)
            row = [server, name, f"{rate:.0f}"]
            for metric in ("scan_ns", "first_ns", "lifecycle_ns"):
                times = [r[metric] / 1e6 for r in cell]
                row.append(f"{median(times):.3f}/{max(times):.3f}")
            print(*row)
    print("client: Rust after / reference rate, reference / Rust after median time [paired 95%]")
    for server in SERVERS:
        for name in ("before", "java", "librdkafka"):
            print(server, name, paired(data[topic, server, name], data[topic, server, "after"], samples))
    print("broker: RF1 / Apache rate, Apache / RF1 median time [paired 95%]")
    for name in CLIENTS:
        print(name, paired(data[topic, "apache", name], data[topic, "rf1", name], samples))


if __name__ == "__main__":
    if not __debug__:
        raise SystemExit("enable Python assertions")
    rng = Random(931210)
    draws = [rng.choices(range(24), k=24) for _ in range(5000)]
    for cpu in (4, 1):
        directory = Path(sys.argv[1]) / f"cpu{cpu}"
        check_storage(directory)
        for level in LEVELS:
            results = load(directory, level)
            for topic in BATCHES:
                if (cpu, level, topic) != (4, LEVELS[0], next(iter(BATCHES))):
                    print()
                report(results, cpu, level, topic, draws)
