"""Recompute the assignment, member-transfer, planned-election and separate RF1 results."""

import argparse
import json
from pathlib import Path
import runpy
from statistics import median

from coordinator import wire_versions
from report import observations, quantile, report
from verify_mixed import check, check_receipt, subscription

HERE = Path(__file__).resolve().parent
CELLS = [
    (peer, first)
    for peer in ("before", "after")
    for first in ("rust-first", "java-first")
]


def read(path):
    return json.loads(path.read_text())


def direct(path):
    cases = read(path)
    expected = {
        (n, order, peer)
        for n in range(8)
        for order in ("java", "rust")
        for peer in ("preceding-rust", "current-rust", "apache-4.4.0")
    }
    counts = {}
    for case in cases:
        peer = case["implementation"]
        expected.remove((case["history"], case["input_order"][0], peer))
        last = None
        for step in case["steps"]:
            if last is not None:
                assert last == step["input"]
            last = step["returned"]
            prior = {
                tuple(tp): who for who, parts in step["input"].items() for tp in parts
            }
            seen = set()
            for who, parts in last.items():
                sub = subscription(bytes.fromhex(step["subscriptions"][who]))
                assert sub["generation"] == step["generation"]
                owned = {(topic, p) for topic, parts in sub["owned"] for p in parts}
                assert owned == set(map(tuple, step["input"][who]))
                for topic, partition in parts:
                    tp = (topic, partition)
                    assert topic in sub["topics"] and partition in range(4)
                    assert tp not in seen and prior.get(tp, who) == who
                    seen.add(tp)
        assert last == case["steps"][-1]["input"]
        split = [len(last["rust"]), len(last["java"])]
        assert (
            case["final_rust_java"]
            == split
            == ([6, 2] if peer == "preceding-rust" else [4, 4])
        )
        counts[peer] = counts.get(peer, 0) + 1
    assert not expected
    return counts


def election(directory, first):
    obs = read(directory / "observations.json")
    assert obs["status"] == "passed" and obs["replication_factor"] == 2
    records, offsets, moves = check_receipt(obs, first)
    before, after = (obs["coordinator_move"][k] for k in ("before", "after"))
    old, new = str(before["coordinator"]), str(after["coordinator"])
    assert {old, new} == {"1", "2"} and before["members"] == after["members"]
    for s in (before, after):
        assert s["coordinator"] == s["offsets_leader"] and s["isr"] == [1, 2]
        assert set(s["replicas"]) == {1, 2} and len(s["members"]) == 2
        assert set(s["data_isr"]) == {"owned-a", "owned-b"}
        assert all(
            set(parts) == {"0", "1", "2", "3"}
            and all(i == [1, 2] for i in parts.values())
            for parts in s["data_isr"].values()
        )
    snapshots = obs["coordinator_snapshots"]
    for who in ("rust", "java"):
        left, right = (snapshots[k][who] for k in ("mixed", "relocated"))
        assert left["id"] == right["id"] and left["assigned"] == right["assigned"]
    wire = wire_versions(directory, snapshots["relocated"])
    assert wire == obs["wire_versions"]
    for peer, listeners in (("rust", {old, new}), ("java", {new})):
        assert listeners <= {
            node for by_node in wire[peer]["8"].values() for node in by_node
        }
    versions = {
        who: {
            key: sorted(map(int, requests[key]))
            for key in ("8", "9", "10", "11", "12", "14")
        }
        for who, requests in wire.items()
    }
    return dict(
        coordinators=[int(old), int(new)],
        transferred_partitions=moves,
        final_offsets=offsets,
        verified_records=records,
        wire_versions=versions,
    )


def verify(raw):
    result = {"assignment": report(raw), "pilot_assignment": report(raw / "pilot")}
    result["fixed_points"] = direct(raw / "assignment.json")
    result["single_broker_groups"] = check(
        read(raw / "mixed/summary.json"), raw / "mixed"
    )
    result["planned_coordinator_moves"] = {
        f"{peer}-{first}": election(raw / "relocations" / f"{peer}-{first}", first)
        for peer, first in CELLS
    }
    control = read(raw / "negative/control.json")
    assert (
        control["status"] == "correctly_rejected"
        and "value differs" in control["rust_error"]
    )
    result["corrupted_return_marker"] = control["status"]
    acceptance = runpy.run_path(
        str(HERE.parent / "group-subscription-20261204/acceptance.py")
    )
    result["fixed_broker_readback"] = acceptance["broker"](raw)
    # The preceding client's restricted assignment was incomplete. Freeze a
    # valid starting point for future changes without dividing by that result.
    times = []
    for phase in (0, 1):
        _, samples = observations(raw / f"next-pin-{phase}", {"before"}, {})
        for (_, case, _), (ns, withheld) in samples.items():
            assert withheld == 0
            if case == "restricted":
                times.append(ns)
    assert len(times) == 80
    rate = round(8192e9 / median(times))
    result["future_restricted_pin"] = dict(
        complete_partitions_per_s=rate,
        target_partitions_per_s=69 * rate,
        calls=len(times),
        p99_ms=round(quantile(sorted(times), 0.99) / 1e6, 5),
    )
    return result


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("raw", type=Path)
    parser.add_argument("output", type=Path)
    args = parser.parse_args()
    args.output.write_text(json.dumps(verify(args.raw), indent=2) + "\n")
