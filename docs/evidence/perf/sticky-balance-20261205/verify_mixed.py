"""Check persisted wire assignments, transferred offsets and completeness across all eight histories."""

import argparse
import collections
import hashlib
import json
from pathlib import Path
import sys
from mixed import assigned

if not __debug__:
    raise SystemExit("run receipt checks with Python assertions enabled")
HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent / "group-subscription-20261204"))
from live import subscription


def check_receipt(obs, first):
    assert obs["initial_rust_generations"][0] < obs["initial_rust_generations"][1]
    snapshots = obs["coordinator_snapshots"]
    assert ("java_started_first" in snapshots) == (first == "java-first")
    for members in snapshots.values():
        for m in members.values():
            from_wire = assigned(bytes.fromhex(m["assignment_hex"]))
            assert from_wire == [tuple(k) for k in m["assigned"]]
            s = subscription(bytes.fromhex(m["subscription_hex"]))
            assert s["generation"] == m["generation"] and s["topics"] == m["topics"]
            assert [[t, ps] for t, ps in s["owned"]] == m["owned"] and s[
                "user_data"
            ] == m["user_data"]
    group_pairs = {(t, p) for t in ("owned-a", "owned-b") for p in range(4)}
    a_parts = {t for t in group_pairs if t[0] == "owned-a"}
    assert set(map(tuple, snapshots["initial"]["rust"]["assigned"])) == a_parts
    mixed = snapshots["mixed"]
    java = set(map(tuple, mixed["java"]["assigned"]))
    rust = set(map(tuple, mixed["rust"]["assigned"]))
    assert java and java <= a_parts and not java & rust and java | rust == group_pairs
    assert set(snapshots["returned"]) == {"rust"}
    assert set(map(tuple, snapshots["returned"]["rust"]["assigned"])) == group_pairs
    moved = {p for _, p in java}
    assert moved == set(obs["moved_partitions"])
    marker = {p: 6 if p in moved else 4 for p in range(4)}
    assert obs["return_markers"] == [f"MARK {p} {marker[p]}" for p in range(4)]
    expected = {(t, p): 1 + marker[p] if t == "owned-a" else 4 for t, p in group_pairs}
    final = {(t, p): n for t, p, n in obs["final_commits"]}
    assert final == expected and len(obs["final_commits"]) == 8
    expected_written = sorted(
        (t, p, n, None) for (t, p), size in final.items() for n in range(size)
    )
    assert sorted(map(tuple, obs["writes"])) == expected_written
    assert len(expected_written) == obs["verified_records"] == 36 + 2 * len(moved)
    return len(expected_written), len(final), len(moved)


def check(b, formal):
    runs = b["runs"]
    assert len(runs) == len(b["cells"]) == 8
    assert all(
        v == 2 for v in collections.Counter(tuple(c) for c in b["cells"]).values()
    )
    records = commits = transfers = 0
    counts = collections.defaultdict(list)
    for index, (peer, first) in enumerate(b["cells"]):
        r = runs[index]
        assert (r["peer"], r["first"], r["status"]) == (peer, first, "passed")
        p = formal / f"study-{index}/observations.json"
        assert hashlib.sha256(p.read_bytes()).hexdigest() == r["receipt_sha256"]
        obs = json.loads(p.read_text())
        n, n_commits, n_moves = check_receipt(obs, first)
        assert r["commits"] == obs["final_commits"] and r["records"] == n
        records += n
        commits += n_commits
        transfers += n_moves
        counts[(peer, first)].append(n_moves)
    return dict(
        histories=len(runs),
        verified_records=records,
        final_offsets=commits,
        rust_to_java_and_back_partitions=transfers,
        by_cell=[
            dict(rust=key[0], first=key[1], counts=v)
            for key, v in sorted(counts.items())
        ],
    )


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--repo", type=Path, help="repository containing this verifier")
    parser.add_argument("--formal", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    if args.repo is not None and args.repo.resolve() != HERE.parents[3]:
        parser.error("--repo must contain this verifier")
    result = check(json.loads((args.formal / "summary.json").read_text()), args.formal)
    args.output.write_text(json.dumps(result, indent=2) + "\n")
    print(result)
