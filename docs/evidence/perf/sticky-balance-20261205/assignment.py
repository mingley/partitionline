"""Compare fixed-point ownership with identical subscriptions, eligibility, member IDs and input order."""

import argparse
from collections import defaultdict
import json
from pathlib import Path
import struct
import subprocess

p = argparse.ArgumentParser(description=__doc__)
for n in ("formal", "kafka", "driver", "before", "after", "output"):
    p.add_argument("--" + n, required=True, type=lambda s: Path(s).resolve())
a = p.parse_args()


def str16(v):
    b = v.encode()
    return struct.pack(">h", len(b)) + b


def arr(x):
    return struct.pack(">i", len(x)) + b"".join(x)


def number(n):
    return struct.pack(">i", n)


def wire(topics, parts, generation, name):
    grouped = defaultdict(list)
    for t, p in sorted(parts):
        grouped[t].append(p)
    data = number(4) + number(generation) if name == "java" else number(-1)
    return (
        struct.pack(">h", 3)
        + arr([str16(t) for t in topics])
        + data
        + arr(
            [
                str16(t) + arr([number(i) for i in ps])
                for t, ps in sorted(grouped.items())
            ]
        )
        + number(generation)
        + struct.pack(">h", -1)
    )


def pairs(v):
    return ",".join(f"{t}:{p}" for t, p in sorted(v))


def invoke(peer, order, subs, state, generation):
    java = [
        "java",
        "-Xms16m",
        "-Xmx96m",
        "-XX:ActiveProcessorCount=1",
        "-cp",
        f"{a.driver}:{a.kafka}/libs/*",
        "StickyReplay",
    ]
    rust = [a.before if peer == "preceding-rust" else a.after]
    requests = {}
    for name in order:
        m = subs[name]
        data = wire(m["topics"], state[name], generation, name)
        java.extend([m["id"], data.hex()])
        rust.extend([m["id"], ",".join(m["topics"]), pairs(state[name])])
        requests[name] = data.hex()
    cmd = java if peer == "apache-4.4.0" else rust
    rows = subprocess.check_output(cmd, text=True, stderr=subprocess.PIPE, timeout=5)
    ids = {d["id"]: k for k, d in subs.items()}
    result = {}
    for l in rows.splitlines():
        member, owned = l.split("\t")
        ps = []
        if owned:
            for v in owned.split(","):
                t, p = v.rsplit(":", 1)
                assert t in subs[ids[member]]["topics"] and 0 <= int(p) < 4
                ps.append([t, int(p)])
        assert len(set(map(tuple, ps))) == len(ps)
        result[ids[member]] = sorted(ps)
    assert set(result) == {"java", "rust"} and not set(
        map(tuple, result["java"])
    ) & set(map(tuple, result["rust"]))
    return result, requests


observations = []
for index in range(8):
    o = json.loads((a.formal / f"study-{index}/observations.json").read_text())
    members = o["coordinator_snapshots"]["mixed"]
    initial = {name: sorted(m["assigned"]) for name, m in members.items()}
    for order in (("rust", "java"), ("java", "rust")):
        for name in ("preceding-rust", "current-rust", "apache-4.4.0"):
            current = initial
            steps = []
            for g in range(7, 13):
                following, requests = invoke(name, order, members, current, g)
                steps.append(
                    dict(
                        generation=g,
                        subscriptions=requests,
                        input=current,
                        returned=following,
                    )
                )
                if current == following:
                    break
                current = following
            else:
                raise AssertionError("ownership failed to settle in six assignor calls")
            assert sum(map(len, current.values())) == 8
            observations.append(
                dict(
                    history=index,
                    first=o["first_member"],
                    input_order=order,
                    implementation=name,
                    steps=steps,
                    final_rust_java=[len(current["rust"]), len(current["java"])],
                )
            )
a.output.write_text(json.dumps(observations, indent=2) + "\n")
for peer in ("preceding-rust", "current-rust", "apache-4.4.0"):
    current = [r for r in observations if r["implementation"] == peer]
    print(
        peer,
        len(current),
        sorted({tuple(r["final_rust_java"]) for r in current}),
        sorted({len(r["steps"]) for r in current}),
    )
