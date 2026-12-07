"""Time complete public classic cooperative-sticky assignment and check every returned partition."""

import argparse, contextlib, hashlib, json, select, subprocess
from pathlib import Path

CASES = {
    "one": (16, 1, 8192),
    "steady": (16, 8, 1024),
    "cold": (16, 8, 1024),
    "restricted": (2, 2, 4096),
    "singleton": (1, 8, 1024),
}


def check(case, vector):
    members, topics, per = CASES[case]
    if len(vector) != topics * per:
        raise ValueError("wrong assignment size")
    owners = {chr(ord("A") + i) for i in range(members)}
    if set(vector) - owners - {"-"}:
        raise ValueError("unrecognized owner")
    if case == "cold":
        counts = [vector.count(c) for c in owners]
        if "-" in vector or max(counts) - min(counts) > 1:
            raise ValueError("incomplete or unbalanced cold assignment")
    else:
        expected = "".join(
            chr(ord("A") + (int(t == 0) if case == "restricted" else (p + t) % members))
            for t in range(topics)
            for p in range(per)
        )
        if any(c not in ("-", want) for c, want in zip(vector, expected)):
            raise ValueError("transferred without prior revocation")
        if case != "restricted" and "-" in vector:
            raise ValueError("revoked an already balanced uniform assignment")
    return vector.count("-")


def line(proc):
    if not select.select([proc.stdout], [], [], 25)[0]:
        raise TimeoutError("assignment driver did not respond")
    v = proc.stdout.readline()
    if not v:
        raise ValueError(f"assignment driver exited {proc.poll()}")
    return v.rstrip("\r\n")


def run(a):
    a.out.mkdir(parents=True, exist_ok=False)
    commands = {"before": [str(a.before.resolve())]}
    if a.after:
        commands.update(
            after=[str(a.after.resolve())],
            copy=[str(a.after.resolve())],
            java=[
                "java",
                "-Xms96m",
                "-Xmx192m",
                "-XX:ActiveProcessorCount=1",
                "-cp",
                f"{a.driver.resolve()}:{a.kafka.resolve()}/libs/*",
                "AssignmentBench",
            ],
        )
    rows = []
    vectors = {}
    checked = set()
    names = list(commands)
    with contextlib.ExitStack() as stack:
        clients = {}
        for name, cmd in commands.items():
            log = stack.enter_context((a.out / (name + ".log")).open("w"))
            proc = subprocess.Popen(
                ["taskset", "-c", str(a.cpu), *cmd],
                stdin=subprocess.PIPE,
                stdout=subprocess.PIPE,
                stderr=log,
                text=True,
            )
            stack.callback(proc.wait)
            stack.callback(lambda p=proc: p.kill() if p.poll() is None else None)
            stack.callback(proc.stdout.close)
            stack.callback(proc.stdin.close)
            if line(proc) != "READY":
                raise ValueError("missing ready response")
            clients[name] = proc
        cases = list(CASES)
        for r in range(a.warm + a.rounds):
            order = (
                names[(r + a.phase) % len(names) :]
                + names[: (r + a.phase) % len(names)]
            )
            if ((r // len(names)) + a.phase) % 2:
                order.reverse()
            for j in range(len(cases)):
                case = cases[(j + r + a.phase) % len(cases)]
                for name in order:
                    proc = clients[name]
                    proc.stdin.write(case + "\n")
                    proc.stdin.flush()
                    ns, vec = line(proc).split("\t")
                    h = hashlib.sha256(vec.encode()).hexdigest()
                    if (case, h) not in checked:
                        short = check(case, vec)
                        vectors[h] = {"vector": vec, "omitted": short}
                        checked.add((case, h))
                    rows.append(
                        {
                            "round": r - a.warm,
                            "case": case,
                            "peer": name,
                            "ns": int(ns),
                            "vector": h,
                        }
                    )
    (a.out / "timings.json").write_text(
        json.dumps(
            dict(cpu=a.cpu, phase=a.phase, rounds=a.rounds, warm=a.warm, rows=rows),
            separators=(",", ":"),
        )
        + "\n"
    )
    (a.out / "vectors.json").write_text(
        json.dumps(vectors, separators=(",", ":")) + "\n"
    )


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    for n in ("before", "after", "driver", "kafka", "out"):
        p.add_argument("--" + n, type=Path, required=n in ("before", "out"))
    for n in ("cpu", "phase", "warm", "rounds"):
        p.add_argument("--" + n, type=int, required=True)
    a = p.parse_args()
    if a.after and (not a.kafka or not a.driver):
        p.error("comparison needs both Java paths")
    run(a)
