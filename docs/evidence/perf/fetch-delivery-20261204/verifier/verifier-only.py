"""Time the original Python checks using genuine messages retained from the six Java-written RF1 logs."""

from pathlib import Path
import ast, gzip, hashlib, inspect, json, os, runpy, shutil, statistics, sys, tempfile, time
from confluent_kafka import Consumer, libversion, version

repo = Path(os.environ.get("PARTITIONLINE_REPO", Path.cwd())).resolve()
w = Path(
    os.environ.get("PARTITIONLINE_RESULTS", repo / "target/fetch-phase-goal")
).resolve()
w.mkdir(parents=True, exist_ok=True)
e = repo / "docs/evidence/perf"
run = int(sys.argv[1])
source = e / "fixed-java-rf1-20261203/run.py"
readback = runpy.run_path(str(source))["readback"]
sys.path.insert(0, str(e / "rf1-fetch-readback-20261203"))
peers = runpy.run_path(str(e / "rf1-fetch-readback-20261203/compare.py"))
identity = Path(
    os.environ.get(
        "PARTITIONLINE_HISTORY_IDENTITY", e / "fetch-delivery-20261204/identity.json"
    )
)
ident = json.loads(identity.read_text())


def sha(p):
    return hashlib.sha256(p.read_bytes()).hexdigest()


operator = Path(
    os.environ.get(
        "PARTITIONLINE_OPERATOR",
        repo / "target/rf1-entry-goal/source-install/bin/operator",
    )
).resolve()
seed = Path(
    os.environ.get("PARTITIONLINE_SEED", repo / "target/rf1-entry-goal/fresh")
).resolve()
assert (
    __debug__
    and sha(source) == ident["verifier"]
    and sha(operator) == ident["operator"]
)
assert os.sched_getaffinity(0) == {ident["client_cpu"]}
os.environ["TOKIO_WORKER_THREADS"] = "1"
addr = "127.0.0.1:" + str(peers["free_ports"]()[0])
count = 4500
batches = {}
active = []


class Capture(Consumer):
    def consume(self, n, timeout):
        messages = super().consume(n, timeout=timeout)
        active.append(messages)
        return messages


topics = [f"fresh-rf1-{i}" for i in range(6)]
readback.__globals__["Consumer"] = Capture
with tempfile.TemporaryDirectory(prefix="pl-verifier-history-") as tmp:
    d = Path(tmp)
    shutil.copytree(seed / "candidate-data", d / "data")
    with peers["broker"](
        operator, d / "data", addr, ident["broker_cpu"], d / "broker.log"
    ) as p:
        peers["wait_ready"](addr, p)
        for topic in topics if run % 2 == 0 else reversed(topics):
            digest = peers["scan"](addr, topic, count, 1048576)["batch_sha256"]
            assert digest == ident["phases"][0]["digests"]["rf1"][topic]
            active = []
            result = readback(addr, topic, count)
            assert result["records"] == count and sum(map(len, active)) == count
            batches[topic] = active


class Replay:
    def __init__(self, cfg):
        self.parts = None

    def get_watermark_offsets(self, part, timeout):
        return (0, count)

    def assign(self, parts):
        self.parts = iter(batches[parts[0].topic])

    def consume(self, n, timeout):
        return next(self.parts)

    def close(self):
        pass


readback.__globals__["Consumer"] = Replay
tree = ast.parse(inspect.getsource(readback))
inner = next(
    n
    for n in ast.walk(tree)
    if isinstance(n, ast.For)
    and isinstance(n.target, ast.Name)
    and n.target.id == "message"
)
fn = ast.parse(
    "def checks_only(batches):\n    seen=0\n    for messages in batches:\n        pass\n    return seen\n"
)
fn.body[0].body[1].body = [inner]
scope = {}
exec(
    compile(ast.fix_missing_locations(fn), "<original byte and offset checks>", "exec"),
    scope,
)
checks_only = scope["checks_only"]
# Require both diagnostic paths to reject an out-of-order genuine record.
first = batches[topics[0]][0]
first[0], first[1] = first[1], first[0]
for call in (
    lambda: readback(addr, topics[0], count),
    lambda: checks_only(batches[topics[0]]),
):
    try:
        call()
    except AssertionError:
        pass
    else:
        raise RuntimeError("verifier accepted reordered records")
first[0], first[1] = first[1], first[0]
rows = []
for i in range(-12, 120):
    order = topics[:]
    if (run + i) % 2:
        order.reverse()
    n = (i + run) % 6
    for pos, topic in enumerate(order[n:] + order[:n]):
        for mode in (
            ("replay", "checks") if (run + i + pos) % 2 else ("checks", "replay")
        ):
            if mode == "replay":
                result = readback(addr, topic, count)
                duration, seen = result["scan_ns"], result["records"]
            else:
                start = time.monotonic_ns()
                seen = checks_only(batches[topic])
                duration = time.monotonic_ns() - start
            assert seen == count
            rows.append(
                {
                    "run": run,
                    "round": i,
                    "topic": topic,
                    "mode": mode,
                    "elapsed_ns": duration,
                }
            )
with gzip.open(w / f"verifier-only-{run}.jsonl.gz", "wt") as out:
    for row in rows:
        out.write(json.dumps(row) + "\n")
stats = {}
for m in ("replay", "checks"):
    xs = sorted(r["elapsed_ns"] for r in rows if r["mode"] == m and r["round"] >= 0)
    qs = statistics.quantiles(xs, n=100, method="inclusive")
    stats[m] = {
        "n": len(xs),
        "median_ns": statistics.median(xs),
        "p95_ns": qs[94],
        "p99_ns": qs[98],
        "min_ns": xs[0],
        "under_whole_goal_clock": sum(n < 4500 * 1e9 / 6598608 for n in xs),
    }
data = {
    "run": run,
    "python": sys.version,
    "binding": version(),
    "library": libversion()[0],
    "bucket_lengths": {k: [len(a) for a in v] for k, v in batches.items()},
    "verifier_sha256": sha(source),
    "stored_history_digests": ident["phases"][0]["digests"]["rf1"],
    "negative_controls": "both rejected",
    "settled_operator": sha(operator),
    "cpu": ident["client_cpu"],
    "stats": stats,
}
(w / f"verifier-only-{run}.json").write_text(json.dumps(data, indent=2) + "\n")
print(json.dumps(stats), flush=True)
