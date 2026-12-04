from pathlib import Path
from collections import Counter
import gzip, json, os, statistics

w = Path(os.environ.get("PARTITIONLINE_RESULTS", "target/fetch-phase-goal"))
target_ns = 4500 * 1e9 / 6598608
modes = ("replay", "checks")
rows = []
env = []
for run in range(4):
    meta = json.loads((w / f"verifier-only-{run}.json").read_text())
    if not meta["negative_controls"] == "both rejected":
        raise ValueError("missing rejection of corrupted order")
    env.append(meta)
    with gzip.open(w / f"verifier-only-{run}.jsonl.gz", "rt") as fp:
        rows += [d for line in fp if (d := json.loads(line))["round"] >= 0]
assert len(rows) == 4 * 120 * 6 * 2
assert all(
    n == 120 for n in Counter((r["run"], r["topic"], r["mode"]) for r in rows).values()
)
assert len({s["verifier_sha256"] for s in env}) == 1
assert len({tuple(s["stored_history_digests"].values()) for s in env}) == 1
result = {
    "records_per_scan": 4500,
    "total_target_budget_ms": target_ns / 1e6,
    "measured_scans": len(rows),
    "warmup_scans": 4 * 12 * 6 * 2,
    "mode": {},
}
for mode in modes:
    xs = sorted(r["elapsed_ns"] for r in rows if r["mode"] == mode)
    q = statistics.quantiles(xs, n=100, method="inclusive")
    result["mode"][mode] = {
        "median_ms": statistics.median(xs) / 1e6,
        "p95_ms": q[94] / 1e6,
        "p99_ms": q[98] / 1e6,
        "min_ms": xs[0] / 1e6,
        "below_target_clock": sum(t < target_ns for t in xs),
        "attempts": len(xs),
        "run_medians_ms": [s["stats"][mode]["median_ns"] / 1e6 for s in env],
    }
(w / "verifier-only-summary.json").write_text(json.dumps(result, indent=2) + "\n")
print(json.dumps(result, indent=2))
