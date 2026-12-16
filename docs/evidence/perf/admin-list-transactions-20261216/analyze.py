"""Recompute paired intervals from the complete schedule, with no client pooling."""
import gzip
import json
import sys
from pathlib import Path

import numpy as np
from run import MODES, ROLES, schedule, validate


def load(root, cpu):
    groups = {mode: {role: [] for role in ROLES} for mode in MODES}
    with gzip.open(root / f"cpu-{cpu}.jsonl.gz", "rt") as source:
        for line, key in zip(source, schedule(cpu), strict=True):
            phase, block, mode, role, times = json.loads(line)
            if (phase, block, mode, role) != key:
                raise ValueError("unexpected order, role, phase or block")
            validate(mode, times)
            if phase == "measure":
                groups[mode][role].append(times)
    return groups


def estimate(samples, indices):
    # Rows are independent resampling units. Never resample calls within a burst.
    n = samples.size
    ranks = [(q * n + 99) // 100 - 1 for q in (50, 95, 99)]
    point = np.partition(samples.ravel(), ranks)[ranks]
    boot = []
    for section in np.array_split(indices, 40):
        sample = samples[section].reshape(len(section), -1)
        sample.partition(ranks, axis=1)
        boot.append(sample[:, ranks])
    return point, np.vstack(boot)


def compare(batch, indices):
    estimates = {role: estimate(data, indices) for role, data in batch.items()}
    result = {"n": batch["after"].size}
    for i, percentile in enumerate(("p50", "p95", "p99")):
        raw = {role: int(point[i]) for role, (point, _) in estimates.items()}
        ratios = {}
        for role in ("before", "java", "repeat"):
            samples = estimates[role][1][:, i] / estimates["after"][1][:, i]
            lo, hi = np.quantile(samples, [.025, .975], method="inverted_cdf")
            ratios[role] = [round(x, 4) for x in (raw[role] / raw["after"], float(lo), float(hi))]
        result[percentile] = {"ns": raw, "peer_over_after": ratios}
    return result


def summarize(root, cpu):
    groups = load(root, cpu)
    indices = np.random.default_rng(12837 + cpu).integers(120, size=(4000, 120))
    result = {}
    for mode, group in groups.items():
        raw = {role: np.asarray(samples, dtype=np.int64) for role, samples in group.items()}
        warm = {role: x[:, 2:-1:2] + x[:, 3:-1:2] for role, x in raw.items()}
        result[mode] = {
            "setup_first": compare({role: x[:, 0] + x[:, 1] for role, x in raw.items()}, indices),
            "warm": compare(warm, indices),
            "close": compare({role: x[:, -1] for role, x in raw.items()}, indices),
            "warm_max_ns": {role: int(data.max()) for role, data in warm.items()},
        }
        interval = MODES[mode][1]
        if interval:
            result[mode]["over_interval"] = {
                role: int((data > interval).sum()) for role, data in warm.items()
            }
        else:
            # The 32 consecutive calls are serial diagnostic work, with no latency cap.
            result[mode]["serial_32_service_sum"] = compare(
                {role: x.sum(axis=1) for role, x in warm.items()}, indices)
    return result


if __name__ == "__main__":
    root = Path(sys.argv[1]) if len(sys.argv) > 1 else Path(__file__).resolve().parent
    print(json.dumps({cpu: summarize(root, cpu) for cpu in (0, 4)}, indent=2))
