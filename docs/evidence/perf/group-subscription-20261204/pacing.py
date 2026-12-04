"""Record cooperative poll durations and the unchanged group timer test on two CPUs."""

import argparse
import hashlib
import json
from pathlib import Path
import subprocess

TEST = "protocol::group::tests::grouping_many_owned_partitions_does_not_hold_the_caller"


def run(args):
    work = args.output.resolve()
    work.mkdir(parents=True, exist_ok=False)
    units = {"before": args.before_unit.resolve(), "candidate": args.candidate_unit.resolve()}
    probes = {
        p: {k: Path(getattr(args, f"{p}_{k}")).resolve() for k in ("debug", "release")} for p in units
    }
    paths = {f"{p}-unit": v for p, v in units.items()}
    for p in units:
        for profile, base in probes[p].items():
            for name in ("first_poll", "group_timer") if profile == "debug" else ("first_poll",):
                paths[f"{p}-{profile}-{name}"] = base / name
    manifest = {}
    for key, path in paths.items():
        with path.open("rb") as stream:
            manifest[key] = hashlib.file_digest(stream, "sha256").hexdigest()
    (work / "identity.json").write_text(json.dumps(manifest, indent=2) + "\n")
    rows = []
    for phase, cpu in enumerate(args.cpus):
        peers = list(units) if phase == 0 else list(reversed(units))
        for peer in peers:
            for profile in ("debug", "release"):
                for name in ("first_poll", "group_timer") if profile == "debug" else ("first_poll",):
                    key = f"{peer}-{profile}-{name}"
                    with (work / f"{phase}-{key}.tsv").open("w") as f:
                        subprocess.run(
                            ["taskset", "-c", str(cpu), paths[key]], stdout=f, check=True, timeout=180
                        )
        for repeat in range(12):
            for peer in peers if repeat % 2 == 0 else list(reversed(peers)):
                result = subprocess.run(
                    ["taskset", "-c", str(cpu), units[peer], TEST, "--exact", "--test-threads=1"],
                    capture_output=True,
                    text=True,
                    timeout=30,
                )
                if "running 1 test" not in result.stdout:
                    raise ValueError("unknown group timer test")
                rows.append(
                    dict(
                        phase=phase,
                        cpu=cpu,
                        repeat=repeat,
                        peer=peer,
                        status=result.returncode,
                        result=next(
                            (s.strip() for s in result.stdout.splitlines() if "held the caller for" in s),
                            None,
                        ),
                    )
                )
                if result.returncode and not rows[-1]["result"]:
                    raise RuntimeError(result.stdout + result.stderr)
    (work / "unit-trials.json").write_text(json.dumps(rows, indent=2) + "\n")


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    for peer in ("before", "candidate"):
        for key in ("unit", "debug", "release"):
            p.add_argument(f"--{peer}-{key}", type=Path, required=True)
    p.add_argument("--cpus", nargs=2, type=int, required=True)
    p.add_argument("--output", type=Path, required=True)
    a = p.parse_args()
    if len(set(a.cpus)) != 2:
        p.error("choose two distinct CPU placements")
    run(a)
