"""Compare actual Rust projection code across separate processes pinned to one CPU."""

import argparse, gzip, json, os, subprocess
from pathlib import Path

arg = argparse.ArgumentParser()
arg.add_argument("before", type=Path)
arg.add_argument("candidate", type=Path)
arg.add_argument("out", type=Path)
arg.add_argument("--cpu", type=int, default=4)
arg.add_argument("--phase", type=int, default=0)
arg.add_argument("--quick", action="store_true")
a = arg.parse_args()
cases = [
    ("cancel", "dense", 1500000, 64),
    ("index", "dense", 1500000, 16),
    ("full", "dense", 64, 64),
    ("full", "dense", 4096, 48),
    ("full", "dense", 65536, 32),
    ("full", "reverse", 65536, 32),
    ("full", "sparse", 65536, 32),
    ("full", "metadata", 250000, 24),
    ("full", "duplicates", 250000, 24),
    ("full", "topics", 32768, 24),
]
if a.quick:
    cases = [(m, l, n, 4) for m, l, n, _ in cases]
with gzip.open(a.out, "wt") as out:
    for rep in range(-2, max(c[3] for c in cases)):
        k = (rep * 3 + a.phase) % len(cases)
        for i, (mode, layout, n, repeats) in enumerate(cases[k:] + cases[:k]):
            if rep >= repeats:
                continue
            index = cases.index((mode, layout, n, repeats))
            order = (
                ("before", "candidate")
                if (rep + index + a.phase) % 2 == 0
                else ("candidate", "before")
            )
            for pos, client in enumerate(order):
                exe = (a.before if client == "before" else a.candidate).resolve()
                proc = subprocess.Popen(
                    ["taskset", "-c", str(a.cpu), exe, mode, layout, str(n), "1"],
                    stdout=subprocess.PIPE,
                    stderr=subprocess.PIPE,
                    text=True,
                )
                _, status, usage = os.wait4(proc.pid, 0)
                proc.returncode = os.waitstatus_to_exitcode(status)
                output, err = proc.stdout.read(), proc.stderr.read()
                proc.stdout.close()
                proc.stderr.close()
                if proc.returncode:
                    raise RuntimeError((exe, mode, layout, err))
                fields = output.split()
                if mode == "cancel":
                    assert fields[0] == "CANCEL"
                    polls, max_poll, selected, elapsed = map(int, fields[1:])
                    result = {
                        "polls": polls,
                        "max_poll_ns": max_poll,
                        "timer_selected_ns": selected,
                        "elapsed_ns": elapsed,
                        "cancel_drop_ns": elapsed - selected,
                    }
                else:
                    assert fields[0] == "COMPLETE"
                    rows, polls, max_poll, elapsed = map(int, fields[1:])
                    result = {
                        "unique_rows": rows,
                        "polls": polls,
                        "max_poll_ns": max_poll,
                        "elapsed_ns": elapsed,
                    }
                out.write(
                    json.dumps(
                        {
                            "phase": a.phase,
                            "round": rep,
                            "mode": mode,
                            "layout": layout,
                            "input_rows": n,
                            "client": client,
                            "position": pos,
                            "rss_kib": usage.ru_maxrss,
                            **result,
                        }
                    )
                    + "\n"
                )
        if rep % 8 == 0:
            print("round", rep, flush=True)
