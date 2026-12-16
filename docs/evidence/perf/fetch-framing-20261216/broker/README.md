# RF1 Fetch v6 and single-batch journal entries

All 14,623 entries in six Java-written histories contain exactly one batch. A
single-batch journal read can check the declared batch length directly before
using the same header checks as a multi-batch read. Journal header checks,
payload CRC32C, offset and count checks, scan budgets, cancellation and
recovery validation remain in place.

This local experiment compares two Partitionline RF1 operators. The baseline
is `9c5262d0c4a7176f41a9eb6111906a1923fd8b41`. The candidate adds only the
change in `partitionline-broker/src/records.rs`. An independent third process
uses the identical candidate executable. Rust 1.100.1 built both executables in
release mode with LTO disabled and one code generation unit. This shared
x86-64 Linux VM reported an AMD EPYC 9V74, five logical CPUs and a four-CPU
quota. The operators ran on CPU 3 with one Tokio worker per process. Python
3.12.14 ran on CPU 4. Other work shared the machine.

Each process opens a private copy of the stopped RF1 journals. Requests rotate
across the three processes, with all six startup orders represented twice in
12 blocks. Each process warms up twice on each of the six 4,500-record histories
and then serves 12 measured scans per history per block. A scan sends one
plaintext Fetch v6 for partition 0 at offset 0 with a 1 MiB page, read
uncommitted, one minimum byte and zero wait. The clock starts immediately
before sending the request and ends after reading the complete reply. The
reader checks the watermarks, lengths, contiguous batch offsets, record
counts, partial bytes and SHA-256 of the complete batch stream outside that
clock. All 5,184 measured short scans across the two runs passed. The earlier
69× target uses a different clock that includes consumer assignment and
per-record verification. This run has no live Apache or Java peer.

| Diagnostic, p50 / p95 / p99 in ms | Baseline | Candidate | Identical candidate |
| --- | --- | --- | --- |
| Plain wire round trip | 0.360 / 0.998 / 5.381 | 0.339 / 0.878 / 4.688 | 0.339 / 0.828 / 5.320 |
| Sampled wire round trip | 0.334 / 0.873 / 5.988 | 0.322 / 0.643 / 2.616 | 0.319 / 0.632 / 1.909 |
| Sampled request read to first response write | 0.219 / 0.546 / 3.653 | 0.218 / 0.466 / 2.210 | 0.213 / 0.412 / 1.449 |

Each cell contains 864 measured requests. The paired ratio divides the
baseline median by each candidate median within a process block and reports
the median of those 12 ratios. The plain run gave 1.061× and 1.054×, both
faster in 10 of 12 blocks. A 10,000-draw bootstrap of the process blocks
gave descriptive 95% intervals of 1.033–1.093 and 1.012–1.079. The sampled
repeat gave 1.033× (0.994–1.054) and 1.032× (1.017–1.067). For the
request-read to first-write interval the ratios were 1.013× (0.955–1.052)
and 1.034× (1.017–1.063). Earlier whole-process rotations were less stable,
with a 1.030× plain ratio and 0.999× in the identical candidate slot.
The first plain attempt with whole-process rotations had 2.639 ms candidate
p99 against 0.574 ms baseline. Process scheduling and tails warrant a repeat
on independent hardware.

The fixed-history control used 49,152 single-record batches and 4,096 batches
of 64 records, at both 64 KiB and 1 MiB. It totals the wire times of each
scan's individual pages. All 216 measured scans passed. Six process blocks
and three repetitions per process gave wide intervals that all included
a tie. At 64 KiB with batched records, p99 rose from 14.013 to 19.450 ms
and 31.965 ms in the two candidate slots. The results do not establish a
general improvement in throughput or tails.

## Recompute the timings

Use the repository root as the working directory. Set `E` to the directory
containing this report, `run.py`, `rows.tar.gz` and `summary.json`.

```bash
E=docs/evidence/perf/fetch-framing-20261216/broker
W=$(mktemp -d)
tar -xzf "$E/rows.tar.gz" -C "$W"
for name in stage-plain stage-sampled stage-fixed; do
  python3 -B "$E/run.py" "$W/$name" --summarize
done
python3 - "$E" "$W" <<'PY'
import json, pathlib, sys
source, work = map(pathlib.Path, sys.argv[1:])
expected = json.loads((source / "summary.json").read_text())
for name, values in expected.items():
    assert json.loads((work / name / "summary.json").read_text()) == values
PY
```

## Replay on Linux

Use Python 3.11 or newer, a C compiler, Rust 1.100.1 and two available
logical CPUs. Replace CPU IDs 3 and 4 below if necessary. The default
sampler reads successful socket call times and byte counts in the private
operator process. The plain run omits the sampler.

```bash
E=docs/evidence/perf/fetch-framing-20261216/broker
W=$(mktemp -d)
D=docs/evidence/perf/rf1-window-reads-20261204
BASE=9c5262d0c4a7176f41a9eb6111906a1923fd8b41
tar -xzf "$D/raw.tar.gz" -C "$W" seed
cp "$E/run.py" "$W/run.py"
cc -std=c11 -fPIC -shared -O2 -Wall -Wextra -Werror -o "$W/sample.so" "$D/sample.c" -ldl
git archive "$BASE" partitionline-broker | tar -xf - -C "$W"
export CARGO_TARGET_DIR="$W/build" CARGO_BUILD_JOBS=1 CARGO_PROFILE_RELEASE_LTO=off
for slot in before candidate; do
  if [ "$slot" = candidate ]; then
    cp partitionline-broker/src/records.rs "$W/partitionline-broker/src/records.rs"
  fi
  cargo build --locked --release --bin operator --manifest-path "$W/partitionline-broker/Cargo.toml"
  cp "$W/build/release/operator" "$W/$slot"
done
python3 -B "$W/run.py" sampled --seed "$W/seed" --sample --blocks 12 --rounds 12 --broker 3 --client 4
python3 -B "$W/run.py" plain --seed "$W/seed" --blocks 12 --rounds 12 --broker 3 --client 4
```

The larger-history control needs a stopped data directory and layout file
from `docs/evidence/perf/rf1-catchup-20261204/prepare.py`. Set `FIXED_SEED`
to that directory, then run

```bash
python3 -B "$W/run.py" fixed --fixed "$FIXED_SEED" --blocks 6 --rounds 3 --broker 3 --client 4
```
