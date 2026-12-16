# Preferred replica refresh and cancellation

On [macOS arm64 at bd36a034](https://github.com/mingley/partitionline/actions/runs/49887904150/job/153740897593),
grouping preferred partitions took 89.12 ms against the 80 ms limit.
Checking stale partitions took 30.81 ms. The first clock includes both a
race with a 30 ms timer and destruction of a partially built snapshot.
**The macOS failure remains open.**

[The change](https://github.com/mingley/partitionline/commit/c847c10b5a60c3f216b6781720144e7183953609)
keeps one partition and its epoch inline, removing an inner allocation per
single-partition topic. Both paths look up the cached epoch slice once per
topic. A larger topic still reserves the whole row vector. A long name
still shares its allocation. Cancellation keeps any stale entries already
removed. Each loop still yields every 1,024 partitions.

The [two-node test](../../../../../tests/consumer_fetch_semantics.rs)
uses `assign`, `fetch` and `partitions_for` with a zero metadata cache age.
It follows a redirect to the preferred broker, stays there after an
unchanged refresh and contacts the leader after the epoch increases.
The [unit tests](../../../../../src/consumer.rs) cover the inline and
multi-partition cases, preservation of an unaffected sibling and the
unchanged responsiveness gate. All passed locally on Linux.

## Where the time went

On 16 December 2026 we timed the previous and updated functions in the
same debug test binary on shared Linux. The fixture has two million
distinct short topic names, one partition per topic and an empty cluster
image. The outer entry was 56 bytes in both builds on x86-64. Each row
below shows **previous / updated** times in milliseconds.

| CPU | Stop after | Median time to stop | Median cleanup | Median total | Maximum total |
| ---: | --- | ---: | ---: | ---: | ---: |
| 0 | 30 ms timer | 30.62 / 30.82 | 1.94 / 0.52 | 32.47 / 31.34 | 36.66 / 160.37 |
| 4 | 30 ms timer | 30.58 / 31.05 | 1.87 / 0.44 | 32.51 / 31.56 | 33.07 / 31.80 |
| 0 | 64 polls | 27.44 / 28.38 | 1.73 / 0.41 | 29.17 / 28.78 | 372.35 / 37.18 |
| 4 | 64 polls | 27.04 / 27.25 | 1.72 / 0.39 | 28.93 / 27.62 | 409.32 / 247.23 |

Fixed work covers 65,536 partitions. Its paired median cleanup ratios
were 4.21× (95% interval 3.83–4.49) and 4.59× (4.28–4.98). **Both
fixed-work total intervals included a tie.** Median longest poll time
rose from 0.61 to 1.10 ms and from 0.55 to 1.07 ms. On CPU 0, timer
pair 8 spent 155.52 ms in one poll of the updated future. Cleanup took
1.39 ms. The timer could not run until that poll returned. The next
fixed-work observation also stalled in the previous code. These
wall clocks cannot separate scheduling delays from CPU work or
attribute the macOS failure. Measure thread CPU time and timer delivery
on that platform before closing the issue.

[CPU 0](cpu-0.csv) · [CPU 4](cpu-4.csv) · [Initial run overlapping tests](overlap-4.csv)
· [Estimates by run](summary.json)

## Method and replay

The [probe](measure.rs) tests the timer before each poll of the snapshot
future. The original test uses `tokio::select!` and also checks stale
removal. The probe measures only snapshot creation through cancellation.
`wake_ns` ends at the observed timeout or fixed poll count. `total_ns`
includes dropping the future. Each of 14 pairs alternates old and new
order. [Analysis](analyze.py) excludes the first two warmups and resamples
the remaining pairs 4,000 times. Metric pairs show median and maximum.
Ratio triples give lower 95% bound, paired median and upper bound.
The first CPU 4 trial ran alongside other tests. The two reported runs
followed those tests and builds. No rows were discarded as outliers.
These diagnostics measure neither broker latency nor sustained throughput.

Use Python to verify the archived summaries. Live profiling needs Linux,
`taskset`, Rust 1.100.1 and the locked dependencies. The [build](profile.sh)
extracts `76295a16`, substitutes the consumer at `c847c10b` and adds the
previous function and test in a temporary directory. It prints the output
directory so the [runner](run.sh) can reuse the same binary.

```bash
d=docs/evidence/perf/rf1-fetch-poll-20261216/preferred
python3 -B "$d/analyze.py" | cmp - "$d/summary.json"
CPU=0 bash "$d/profile.sh"
# Save profile.csv before reusing the directory on another CPU.
bash "$d/run.sh" /path/to/output 4
python3 -B "$d/analyze.py" /path/to/output/profile.csv
cargo test --locked --lib grouping_many_preferred_partitions_does_not_hold_the_caller
cargo test --locked --test consumer_fetch_semantics metadata_refresh_keeps_the_preferred_replica_until_the_epoch_changes
```
