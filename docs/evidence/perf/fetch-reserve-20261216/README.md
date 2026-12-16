# Fetch buffer reservation experiment, 16 December 2026

**Decision — keep the existing decoder.** Counting records while framing
the response could eliminate a second walk over batch headers. Neither
layout showed a clear gain. The one-record layout had higher observed
tail latency. These results compare two Rust builds on loopback.

| Records per batch | First delivery speedup (95% interval) | Full scan speedup (95% interval) | Full scan p99 in ms, original / experiment / identical repeat |
| ---: | ---: | ---: | ---: |
| 1 | 0.923 (0.845–1.006) | 0.946 (0.875–1.024) | 5.11 / 15.51 / 8.25 |
| 64 | 1.030 (0.997–1.067) | 1.011 (0.979–1.095) | 13.61 / 11.83 / 14.27 |

The [experiment](experiment.patch) applies to [1a83afeb](https://github.com/mingley/partitionline/commit/1a83afeb35e1b9a873bff860e09415841388daa6).
It saves allocation hints from complete network frames and recomputes
them for retained batches. The [public API probe](../fetch-framing-20261216/client/client_framing_probe.rs)
uses `Consumer::fetch` with a 256-record cap and `read_uncommitted`.
Time starts after seeking. The first clock stops when the first poll
returns. The second includes checking every partition, offset and payload.
The probe then checks the final position and one Fetch v12 request.

We measured 1,584 scans covering 61,636,608 records. Each layout ran 24
triplets of processes in balanced order. Each process ran five warmups
and 11 timed scans. The repeat used the same experimental binary. The
[summarizer](../fetch-framing-20261216/client/summary.py) divides original
by experimental median elapsed time for each pair, then takes the median
and resamples pairs within CPU placement 5,000 times. Values above one
favor the experiment. The repeat shows considerable p99 variation, so
these observations cannot isolate a causal tail regression.

The Rust 1.100.1 release builds used one codegen unit with LTO off.
Processes alternated between CPUs 3 and 4 on a shared x86-64 Linux VM
with four CPUs of quota. Other work could run concurrently.
[Build hashes and settings](builds.json) · [Raw scans](controls.csv.gz) ·
[First delivery and full-scan distributions](controls.json)

## Verify and repeat

Recompute the stored summary from a checkout without starting a broker.

```bash
set -eo pipefail
E=docs/evidence/perf/fetch-reserve-20261216
gzip -dc "$E/controls.csv.gz" |
  python3 -B docs/evidence/perf/fetch-framing-20261216/client/summary.py --controls |
  cmp - "$E/controls.json"
```

For a fresh Linux run, use a checkout containing the base commit, the
pinned Rust toolchain and cached locked dependencies. Supply two available
CPU IDs. The [runner](replay.sh) builds both variants in a temporary
directory and applies the [additional test](test.patch) after timing.
The [focused checks](checks.txt) passed 16 unit tests and 15 integration
tests on the experimental source, including cancellation, metadata limits,
retained batches and offset handling.

```bash
bash docs/evidence/perf/fetch-reserve-20261216/replay.sh 3 4
```
