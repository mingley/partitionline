# RF1 Metadata v13 experiment retained for investigation

**No server change shipped.** Skipping the actor for an empty topic array
reduced the median time for that request on both placements. The code also
parses a header twice for some other requests, changes how waiting Fetch
calls learn of catalog failure and checks queue capacity while previously
dequeued work can still be running. Those paths need an ordering and failure
review before adoption.

The [candidate patch](candidate.patch.gz) applies to
[the RF1 baseline](https://github.com/mingley/partitionline/commit/e5c5d7acffcfc277de62dcea720de9a628a390e8).
It limits the shortcut to RF1 Metadata v13 with an explicit empty array,
as sent by [Java during discovery](../rf1-discovery-20261216/README.md).
A null array still requests all topics. A named request still consults
the catalog. The focused test `rf1_empty_metadata_v13_skips_the_idle_queue_only`
passed. This trial leaves recovery, poison transitions, shutdown, concurrent
catalog mutations and queue saturation unqualified.

## Loopback results

Timings in microseconds cover one Metadata frame from send through complete
response on a warm socket. Each triple gives **baseline / candidate /
second process of the baseline**. Lower is better.

| CPU | Topic selection | Overlap with Produce | p50 (µs) | p99 (µs) |
| ---: | --- | --- | ---: | ---: |
| 1 | Empty | No | 16.2 / 12.1 / 15.9 | 58.4 / 73.9 / 46.1 |
| 1 | Empty | Yes | 22.4 / 9.8 / 19.1 | 62.6 / 64.2 / 65.7 |
| 1 | Named | No | 17.8 / 17.6 / 17.9 | 52.7 / 40.3 / 67.6 |
| 1 | Named | Yes | 16.4 / 16.5 / 22.0 | 64.5 / 109.0 / 56.7 |
| 1 | All | No | 16.2 / 16.6 / 17.1 | 46.8 / 42.3 / 50.3 |
| 1 | All | Yes | 23.8 / 17.5 / 23.0 | 59.9 / 74.8 / 60.4 |
| 3 | Empty | No | 17.0 / 12.7 / 16.9 | 79.2 / 71.8 / 87.7 |
| 3 | Empty | Yes | 26.1 / 10.5 / 26.7 | 120.9 / 99.6 / 113.7 |
| 3 | Named | No | 19.1 / 19.5 / 18.8 | 108.9 / 86.8 / 95.1 |
| 3 | Named | Yes | 26.6 / 27.8 / 27.1 | 143.4 / 108.7 / 96.5 |
| 3 | All | No | 17.4 / 18.1 / 18.5 | 64.0 / 94.1 / 90.6 |
| 3 | All | Yes | 26.7 / 27.4 / 27.0 | 102.7 / 83.8 / 133.7 |

Without a simultaneous write, the empty-array median was 0.75× baseline on
both placements (95% intervals 0.73–0.77). On CPU 3, named requests during
writes took 1.05× as long at the median (1.03–1.06). The CPU 1 named p99
during writes rose to 109 µs. All candidate p99 intervals include a tie.
Identical binaries also varied. Keep these measurements separate from
end-to-end discovery, offered-load latency, throughput and comparisons
with other brokers.

## Method and replay

On 16 December 2026 the [driver](metadata_probe.py) and three
`operator serve` processes shared one Linux CPU on an AMD EPYC 9V74.
Each process used one Tokio worker, a fresh directory under `/tmp`, one
local RF1 topic and separate plaintext Metadata and Produce connections.
The driver sent the 4.3.1 corpus frames with auto-creation enabled on the
empty request. In the overlap case, it wrote one Produce v3 request with
`acks=all` before timing Metadata, then verified the Produce response and
next offset. This schedules overlapping work without assuming the exact
processing order. The driver checked 18,000 Metadata replies and 9,000
Produce acknowledgements, comparing responses across processes after
normalizing the advertised port and topic ID. It did not test crash durability.

[CPU 1 samples](cpu-1.csv.gz) and [CPU 3 samples](cpu-3.csv.gz) include all
25 blocks of 20 repetitions. Each block rotates the request and broker order.
The [analysis](analyze.py) checks the complete schedule and resamples paired
blocks 4,000 times with seed 4277. [Results](summary.json) give the nearest-rank
estimate and the 2.5th and 97.5th bootstrap percentiles per placement.

For offline verification and a fresh experiment from a full checkout, use
the [same prerequisites](../cold-producer-20261216/README.md#reproduce).
The broker mode needs neither Java nor a Kafka installation. It applies
the patch only inside a temporary directory.

```bash
runner=docs/evidence/perf/cold-producer-20261216/replay.sh
bash "$runner" verify
bash "$runner" broker
```

Recorded executable SHA-256 hashes follow. Build paths can affect them.

```text
667a20cdea9639ccc65f015df7db2389b934e9f41ca29762ef56e01382beec25  baseline and control
37d209c846d53c578b8b86fd2fec2d462c8dddf5841ee2fa7211028b68d444a8  candidate
5cfa097d230c0c39448ae8100345f07d8638c0a543dec6ebada50219f834b67a  topic creation client
```
