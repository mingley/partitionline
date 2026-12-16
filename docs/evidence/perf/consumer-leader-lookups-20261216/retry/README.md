# Recovering large Kafka ListOffsets calls on RF1

**16 December 2026.** On the default RF1 operator,
`Consumer::end_offsets` for 4,096 partitions previously timed out after
30 seconds. The updated client got all 4,096 results on both RF1 modes
without raising the 1,024-entry limit. The call includes a retry. Split
the request up front when the limit is known and the retry delay matters.

## Which requests change

- The [consumer](https://github.com/mingley/partitionline/commit/47146dbba14e4be8a9214df95ae50d85d903777a)
  still sends one initial request per leader. If a single-leader exchange
  with more than 1,024 entries fails with a retriable I/O error, the
  consumer waits for the configured backoff. It retries unresolved keys
  on that leader in pages of at most 1,024 within the original deadline.
  A partial reply retains the successful rows. The next call starts fresh.
- EOF does not identify a server limit. There is no permanent setting
  inferred from a lost socket. Parallel exchanges, Admin, scalar lookups,
  Fetch and Produce are outside this fallback. A cap below 1,024 may
  still cause a timeout. See the [operator guide](../../../../broker-operations.md#request-limits-and-fetch-timeouts).
- A [socket regression test](../../../../../tests/consumer_fetch_semantics.rs)
  drops the initial 2,049-key reply at `read_committed`, then checks
  three retry pages of 1,024, 1,024 and 1 keys. With the first key
  retriable, the pages instead contain 1,024, 1,024 and 2 keys. Each
  successful result appears exactly once in the original order. The next
  request to the same broker uses all 2,049 keys.

## Public calls on fresh listeners

| Lookup with the default cap | RF1 legacy | RF1 Kafka mode |
| --- | ---: | ---: |
| Previous cold 4,096 | Timeout | Untested |
| Updated cold 4,096 | 117.33 ms | 114.15 ms |
| Updated warm 2,049 | 109.53 ms | 109.55 ms |
| Updated mixed 4,096 | 112.38 ms | 118.00 ms |

[Raw recovery calls](recovery.json) include process time, query clocks
and accepted and joined sockets. The isolated legacy timeout used
34 connections including readiness and topic creation. The two cold
recovery runs used four each. All were joined with zero failed workers.
Each row ran once per mode, with other local checks active. The timeout
is a failure, so it provides no speed ratio.

[The driver](../leader_offsets.rs) also checked healthy calls at caps
of 1,024 and 4,096 in both modes. In total 30 calls verified 81,922
offsets on empty partitions. A [second driver](sparse.rs) used the public
Admin and Producer APIs to create a fresh 2,049-partition topic and
write 15 records with `acks=all`, idempotence off, to five partitions
across page boundaries. It verified the receipts, both bounds and four
timestamp selectors in reverse partition order. Each [mode](sparse.json)
returned 12,294 checked results including ten timestamp hits and 8,186
misses. There were no transactions or restarts.

## Healthy calls

An [initial retry build](https://github.com/mingley/partitionline/commit/45f381dcc2f96f90c5cc8c64fa6a020156fb8462)
showed a slowdown on cold 1,024-key calls. Previous / initial p50 was
0.945 [0.898, 0.971] on CPU 4 and 0.952 [0.892, 1.005] on CPU 1.
[Initial results](initial/results.txt) include healthy single-key calls,
[CPU 4](initial/cpu-4.csv.gz), [CPU 1](initial/cpu-1.csv.gz),
[recovery](initial/recovery.json) and [populated data](initial/sparse.json).

The final build validates each leader while grouping requests after
metadata refresh. It also reuses the topic's epoch slice within the
request. Both builds were measured separately against
[the same reference](https://github.com/mingley/partitionline/commit/3cb21b9ad01e4fc036c238086da051286047a1c6).

| Client CPU | 1,024 keys | p50 µs, old → new | p99 µs, old → new | p50 ratio [95%] | p99 ratio [95%] |
| --- | --- | ---: | ---: | --- | --- |
| 4 | Cold | 1,122 → 1,088 | 3,089 → 1,907 | 1.031 [0.975, 1.068] | 1.619 [0.925, 2.774] |
| 4 | Mixed | 1,104 → 1,065 | 1,912 → 1,845 | 1.036 [0.990, 1.082] | 1.036 [0.544, 1.622] |
| 4 | Warm | 445 → 412 | 963 → 2,614 | 1.081 [1.029, 1.134] | 0.368 [0.241, 2.672] |
| 1 | Cold | 1,139 → 1,112 | 1,966 → 4,255 | 1.025 [0.972, 1.067] | 0.462 [0.372, 1.298] |
| 1 | Mixed | 1,102 → 1,088 | 2,136 → 2,844 | 1.013 [0.965, 1.049] | 0.751 [0.350, 1.298] |
| 1 | Warm | 446 → 405 | 979 → 3,597 | 1.100 [1.050, 1.158] | 0.272 [0.204, 1.065] |

Warm medians improved by 7–9%. Warm p99 rose on both placements.
The cold and mixed median intervals include a tie, as do all six p99
intervals. Keep the tail regression open.

[Final report](results.txt) · [CPU 4 samples](cpu-4.csv.gz) · [CPU 1 samples](cpu-1.csv.gz)

Both rounds used the [same schedule](../offsets.py). Each verified 4,320
calls and 2,655,936 keys. Each placement paired a broker and a client
on CPUs 3/4 or 0/1 on shared Linux x86-64 with Rust 1.100.1 release
builds. Cache state describes leader metadata on a newly connected
consumer. Setup, optional cache preload, validation and close are
outside the timer. Each client process completed six calls per block
after three warmups per case. Each of the six process orders ran four
times. The third process used the same binary as the updated client.

The [report](report.py) shows wall time, poll time, longest poll and
a duplicate-process control. Ratios divide previous time by updated
time. Intervals use 2,000 paired resamples of 24 whole blocks. P99 is
the second-largest of 144 observations per process, so tail estimates
are noisy. This diagnostic leaves fixed offered loads, independent
hosts, multi-leader failures, lower caps and other clients and brokers
open. It does not establish the 2× goal.

## Fixed arrival schedule

The [paced check](paced.py) timed a complete command per arrival.
Each command opens a consumer, preloads the leader for `alpha` with
one end-offset call, requests 1,024 end offsets, checks every result
and closes. The command clock includes the control pipe and elapsed
time since scheduled arrival, including queueing. A second clock
measures just the warm 1,024-key future.

At 200 commands/s, **all 6,912 commands missed the 5 ms interval**.
The single worker per process could not keep up. The lookup clock
alone hid the backlog. All work drained between series.

| Commands/s | Client CPU | Whole command p50 ms, old → new | Whole command p99 ms, old → new | p99 ratio [95%] | Warm lookup p50 µs, old → new |
| ---: | ---: | ---: | ---: | --- | ---: |
| 200 | 4 | 25.90 → 24.80 | 102.30 → 98.92 | 1.034 [0.474, 2.235] | 429 → 389 |
| 200 | 1 | 25.68 → 24.60 | 131.79 → 90.04 | 1.464 [0.549, 2.868] | 428 → 388 |
| 100 | 4 | 5.94 → 5.87 | 53.90 → 50.28 | 1.072 [0.434, 6.561] | 440 → 407 |
| 100 | 1 | 5.87 → 5.82 | 67.95 → 74.69 | 0.910 [0.105, 5.909] | 440 → 397 |

At 100/s the command median improved by about 1%. The p99 change
remains inconclusive. On CPU 1, a second copy of the updated binary
had a command p99 of 20.63 ms. Its 10 ms misses numbered 30, compared
with 63 for the first copy and 38 for the previous client. Separate
connection, metadata preload and close timings are needed to locate
the remaining cost.

For each rate, the driver on CPU 2 scheduled 24 series of 48 commands
per process on each placement, with six warmups per process. Each
order occurred four times. Lateness carries through the series. An
idle gap separates series. The paired intervals resample whole blocks
2,000 times. All 13,824 timed commands completed with 14,155,776
verified results. These short series measure one serial worker per
active process. Long-lived consumers and sustained capacity require
separate runs.

- [200/s report](pace.txt) · [CPU 4](pace-4.csv.gz) · [CPU 1](pace-1.csv.gz)
- [100/s report](100/pace.txt) · [CPU 4](100/pace-4.csv.gz) · [CPU 1](100/pace-1.csv.gz)

## Reproduce

Run from the repository root with Python 3.11+ and `sha256sum`.
Live runs require Rust, the pinned Git objects, locked dependencies
and Linux CPUs 0–4. Each uses temporary source archives and loopback
listeners. Expect a deliberate 30-second timeout on the old client.

```bash
evidence=docs/evidence/perf/consumer-leader-lookups-20261216/retry
bash "$evidence/replay.sh" verify
cargo test --locked --test consumer_fetch_semantics -- list_offsets
cargo test --locked --test full_surface -- list_offsets consumer_end_offsets
bash "$evidence/replay.sh" initial
bash "$evidence/replay.sh" live
```
