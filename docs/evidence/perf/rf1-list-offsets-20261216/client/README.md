# Client offset lookups on a fixed RF1 listener

**16 December 2026.** [The client change](https://github.com/mingley/partitionline/commit/ab11dd8bcd602b3a827c46e30be4cc63865bec5e)
removes one queue per returned topic-partition. Each request asks for a key
at most once. If the broker sends two rows for that key, both clients now
report a protocol error. Admin previously accepted the first row even when
the second reported a leader error. The [public regression test](../../../../../tests/client_api.rs)
checks both orders, repeated identical results, fragmented topic blocks and
unrelated keys. The [broker comparison](../README.md) separately checks
what happens when a **request** contains duplicate keys.

The [wire replay](../README.md#method-and-replay) also ran with the updated
debug client at `ab11dd8b` in place of the split-request binary. Its
earliest/latest/earliest call returned `[0, 6, 0]` against all four
listeners, including Apache 4.4.0. The four Java tables and the [Rust
results](../wire/rust.tsv) were byte-identical to the retained observations.

## Measured changes

Each triple is **previous client / updated client / second process of the
previous client**. Times are microseconds per public call. Lower is better.
The driver verified every returned topic, partition and offset in order.
The two placements together cover 10,368 timed calls and 3,763,584 offsets.

| Client CPU | API | Partitions | p50 µs | p99 µs |
| ---: | --- | ---: | ---: | ---: |
| 0 | Admin | 1 | 47.6 / 47.2 / 43.8 | 1,647 / 862 / 1,296 |
| 0 | Consumer | 1 | 48.8 / 50.5 / 50.9 | 425 / 913 / 1,956 |
| 0 | Admin | 64 | 85.3 / 75.5 / 81.1 | 777 / 838 / 556 |
| 0 | Consumer | 64 | 99.4 / 87.6 / 97.0 | 6,643 / 281 / 873 |
| 0 | Admin | 1,024 | 486.0 / 447.1 / 492.1 | 3,279 / 3,269 / 3,034 |
| 0 | Consumer | 1,024 | 631.7 / 531.8 / 647.9 | 15,212 / 19,009 / 16,029 |
| 4 | Admin | 1 | 46.4 / 47.4 / 47.1 | 756 / 3,392 / 1,101 |
| 4 | Consumer | 1 | 48.0 / 47.1 / 49.9 | 357 / 318 / 482 |
| 4 | Admin | 64 | 80.8 / 72.3 / 80.0 | 574 / 363 / 436 |
| 4 | Consumer | 64 | 93.2 / 83.0 / 92.6 | 361 / 537 / 445 |
| 4 | Admin | 1,024 | 478.3 / 445.0 / 485.4 | 37,966 / 2,539 / 3,882 |
| 4 | Consumer | 1,024 | 637.8 / 522.1 / 638.7 | 3,088 / 5,081 / 3,263 |

At 1,024 keys, Admin p50 fell to 0.92× (95% interval 0.87–0.96)
and 0.93× (0.88–0.97) the previous client's p50. Consumer p50 fell
to 0.84× (0.80–0.89) and 0.82× (0.78–0.86). Both improvements
held against the second copy of the previous binary. One-key p50
intervals included a tie. [CPU 0 samples](cpu-0.csv.gz),
[CPU 4 samples](cpu-4.csv.gz) and [full estimates](summary.json)
include every case.

## Follow-up on slower tails

Consumer p99 rose on both placements at 1,024 keys. Single-key Admin p99
rose on CPU 4. A focused repeat used fresh clients and brokers, 72 blocks
of 24 calls per cell and only those two workloads. It adds 20,736 calls and
10,627,200 verified offsets. The original run used 24 blocks of 12 calls.
Keep the runs separate because burst length and workload mix changed.

| Client CPU | API | Partitions | p50 µs | p99 µs |
| ---: | --- | ---: | ---: | ---: |
| 0 | Admin | 1 | 40.7 / 39.0 / 39.2 | 303 / 342 / 480 |
| 0 | Consumer | 1,024 | 622.1 / 518.6 / 622.3 | 3,406 / 2,079 / 3,405 |
| 4 | Admin | 1 | 36.2 / 35.4 / 35.6 | 162 / 152 / 169 |
| 4 | Consumer | 1,024 | 571.2 / 481.2 / 573.7 | 1,762 / 1,204 / 3,078 |

Consumer p50 again fell by about 16%. The p99 ratios reversed to
0.61 (0.40–0.95) and 0.68 (0.28–1.34). One Admin p99 rose and the
other fell. **Tail improvement remains unproven.** Only three observations
per cell are at or above p99 in the first sample. The controls show
substantial variability. [Repeat CPU 0](repeat/cpu-0.csv.gz),
[repeat CPU 4](repeat/cpu-4.csv.gz) and [repeat estimates](repeat/summary.json)
retain those results.

## Method and replay

[The Rust driver](offset_keys.rs) sends `Admin::list_offsets` with the
latest selector and `Consumer::end_offsets` to one plaintext
`operator serve --list-offsets-mode kafka` listener. A fresh topic has
1,024 partitions. The producer seeds partition `p` below 64 with
`(p % 7) + 1` acknowledged records, leaving the others empty. Queries
request partitions in descending order. Each process keeps its connections
open. Timing covers the call through return. Verification and input/output
with the controlling process occur outside the timed call.

The [controller](bench.py) rotates API, size and binary order. It warms
each combination for one burst. On the same Linux host as the [broker
study](../README.md#method-and-replay), clients use CPU 0 with RF1 on
1–2, then CPU 4 with RF1 on 2–3. The [analysis](analyze_client.py)
reports nearest-rank quantiles and 95% intervals from 4,000 paired
block resamples per placement (seed 4807). Each triple in the JSON gives
estimate, lower bound and upper bound. The rate divides verified offsets
by the sum of timed call durations. This serial test omits arrival queues
and verification time. Matched-load tails, throughput at matched latency,
sustained operation, other brokers and Java, librdkafka and other clients
remain unmeasured here.

Verify from the repository root with Python and NumPy. The live modes
also need Git history, a Linux CPU set matching `PLACEMENTS`, Rust and
the locked dependencies. Each builds in a temporary directory or uses
`BINS` containing the three named binaries. No external Kafka installation
is needed.

```bash
runner=docs/evidence/perf/rf1-list-offsets-20261216/client/replay.sh
bash "$runner" verify
export PLACEMENTS='0:1,2 4:2,3'
bash "$runner" live
bash "$runner" repeat
```

The clients use `3da70d9a` and `ab11dd8b`, with the same RF1
`f3683621` broker. Recorded release binary SHA-256 hashes follow.
Build paths can change them.

```text
999c28825e419456179f5e775c175590c77cfdf26b9d1a47f0d546d21b64a400  before-real
7ad85e11b297b746fa1ca571e177d9db87e184d95df0615fbdeecb421e590797  after-real
4544135c417b617b1af1e4624d3fe76a6cbbd53aa81d8dcd5040c9c9f55a6493  operator
```
