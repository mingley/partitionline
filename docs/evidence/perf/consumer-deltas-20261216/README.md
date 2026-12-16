# Consumer Fetch performance at the 8,192 offset boundary

[All client and broker results](clients-and-brokers.txt) ·
[Scheduled latency](pace.txt) · [Raw scans](#raw-results) · [Replay](#reproduce)

In a batch starting at offset zero, record 8,193 has offset delta 8,192.
Kafka's signed zigzag encoding needs a third byte there. At `43dc478e`
the Rust consumer discarded the first 8,192 visits, decoded the entire
batch again and built a second set of record objects. The `c62d6828`
[decoder](../../../../src/protocol/records.rs) handles three-byte offset
deltas in place. It keeps the two-byte length and timestamp limits of
this fast path. Headers, wider encodings and unsupported shapes still
use the full decoder. The visitor checks the uncompressed data limit
before proceeding.

The public [consumer tests](../../../../tests/fetch_buffer_budget.rs)
seek to offset 8,191, check each payload under both isolation modes,
and require a single Fetch while draining the retained records. A
header at offset 8,193 forces fallback without double-counting the
earlier records. The [protocol tests](../../../../src/protocol/records.rs)
check truncated encodings, signed boundaries and a full 16,384-record
visit.

## Client results

The client under test changed. Each server stayed fixed. Every scan read
32,768 decimal values from one partition in pages of up to 256 records.
For the two **16,384-record batches**, the updated Rust reader improved
the verified serial rate on both brokers, in both isolation modes, on
both CPU placements. No large-batch case reached a 2× lower confidence
bound against both external clients.

| Broker and reader CPUs | Broker | Isolation | Old → new scan median, ms | New / old rate [95% interval] | New / faster external rate | Weaker external lower bound |
| --- | --- | --- | ---: | ---: | ---: | ---: |
| 3, 4 | RF1 | Uncommitted | 11.674 → 5.084 | 2.079 [1.676, 2.597] | 2.197 vs Java | 1.559 |
| 3, 4 | Apache | Uncommitted | 9.750 → 7.016 | 1.730 [1.336, 2.198] | 1.849 vs librdkafka | 1.466 |
| 3, 4 | RF1 | Committed | 12.039 → 5.028 | 2.195 [1.849, 2.592] | 1.946 vs librdkafka | 1.538 |
| 3, 4 | Apache | Committed | 9.034 → 6.650 | 1.421 [1.178, 1.717] | 1.437 vs Java | 1.195 |
| 0, 1 | RF1 | Uncommitted | 12.737 → 5.279 | 2.257 [1.857, 2.689] | 2.047 vs librdkafka | 1.566 |
| 0, 1 | Apache | Uncommitted | 10.249 → 9.049 | 1.412 [1.130, 1.733] | 1.414 vs librdkafka | 1.226 |
| 0, 1 | RF1 | Committed | 11.984 → 5.115 | 1.887 [1.425, 2.356] | 1.709 vs librdkafka | 1.371 |
| 0, 1 | Apache | Committed | 9.262 → 7.400 | 1.570 [1.179, 2.013] | 1.447 vs librdkafka | 1.021 |

For **512 batches of 64**, the same application read the same values.
These batches never reach delta 8,192. All eight rate comparisons
cleared 2× on individual lower bounds against Java and librdkafka.
Against previous Rust, six of eight observed rates were lower. The
largest loss was RF1 uncommitted on CPUs 0 and 1, with a rate ratio
of 0.861 [0.734, 0.994]. Inspect the [separate controls](#small-batch-controls)
before attributing changes to decoding.

## Broker results

Hold the external reader fixed and switch only the broker. RF1 here
uses the broker sources at `43dc478e` throughout. The new client
does not contribute to these ratios. No external-reader comparison
reached 2×. For example, with librdkafka, two large batches and
uncommitted reads on CPUs 3 and 4, RF1 achieved 1,780,855 records/s
and Apache 2,184,341. The slowest scan took 159.955 ms on RF1 and
45.240 ms on Apache. The RF1 median was lower. These differences
justify keeping both rates and tails.

| CPUs | Isolation | Records per batch | RF1 / Apache with Java [95%] | RF1 / Apache with librdkafka [95%] |
| --- | --- | ---: | ---: | ---: |
| 3, 4 | Uncommitted | 16,384 | 1.073 [0.844, 1.367] | 0.815 [0.470, 1.402] |
| 3, 4 | Uncommitted | 64 | 1.235 [1.075, 1.439] | 1.050 [0.824, 1.292] |
| 3, 4 | Committed | 16,384 | 1.051 [0.894, 1.235] | 1.533 [1.126, 2.103] |
| 3, 4 | Committed | 64 | 1.235 [1.076, 1.442] | 1.141 [0.995, 1.319] |
| 0, 1 | Uncommitted | 16,384 | 1.279 [1.126, 1.470] | 1.070 [0.879, 1.279] |
| 0, 1 | Uncommitted | 64 | 1.092 [0.945, 1.313] | 1.192 [1.054, 1.334] |
| 0, 1 | Committed | 16,384 | 1.117 [0.924, 1.360] | 1.232 [0.999, 1.537] |
| 0, 1 | Committed | 64 | 1.160 [0.931, 1.447] | 1.187 [1.074, 1.326] |

## Scheduled latency

The [fixed-rate Rust probe](paced.rs) runs the public consumer and a
loopback server on one thread. The same pre-encoded Fetch v12 response
contains two partitions with 16,384 one-byte values each, uncommitted,
with a 256-record poll cap. Every scan checks all offsets and values,
the final positions, an empty queue and exactly one wire Fetch. It seeks
before each scan. Starts are 20 ms apart. A delayed start never shifts
the subsequent deadlines. The table measures from scheduled start to
completion, including waiting and any backlog. Each build ran 432 timed
scans per CPU across 48 processes with three warmups and nine measurements
each.

| CPU | Old p50 / p99 ms | New p50 / p99 ms | Old → new over 20 ms | Old / new p50 [95%] | Old / new p99 [95%] |
| --- | ---: | ---: | ---: | ---: | ---: |
| 4 | 8.103 / 170.913 | 6.432 / 55.729 | 57 → 12 | 1.260 [1.217, 1.302] | 3.067 [0.885, 14.463] |
| 1 | 8.369 / 201.336 | 6.440 / 50.020 | 55 → 18 | 1.299 [1.263, 1.343] | 4.025 [1.615, 12.460] |

The medians improved. Treat tail ratios as inconclusive. The same
baseline executable measured against itself gave a scheduled p99 ratio
of 3.987 [2.255, 6.339] on CPU 1. [The full report](pace.txt) separates
execution time, start delay, time to first delivery and scheduler
counters. Linux CPU and wait counters update coarsely and include the
loopback server.

The [previous drain fixture](../consumer-paused-20261216/README.md)
also includes encoding the response. Its [serial results](drain.txt)
show lower process CPU time and a median improvement on both placements.
CPU 4 p99 rose from 14.147 to 23.742 ms. CPU 1 p99 fell from 35.803 to
28.735 ms. In a [separate pause and resume run](both.txt), medians
improved with and without backpressure but CPU 1 ordinary drain p99 rose
from 10.609 to 25.584 ms.

## Small-batch controls

The [original fixture results](small.json) cover 1 and 64 records per
batch, both isolation modes and caps of 256 and 8,192. Each process ran
five warmups and 11 measured scans. Three full-scan intervals favored
the old reader. The repeat added an identical copy of the new reader
and balanced all six process orders twice on each CPU. Ratios use paired
process medians of old time divided by new time. Lower than one is slower.

| Isolation | Batch | Cap | First run [95%] | Repeat [95%] |
| --- | ---: | ---: | ---: | ---: |
| Committed | 64 | 256 | 0.984 [0.960, 0.993] | 0.971 [0.929, 0.998] |
| Committed | 64 | 8,192 | 0.981 [0.956, 0.997] | 0.998 [0.961, 1.021] |
| Uncommitted | 1 | 8,192 | 0.970 [0.941, 0.991] | 0.997 [0.957, 1.010] |
| Uncommitted | 64 | 256 | 1.006 [0.976, 1.033] | 1.005 [0.943, 1.036] |

The committed 256-cap slowdown needs investigation. Its repeat scan
medians were 4.564 ms for old Rust, 4.727 ms for new Rust and 4.564 ms
for the identical copy. For uncommitted 64-record batches, repeat p99
rose from 28.847 to 80.155 ms and the copy measured 37.901 ms.
See the [initial CSV](small.csv.gz), [committed results](committed.json)
and [raw CSV](committed.csv.gz), and [uncommitted results](uncommitted.json)
and [raw CSV](uncommitted.csv.gz).

The [RF1 repeat](rf1_control.py) used a fresh RF1 process, four Rust
reader processes and all 24 orders. It omitted Apache and the other two
clients. On [CPUs 0 and 1](cpu1/control.txt) the original rate loss did
not repeat consistently. New / old was 1.279 [0.908, 1.782] and their
copies measured 0.988 [0.952, 1.025]. The same new executable compared
with itself gave 1.129 [1.002, 1.292]. Retain this as an open risk.
[CPU 1 raw scans](cpu1/control.jsonl.gz) · [CPU 4 results](cpu4/control.txt)
and [raw scans](cpu4/control.jsonl.gz).

## Raw results

- The [live runner](live.py) uses the [public readers](../client-fetch-pages-20261203/README.md)
  with isolation selected at startup. Two warmups precede 24 blocks,
  each using one of all 24 reader orders. Each reader alternates which
  server goes first for each topic. The two servers share one logical CPU
  and the readers share another. Clients run serially. Each scan uses
  a new consumer inside a reused process. Timed scans cover assignment
  through verification. Opening, watermarks and closing appear in the
  separate lifecycle times. Ring buffers, native prefetch, protocol
  negotiation, process startup costs and JVM warmup can differ.
- All 1,664 scans including warmups verified. [CPUs 3 and 4](cpu4/layout.json)
  have [receipts](cpu4/receipts.json) and [uncommitted](cpu4/read_uncommitted.jsonl.gz)
  and [committed](cpu4/read_committed.jsonl.gz) raw polls.
  [CPUs 0 and 1](cpu1/layout.json) have [receipts](cpu1/receipts.json)
  and [uncommitted](cpu1/read_uncommitted.jsonl.gz) and
  [committed](cpu1/read_committed.jsonl.gz) raw polls.
  The [storage check](history.py) compares the stopped brokers' complete
  Kafka batches, including CRCs, offsets, timestamps and values. Batches
  were byte-identical between servers for each placement and topic.
  The large layout used 431,252 bytes and the small one used 413,338.
- Kafka 4.4.0 and RF1 ran locally over PLAINTEXT, one replica, no
  compression, no transactions or consumer groups, with one fixed
  timestamp per placement. A librdkafka producer checked every receipt
  with `acks=all` before timing. Readers used manual assignment, 1 MiB
  Fetch and partition limits, one minimum byte, 10 ms maximum wait and
  both isolation modes. Readiness, durability after failures, sustained
  traffic, authentication, further competitors and independent hosts
  remain open.
- The [live report](clients-and-brokers.txt) divides total verified
  records by summed scan time in each individual workload. It reports
  the median and maximum separately. At 24 scans nearest-rank p99 is
  the maximum. Each interval resamples the 24 matched blocks 5,000
  times and takes the 2.5th and 97.5th percentiles. These intervals
  describe this shared host only and have no correction for multiple
  comparisons. The [scheduled](pace.csv.gz), [serial](drain.csv.gz)
  and [paused](both.csv.gz) inputs retain each fixture observation.
- These studies lack a common latency budget for maximum throughput
  and a fixed-load comparison against external peers. The [2× goal](../../../plan/performance-leadership.md#measuring-the-competitive-margin)
  and the [separate historical 69× readback target](../fixed-java-rf1-20261203/README.md)
  remain open.

## Reproduce

Run from a complete checkout on Linux. Offline verification requires
Python 3.11 or later, Bash, gzip and sha256sum. Live mode uses a fresh
directory and builds the pinned [Rust sources and peers](builds.json).
Provide CPUs 0–4, Rust 1.100.1, OpenJDK 21, the Kafka 4.4.0 binary
distribution, a C compiler, librdkafka 2.16.0 headers and library,
and confluent-kafka Python 2.16.2. A live run creates local brokers and
prints the output directory. Timings vary.

```sh
bash docs/evidence/perf/consumer-deltas-20261216/replay.sh verify
K=/path/to/kafka_2.13-4.4.0 RDKAFKA_INCLUDE=/path/to/include/librdkafka \
  RDKAFKA_LIBRARY=/path/to/librdkafka.so \
  bash docs/evidence/perf/consumer-deltas-20261216/replay.sh live
```
