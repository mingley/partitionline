# Kafka consumer and broker Fetch performance on fixed histories

[See every measured workload](summary.json) · [Download raw scans](raw.tar.gz) ·
[Check the 2× target](../../../../scripts/benchmark-goal.py) ·
[Reproduce locally](#reproduce-locally)

The Rust consumer at `d5e2a7fb` checks small null-key records in one pass
through their fixed prefix. It uses the same timestamp and offset checks,
keeps the payload as a slice and falls back for longer or more complex
records. It still validates the page before delivering records.

On this host, **six of 16** client workloads reached twice the median
verified scan rate of both external clients. **Two of 16** reached 2× on
both individual lower confidence bounds. The RF1 broker reached **zero of
16** against Apache. These serial scans have no common latency budget.
The separate scheduled test also leaves the 2× goal open.

## Client comparisons

Hold the server fixed. Each reader verifies every partition, offset and
decimal value from manual assignment through the last poll. The observed
rate uses the total record count divided by that scan time, excluding setup
and shutdown. Rates below are median verified records/s with 64 records
per batch and `read_committed`.

| Server | Poll cap | Previous Rust | Updated Rust | Java 4.4.0 | librdkafka 2.16.0 |
| --- | ---: | ---: | ---: | ---: | ---: |
| Apache | 256 | 8,534,172 | 8,171,409 | 2,774,738 | 4,788,953 |
| Apache | 8,192 | 7,921,998 | 8,822,638 | 6,153,203 | 5,018,098 |
| RF1 | 256 | 10,706,217 | 10,645,289 | 3,557,103 | 5,052,943 |
| RF1 | 8,192 | 10,764,035 | 11,105,511 | 5,655,495 | 4,941,339 |

- At cap 256, first delivery on Apache fell from 2.48 to 2.05 ms and
  on RF1 from 2.17 to 1.97 ms. The previous/updated ratios were 1.21×
  (95% interval 1.014–1.422) and 1.10× (1.001–1.193). Both full-scan
  rate estimates fell slightly with intervals spanning one.
- At cap 8,192 on Apache, the rate ratio against previous Rust was
  1.11× (1.003–1.247). This was the only full-scan code comparison with
  an interval excluding one. It was also the smallest lead over the
  faster external reader at 1.43×. Full-scan p99 rose versus previous Rust
  in eight of the 16 cells.
- The two cells clearing both external 2× lower bounds used
  `read_uncommitted` and 64 records per batch, on Apache at cap 256
  and RF1 at cap 8,192. First-delivery medians cleared both **lower
  bounds** in zero cases. Intervals are per comparison and unadjusted
  for testing multiple cells.

### Matched offered load on Apache

We repeated the weakest median client comparison with **ten scheduled
scans/s**. Each scan reads 262,144 records at cap 8,192. The clock starts at
the planned arrival and includes queueing, the driver round trip, consumer
setup, offset checks, assignment, all polls, verification and close. The
reader process stays warm. Each scan constructs a new consumer.

| Reader | p50 ms | p95 ms | p99 ms | Finished after the next arrival, out of 240 |
| --- | ---: | ---: | ---: | ---: |
| Rust before | 40.50 | 119.84 | 340.76 | 14 |
| Rust after | 38.68 | 64.43 | 182.24 | 8 |
| Java | 130.05 | 398.71 | 494.94 | 173 |
| librdkafka | 69.95 | 434.25 | 1,036.34 | 54 |

At p50 the best peer was librdkafka at 1.81× Rust's latency
(1.65–1.96). At p99 Java took 2.72× (0.99–6.85). Even a relatively fast
point estimate can have an inconclusive interval. Previous Rust divided
by updated Rust was 1.05× (0.97–1.11) at p50 and 1.87× (0.38–3.44) at
p99. No sustained capacity or causal tail improvement is established.

[The driver](pace.py) keeps the ten deadlines in each burst fixed while a
serial caller catches up. It drains between readers. Each placement starts
with one excluded ten-scan burst per reader. All 24 permutations of reader
order occur once across the measured bursts. The [analysis](summarize.py)
resamples paired bursts within placement 5,000 times and recalculates the
quantiles. Just 24 measured bursts per reader make p99 especially uncertain.
The result includes real differences in setup and shutdown. Tests at a
range of arrival rates, sustained streams and a common tail budget are open.

## Broker comparisons

Hold the external reader fixed and compare RF1 at `7a2e660b` against
Apache 4.4.0 in the **same serial dataset**. This operator's broker sources
and lock match `a64a2202`, before the [split-topic fix](../rf1-split-fetch-20261216/README.md).
Each row uses one reader, one topic and one partition. The two extremes
both used librdkafka with cap 256.

| Isolation | Records per batch | RF1 records/s | Apache records/s | RF1 / Apache (95% interval) | RF1 / Apache scan p99 ms |
| --- | ---: | ---: | ---: | ---: | ---: |
| Committed | 1 | 1,639,998 | 2,128,095 | 0.77× (0.66–1.15) | 50.15 / 43.56 |
| Uncommitted | 64 | 5,058,272 | 2,809,846 | 1.80× (1.21–2.34) | 271.97 / 177.08 |

The higher median in the second row came with a slower tail. Profile small
batches and repeated jumps to the start before changing server buffering.
These reads do not repeat the [historical 4,500-record test](../fixed-java-rf1-20261203/README.md).
That separate 69× target remains 6,598,608 verified records/s.

## How to interpret the measurements

- A [public Consumer fixture](../fetch-framing-20261216/client/client_framing_probe.rs)
  also measured 3,520 loopback scans in 20 pairs, with 11 timed scans per
  process after five warmups. For 64-record batches the four paired
  first-delivery ratios ranged from 1.10× to 1.12×. All four intervals
  excluded one. Single-record results were inconclusive. Some p99s rose,
  including 2.83 to 6.94 ms for a full uncommitted scan at cap 256.
  [Loopback results](loopback.json) · [Raw CSV](loopback.csv.gz)
- The [fixed history check](../rf1-catchup-20261204/prepare.py) verifies
  identical encoded batches on both stopped brokers. One topic contains
  49,152 one-record batches, the other 4,096 batches of 64. Each serial
  comparison has 24 scans per reader across two placements after two
  warmups per placement. Each cell rotates readers and retains failures.
  [Serial intervals](../consumer-drain-20261204/summarize.py) use 5,000
  resamples pairing readers or servers by placement and round. The
  serial p99 is the largest observation in a cell.
- The first attempt reused December 4 records. Apache expired them
  during round 7 under the seven-day default. The previous Rust reader
  stopped on earliest offset 49,152 instead of zero. The archive retains
  all 292 completed rows and the failure in `expired/`. We restarted from
  fresh copies of the same data with `log.retention.ms=-1` on Apache.
  Only the complete restarts enter the comparisons.
- Both brokers ran on CPU 3 then 0. One reader at a time ran on CPU 4
  then 1. The scheduled test queried only Apache. Rust used one worker.
  Apache's heap was 192–256 MiB and each Java reader used 96–128 MiB.
  This shared Linux AMD EPYC 9V74 VM exposed five logical CPUs with a
  four-CPU quota. Some Rust builds ran on CPU 2. Scheduling and shared
  hardware can affect the tails.
- These are local RF1 plaintext reads with a 1 MiB fetch and partition
  limit, 10 ms maximum wait, one-byte minimum, auto-commit off and no
  compression, transactions or rebalances. The two isolation levels read
  identical nontransactional data. Other clients and brokers, replicated
  durability, authentication, recovery and independent hosts remain gaps.
  The [benchmark contract](../../../internal/benchmark-contract.md) still applies.

## Reproduce locally

Use Python 3.12 from the repository root to replay the saved observations
and list every workload. The JSON report includes the weakest lower bound
and fastest peer separately for each metric.

```bash
D=docs/evidence/perf/short-records-20261216
bash "$D/replay.sh" verify
python3 -B scripts/benchmark-goal.py
python3 -B scripts/benchmark-goal.py --json
python3 -B scripts/benchmark-goal.py --study original
python3 -B -m unittest discover -s tests/ci -p test_benchmark_goal.py
```

For a new live run use Linux with CPUs 0 through 4, a C compiler,
[the pinned tools](builds.json), [native peer prerequisites](../client-fetch-pages-20261203/README.md#reproduce-on-linux)
and a checkout containing the listed revisions. [The live script](replay.sh)
rebuilds the readers and creates a new pair of histories with new timestamps.
The recorded run used cached matching native and Java readers and the
verified stopped histories. Expect new binary and history hashes.

```bash
export K=/path/to/kafka_2.13-4.4.0
export RDKAFKA_INCLUDE=/path/to/directory/containing/rdkafka.h
export RDKAFKA_LIBRARY=/path/to/librdkafka-0cb94173.so.1
bash docs/evidence/perf/short-records-20261216/replay.sh live
```

For the code checks use `cargo test --locked --lib -- protocol::records::tests`
and `cargo test --locked --test consumer_fetch_semantics --test fetch_buffer_budget`.
During local validation, two runs separately missed the unchanged 450 ms
group-poll and bootstrap limits at 460.16 and 523.73 ms. Each passed ten
isolated repeats. The selected integration suites then passed together.
The initial misses remain open. Neither the decoder tests nor the scheduled
comparison establishes production readiness.
