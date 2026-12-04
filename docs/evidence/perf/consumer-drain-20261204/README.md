# Capped Kafka consumer throughput, poll latency and partition scans

At `2aa631ff`, the Rust consumer stops inspecting buffered partition runs when one poll is full. It reserves space once for the records it can return. The release-profile candidate completed **192/192 measured catch-ups** on Apache Kafka 4.4.0 and Partitionline RF1. With 32 partitions and up to eight records per poll on RF1, an independent replay counted **4,096 partition-run visits** against **67,584** on previous main. The public medians were **1,125,876 vs 1,323,022 records/s**, with Java at **189,584**. [Operation counts and histograms](run-visits.json) · [Exact crates and binaries](builds.json)

The candidate exceeded Java with an interval wholly above equality in 10 of twelve cells. All twelve intervals against preceding main included equal throughput. Each cell remained below 69× its preceding-main pin. Published 0.2.0 completed every prospective pin run in 8 cells. Throughput ratios for partial series are left open. The broker's original 4,500-record goal uses a different fixed external client and clock. Its latest verified result is 1,018,091 records/s against a target of 6,598,608. [Separate broker measurement](../rf1-catchup-20261204/README.md)

On Apache with 49,152 single-record batches and a poll cap of 8,192, the closest client cell had a prospective 0.2.0 pin of **34,632 records/s**, giving a target of **2,389,620**. The candidate reached **2,171,381 (62.70×)** in the Java/C comparison and **2,590,342 (74.80×)** in the two-Rust-client confirmation. Its concurrent ratio against 0.2.0 in that confirmation was **30.13× (24.27–52.64)**. Reproduce the target across placements and process rosters before treating this cell as qualified. [Confirmation on the same stopped histories](confirm.json)

## Verified consumer throughput

Each row holds the server, history and fetch page fixed. The first column gives partitions × records per partition. The 49,152-record history has one record per stored batch. All other histories have 64. Every page is 1 MiB. Rates are medians of complete scans in verified records/s. The Java and preceding-main comparisons use a paired 95% interval from 5,000 resamples within the two CPU placements. Times and per-scan rates, all attempts, exact prospective 69× thresholds and paired intervals against native C are machine-readable. [Full results](summary.json) · [Raw scans, poll counts and identities](raw.tar.gz)

| History | Broker | Poll cap | Published 0.2.0 pin | Previous main | Candidate | Java | librdkafka | Candidate / previous (95%) | Candidate / Java (95%) | Candidate / published pin |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | --- | --- | ---: |
| 1 × 49,152 | Apache | 256 | 94,359 | 2,578,256 | 2,286,083 | 1,599,817 | 2,128,576 | 0.89× (0.73–1.02) | 1.43× (1.12–1.66) | 24.23× |
| 1 × 49,152 | Apache | 8192 | 34,632 | 1,805,566 | 2,171,381 | 1,513,112 | 1,615,507 | 1.20× (0.96–1.45) | 1.44× (1.13–1.72) | 62.70× |
| 1 × 49,152 | RF1 | 256 | 1/6 complete | 2,672,651 | 2,382,427 | 1,368,297 | 2,528,905 | 0.89× (0.79–1.18) | 1.74× (1.54–2.29) | — |
| 1 × 49,152 | RF1 | 8192 | 0/6 complete | 3,164,636 | 3,163,742 | 1,910,392 | 2,448,168 | 1.00× (0.92–1.40) | 1.66× (1.37–1.93) | — |
| 1 × 262,144 | Apache | 256 | 126,515 | 5,235,051 | 5,019,236 | 3,092,733 | 4,435,485 | 0.96× (0.79–1.42) | 1.62× (1.26–2.42) | 39.67× |
| 1 × 262,144 | Apache | 8192 | 188,205 | 5,169,380 | 5,120,138 | 4,668,722 | 4,355,523 | 0.99× (0.89–1.09) | 1.10× (0.84–1.34) | 27.21× |
| 1 × 262,144 | RF1 | 256 | 2/6 complete | 4,294,458 | 5,073,806 | 2,321,449 | 5,370,737 | 1.18× (0.73–1.41) | 2.19× (1.24–2.74) | — |
| 1 × 262,144 | RF1 | 8192 | 0/6 complete | 4,963,293 | 5,365,090 | 5,252,427 | 5,452,722 | 1.08× (0.72–1.60) | 1.02× (0.77–1.35) | — |
| 32 × 1,024 | Apache | 8 | 1,308,553 | 1,105,105 | 873,456 | 234,540 | — | 0.79× (0.61–1.05) | 3.72× (2.86–4.93) | 0.67× |
| 32 × 1,024 | Apache | 256 | 1,319,089 | 1,299,253 | 1,223,278 | 912,876 | — | 0.94× (0.77–1.15) | 1.34× (1.11–1.81) | 0.93× |
| 32 × 1,024 | RF1 | 8 | 1,971,249 | 1,323,022 | 1,125,876 | 189,584 | — | 0.85× (0.64–1.11) | 5.94× (4.10–7.34) | 0.57× |
| 32 × 1,024 | RF1 | 256 | 2,242,637 | 1,934,713 | 1,687,701 | 910,013 | — | 0.87× (0.72–1.04) | 1.85× (1.20–2.56) | 0.75× |

## Fixed-binary and published-client repeats

The initial intervals against the previous client spanned equality in all twelve cells. To investigate the lower medians, the repeat rotated the previous client and two independent processes running the same candidate executable. Each of eight cells had 96 measured scans per process across both CPU placements. The table gives verified throughput ratios. Poll-tail ratios in the data compare the median of each scan's p99. [All 2,304 repeat scans and tail intervals](repeat.json)

| History | Broker | Cap | Candidate / previous (95%) | Candidate / identical copy (95%) |
| --- | --- | ---: | --- | --- |
| 1 × 49,152 | Apache | 256 | 1.04× (0.99–1.07) | 1.02× (0.96–1.07) |
| 1 × 49,152 | RF1 | 256 | 1.02× (1.00–1.05) | 1.00× (0.98–1.03) |
| 1 × 262,144 | Apache | 8192 | 0.99× (0.95–1.03) | 1.16× (1.11–1.19) |
| 1 × 262,144 | RF1 | 8192 | 1.04× (1.02–1.06) | 1.01× (0.99–1.03) |
| 32 × 1,024 | Apache | 8 | 1.07× (0.97–1.14) | 1.04× (0.93–1.12) |
| 32 × 1,024 | Apache | 256 | 0.96× (0.87–1.06) | 0.93× (0.86–1.06) |
| 32 × 1,024 | RF1 | 8 | 1.01× (0.99–1.04) | 1.01× (0.98–1.03) |
| 32 × 1,024 | RF1 | 256 | 1.01× (0.97–1.04) | 0.97× (0.94–1.01) |

At 32 partitions and a cap of eight on RF1, the larger repeat gave 1.01× previous main (0.99–1.04×). On Apache's 64-record batches with a cap of 8,192, the two identical candidates differed by 16% (1.11–1.19×). Process and host variation are material at this scale. The partition-visit count reproduced exactly on both brokers.

The prospective pins used two Rust reader processes per broker. The main comparative series also had Java, and native C in the single-partition cells. A second two-reader series compared published 0.2.0 and the candidate side by side wherever 0.2.0 completed all six prospective runs. The goal denominator remains the original, separately recorded pin. [Matched two-reader results, including losses](confirm.json)

| History | Broker | Cap | Prospective 69× target, records/s | Candidate in confirmation, records/s | Candidate / fixed pin | Candidate / concurrent 0.2.0 (95%) |
| --- | --- | ---: | ---: | ---: | ---: | --- |
| 1 × 49,152 | Apache | 256 | 6,510,779 | 2,639,091 | 27.97× | 41.31× (27.54–64.87) |
| 1 × 49,152 | Apache | 8192 | 2,389,620 | 2,590,342 | 74.80× | 30.13× (24.27–52.64) |
| 1 × 262,144 | Apache | 256 | 8,729,530 | 4,474,133 | 35.36× | 12.97× (10.38–21.27) |
| 1 × 262,144 | Apache | 8192 | 12,986,148 | 4,915,267 | 26.12× | 16.94× (4.69–22.59) |
| 32 × 1,024 | Apache | 8 | 90,290,133 | 1,862,621 | 1.42× | 1.31× (1.01–1.45) |
| 32 × 1,024 | Apache | 256 | 91,017,133 | 2,248,169 | 1.70× | 1.62× (1.21–1.74) |
| 32 × 1,024 | RF1 | 8 | 136,016,170 | 2,849,290 | 1.45× | 1.45× (1.39–1.52) |
| 32 × 1,024 | RF1 | 256 | 154,741,937 | 3,660,022 | 1.63× | 1.60× (1.35–1.72) |

## Latency and delivery

Each scan includes assignment through verification of the final record. Setup measures beginning/end offsets first, and reader close follows the timed scan. The separate lifecycle clock includes both. Poll percentiles pool individual measured polls, including empty polls. Scan tails have 16 measured attempts per reader and cell. Interpret their p99 as the observed maximum at this sample size. [First delivery, lifecycle, p50, p95 and p99 for all peers](summary.json)

| History | Broker | Cap | Candidate scan p95 / p99, ms | Java scan p95 / p99, ms | Candidate poll p95 / p99, ms | Java poll p95 / p99, ms |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| 1 × 49,152 | Apache | 256 | 59.993 / 59.993 | 45.466 / 45.466 | 0.008 / 4.157 | 0.185 / 4.420 |
| 1 × 49,152 | Apache | 8192 | 40.001 / 40.001 | 49.270 / 49.270 | 10.017 / 13.861 | 10.750 / 14.539 |
| 1 × 49,152 | RF1 | 256 | 41.189 / 41.189 | 51.332 / 51.332 | 0.006 / 4.198 | 0.254 / 5.024 |
| 1 × 49,152 | RF1 | 8192 | 38.404 / 38.404 | 46.761 / 46.761 | 6.394 / 13.193 | 10.765 / 13.155 |
| 1 × 262,144 | Apache | 256 | 78.259 / 78.259 | 153.907 / 153.907 | 0.008 / 0.031 | 0.043 / 1.882 |
| 1 × 262,144 | Apache | 8192 | 72.792 / 72.792 | 169.878 / 169.878 | 10.082 / 18.034 | 6.764 / 13.827 |
| 1 × 262,144 | RF1 | 256 | 175.299 / 175.299 | 193.885 / 193.885 | 0.007 / 0.030 | 0.039 / 1.548 |
| 1 × 262,144 | RF1 | 8192 | 151.984 / 151.984 | 114.599 / 114.599 | 9.580 / 34.283 | 6.677 / 16.723 |
| 32 × 1,024 | Apache | 8 | 59.054 / 59.054 | 271.133 / 271.133 | 0.001 / 0.001 | 0.016 / 0.109 |
| 32 × 1,024 | Apache | 256 | 97.206 / 97.206 | 251.380 / 251.380 | 0.007 / 4.032 | 0.274 / 12.007 |
| 32 × 1,024 | RF1 | 8 | 42.368 / 42.368 | 246.681 / 246.681 | 0.001 / 0.001 | 0.021 / 0.135 |
| 32 × 1,024 | RF1 | 256 | 45.357 / 45.357 | 75.023 / 75.023 | 0.007 / 0.163 | 0.268 / 8.515 |

## Why the change matters

A poll used to count all runnable records even after its return limit was satisfied. The consumer now stops counting at that limit and still yields on long paused prefixes. Uncapped and large polls allocate for the actual admitted, runnable record count. Previously the output vector grew from 4,096 slots and could move a large prefix during a single executor turn. The application still receives ordered records up to its configured cap. In a separate public check on each broker the candidate paused one buffered partition, consumed from the other, resumed, and checked both public positions after every poll. [Public pause/resume check](pause.rs) · [Apache consumer configuration](https://kafka.apache.org/44/configuration/consumer-configs/#consumerconfigs_max.poll.records)

On the unoptimized two-million-record diagnostic, three same-process replays placed the previous longest poll at the 262,144-record growth boundary. The three delays were 21.43, 44.61 and 44.75 ms. The candidate spent 4.24, 0.48 and 0.49 ms at that boundary, with maximum individual polls of 21.72, 5.17 and 11.26 ms elsewhere. Whole-drain timing varied substantially. In eight standalone runs its median went from 343.91 to 278.75 ms, while after the ordered prefix the median went from 436.80 to 1,055.57 ms in the three runs. Whole-drain and scheduler timing remain variable across these runs. [Debug profiles](drain-profile.json) · [Exact same-process order](consumer-order.json)

## RF1 serving capacity

A 128-partition RF1 setup returned Kafka storage error 56 during ordinary acknowledged writes. Two existing history journals plus 62 new ones reached the default 64-store budget. The corresponding Apache topic accepted all 128 partitions. Timed client comparisons use a separate 32-partition topic with 1,024 records in each partition. Qualify first writes, aggregate storage budgets and restart above 64 partitions as a broker milestone. [Observed failure](failed-128-partition-setup.json) · [Broker store configuration](../../../../partitionline-broker/src/produce.rs)

## Reproduce

Use the locked 0.2.0 archive from crates.io, the `cf8995b5` and `2aa631ff` archives, Apache Kafka 4.4.0, JDK 21, the pinned librdkafka C peer, Python 3.11+ with confluent-kafka, and Rust 1.100.1. On each server, production used acks=1, no compression or idempotence, and one in-flight request. RF1 synced before acknowledging and Apache used `log.flush.interval.messages=1`, RF1 and minimum ISR 1. The stopped files were checked for byte-identical Kafka batches across brokers and copied before each run. Every reader verifies bounds, offsets and values. ApiVersions advertised Fetch 4–6 on RF1 and 4–18 on Apache. Individual readers negotiate within their own supported ranges. The public clock uses manual assignment, plaintext and read-uncommitted isolation. Two CPU pairs on one x86_64 Linux machine rotate the client order, using one warmup per cell and placement. The prospective pin has three measured rounds per placement, the comparison eight. A preliminary two-reader pilot used a downstream build with a different release profile. Its scans are retained under `pilot-unmatched-single` and excluded from the pinned and comparative series. The 35-second lifecycle watchdog retains timed-out attempts. Java and native C single-partition drivers are shared with the earlier client comparison. [Peer sources and build inputs](../client-fetch-pages-20261203/README.md) · [Host and raw data manifest](raw-sha256.json)

To recompute all numerical results from the archive, run from the repository root.

```sh
d=docs/evidence/perf/consumer-drain-20261204
work=$(mktemp -d)
tar -xzf "$d/raw.tar.gz" -C "$work"
python3 "$d/summarize.py" "$work" "$work/summary.json"
cmp "$d/summary.json" "$work/summary.json"
for mode in repeat confirm; do
  python3 "$d/summarize.py" "$work" "$work/$mode.json" --mode "$mode"
  cmp "$d/$mode.json" "$work/$mode.json"
done
```

For a fresh measurement, set `KAFKA_DIST`, `OPERATOR` (the release-built RF1 operator from preceding main), `PUBLISHED_CRATE`, `BEFORE_CRATE`, `CANDIDATE_CRATE` and `PEERS` (the native C binary and Java class from the linked peer build). Obtain the two main archives with `cargo package --locked --no-verify` in separate detached checkouts. The CPU examples require CPUs 0, 1, 3 and 4. Run the phases sequentially because a stopped Kafka quorum keeps its controller endpoint.

```sh
d=docs/evidence/perf/consumer-drain-20261204
w=$(mktemp -d)
bash "$d/build.sh" "$PUBLISHED_CRATE" "$BEFORE_CRATE" "$CANDIDATE_CRATE" "$KAFKA_DIST" "$w/readers"
python3 "$d/../rf1-catchup-20261204/prepare.py" --kafka "$KAFKA_DIST" --operator "$OPERATOR" --output "$w/single" --broker-cpu 3 --client-cpu 4
python3 "$d/prepare_multipart.py" --kafka "$KAFKA_DIST" --operator "$OPERATOR" --results "$w/single" --output "$w/multi" --broker-cpu 3 --client-cpu 4
for mode in pin compare repeat confirm; do
  case "$mode" in
    pin) rounds=3; warmups=1 ;;
    compare) rounds=8; warmups=1 ;;
    repeat) rounds=48; warmups=2 ;;
    confirm) rounds=6; warmups=1 ;;
  esac
  for phase in 0 1; do
    bc=3; cc=4
    if [ "$phase" = 1 ]; then bc=0; cc=1; fi
    for history in single multi; do
      python3 "$d/measure.py" --history "$history" --mode "$mode" --phase "$phase" --rounds "$rounds" --warmups "$warmups" \
        --broker-cpu "$bc" --client-cpu "$cc" --results "$w/$history" --output "$w/$mode-$history-$phase" \
        --clients "$w/readers" --build "$PEERS" --operator "$OPERATOR" --kafka "$KAFKA_DIST"
    done
  done
done
python3 "$d/summarize.py" "$w" "$w/summary.json"
```

To reproduce the earlier 128-partition setup, run the same setup command in a fresh output directory with `--partitions 128 --records-per-partition 256`. The default operator reaches the store budget during population.

To capture partition-run counts, run the same public reader once per broker, build and cap outside the timed series.

```sh
python3 "$d/inspect_runs.py" build --archive "$BEFORE_CRATE" --output "$w/inspect-before" --target "$w/inspect-target"
python3 "$d/inspect_runs.py" build --archive "$CANDIDATE_CRATE" --output "$w/inspect-candidate" --target "$w/inspect-target"
python3 "$d/inspect_runs.py" check --before "$w/inspect-before/reader" --candidate "$w/inspect-candidate/reader" \
  --results "$w/multi" --output "$w/visits" --broker-cpu 3 --client-cpu 4 --operator "$OPERATOR" --kafka "$KAFKA_DIST"
```

For the scheduler diagnostic, use a temporary clean checkout at each Rust commit. Run `python3 "$d/profile.py" "$CHECKOUT" "$w/profile.json" --ordered --rounds 3` and a separate eight-round run without `--ordered`. The script restores the checkout's consumer source. The public throughput series uses release builds with this instrumentation absent.

This study covers warm, manual RF1 reads on one host. Concurrent writers, consumer-group rebalances, read-committed transactions, TLS, multi-replica failover, other payloads and architectures require separate matched pins. Native C has single-partition data. The 128-partition RF1 cell and multi-partition native C comparison remain open.
