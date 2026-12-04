# Verified Kafka broker Fetch and client readback performance

With a fixed Rust 0.2.2 reader, the RF1 broker delivered **2,001,656 verified records/s** on 4,500 single-record batches and 1 MiB Fetch pages. The previous RF1 build delivered 1,708,719 and Apache Kafka 4.4.0 delivered 1,976,795. The paired 95% interval was **1.14–1.20× against the previous broker** and **0.97–1.05× against Apache**. The same workload previously favored Apache by 2,057,558 to 1,812,292. [Full numerical results](summary.json) · [Earlier matched comparison](../rf1-release-profile-20261204/README.md)

## Original 69× engineering goal

The original Java-written, Python-verified RF1 readback measured **95,632 records/s**, against 488,934 on Apache. The goal is **6,598,608 records/s** on that same clock. In six new histories per server, the current broker reached **1,121,588**, the previous broker **1,080,841** and Apache **516,383**. That is **11.73×** the original RF1 rate, **2.17×** contemporary Apache and **1.04×** the preceding RF1 build. Another **5.88×** is needed. The preceding campaign measured 1,190,378 on its own fresh runs. [Original measurement](../fixed-java-rf1-20261203/README.md) · [New Java reports and readback times](fresh.json)

The original four-pair runner independently measured **1,160,137 on RF1 and 504,041 on Apache**. Fresh writes can group different numbers of records into a batch on each server. In the six-run RF1 series, median time to the first Python delivery was 2.529 ms and checking the remaining records took 1.588 ms. The target allows 0.682 ms for the complete scan. The median Java steady-state Produce acknowledgment p99 at the offered 1,000 records/s was 439.5 ms on current RF1, 434 ms on previous RF1 and 810.5 ms on Apache. [Four-pair records and replay](stored.json.gz) · [Fresh on-disk batch layouts](fresh-layout.json)

An earlier control measured 0.607 ms to check 4,500 offsets and values in already-delivered Python message objects. That consumed 89% of the full 0.682 ms budget on its host. The current first-delivery measurement gives the broker and client a separate, directly measurable latency target. [Original verifier-only samples](../rf1-fetch-readback-20261203/verifier.json)

## Broker implementation

Each ordinary plaintext Fetch can now keep several complete flat-journal entries from the same 32 KiB disk read. RF1 compares every byte of each disk header with the fields and header CRC recorded at append or verified during recovery. It checks each payload CRC and assigned Kafka range before returning any data. A complete visible range that fits both page limits enters the response directly. A partial range still takes the batch-selection path. Tests cover scan charges, offsets inside a batch, watermarks, cancellation, corrupted payloads, a valid checksum with an incorrect assignment and all 32 header bytes. [Broker source change](https://github.com/mingley/partitionline/commit/ec3b0a0441b062c4d00922d1ce605b50cb271c83)

On one Linux x86-64 host, 12,960/12,960 measured attempts verified across 18 fixed-reader workloads. Each server occupied every trial position equally. Both RF1 process startup orders were measured. Current RF1's median exceeded Apache's in 14/14 application workloads. In 12 of those, the paired 95% interval excluded a tie. The remaining intervals included a tie for the Rust and Java single-record 1 MiB reads. [Raw readbacks including warmups](scans.jsonl.gz) · [Host, builds, stopped-log hashes and ApiVersions replies](context.json)

## Compare brokers with the application reader fixed

| Reader | Records/batch | Fetch page | Previous RF1 | Current RF1 | Apache 4.4.0 | Current / previous (95%) | Current / Apache (95%) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Apache Java 4.4.0 | 1 | 64 KiB | 1,205,783 | 1,519,723 | 1,014,988 | 1.26× (1.11–1.40) | 1.50× (1.29–1.63) |
| Apache Java 4.4.0 | 1 | 1 MiB | 1,776,614 | 2,253,349 | 2,105,775 | 1.27× (1.20–1.34) | 1.07× (1.00–1.18) |
| Apache Java 4.4.0 | 64 | 64 KiB | 3,561,403 | 3,516,077 | 2,458,716 | 0.99× (0.92–1.05) | 1.43× (1.33–1.60) |
| Apache Java 4.4.0 | 64 | 1 MiB | 3,631,709 | 3,708,566 | 2,666,070 | 1.02× (0.96–1.08) | 1.39× (1.30–1.50) |
| Python/librdkafka | 1 | 1 MiB | 1,218,221 | 1,356,803 | 1,178,008 | 1.11× (1.09–1.14) | 1.15× (1.12–1.20) |
| Python/librdkafka | 64 | 1 MiB | 1,998,949 | 2,005,043 | 1,518,342 | 1.00× (0.98–1.02) | 1.32× (1.28–1.38) |
| Native librdkafka | 1 | 64 KiB | 1,657,512 | 1,958,537 | 1,311,615 | 1.18× (1.16–1.21) | 1.49× (1.38–1.69) |
| Native librdkafka | 1 | 1 MiB | 1,660,606 | 1,853,746 | 1,600,099 | 1.12× (1.10–1.14) | 1.16× (1.12–1.20) |
| Native librdkafka | 64 | 64 KiB | 3,859,311 | 3,918,511 | 2,701,560 | 1.02× (0.99–1.03) | 1.45× (1.39–1.51) |
| Native librdkafka | 64 | 1 MiB | 3,825,738 | 3,896,973 | 2,630,471 | 1.02× (0.99–1.05) | 1.48× (1.42–1.54) |
| Rust 0.2.2 | 1 | 64 KiB | 1,649,699 | 2,014,222 | 1,289,858 | 1.22× (1.19–1.24) | 1.56× (1.47–1.70) |
| Rust 0.2.2 | 1 | 1 MiB | 1,708,719 | 2,001,656 | 1,976,795 | 1.17× (1.14–1.20) | 1.01× (0.97–1.05) |
| Rust 0.2.2 | 64 | 64 KiB | 4,093,060 | 4,084,706 | 3,127,114 | 1.00× (0.97–1.02) | 1.31× (1.27–1.35) |
| Rust 0.2.2 | 64 | 1 MiB | 3,673,462 | 3,678,156 | 2,888,062 | 1.00× (0.98–1.03) | 1.27× (1.24–1.34) |

Rates count delivered, checked records per second. The Python reader has a fixed 1 MiB per-partition request. The Rust, Java and C readers use both page sizes. Each median combines 240 attempts per server in that cell.

## Fetch v6 wire throughput

| Reader | Records/batch | Fetch page | Previous RF1 | Current RF1 | Apache 4.4.0 | Current / previous (95%) | Current / Apache (95%) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Fetch v6 RPC | 1 | 64 KiB | 3,556,862 | 5,300,026 | 2,658,632 | 1.49× (1.44–1.55) | 1.99× (1.89–2.22) |
| Fetch v6 RPC | 1 | 1 MiB | 4,940,404 | 8,960,645 | 7,643,195 | 1.81× (1.68–1.92) | 1.17× (1.06–1.26) |
| Fetch v6 RPC | 64 | 64 KiB | 24,330,329 | 26,301,132 | 8,793,727 | 1.08× (1.02–1.15) | 2.99× (2.71–3.28) |
| Fetch v6 RPC | 64 | 1 MiB | 26,345,938 | 27,329,242 | 10,803,979 | 1.04× (0.94–1.17) | 2.53× (2.34–2.81) |

The wire rate divides the number of records by the sum of Fetch RPC times. The verifier checks the bytes against the stopped log. Application delivery, partition assignment and per-record verification run on different clocks. [Fetch v6 verifier](../capped-consumer-20261204/wire.py)

## Broker scan latency

Each cell reports p95 / p99 in milliseconds for the same completed scans.

| Reader | Records/batch | Fetch page | Previous RF1 | Current RF1 | Apache 4.4.0 |
| --- | ---: | ---: | ---: | ---: | ---: |
| Apache Java 4.4.0 | 1 | 64 KiB | 11.86 / 15.80 | 8.65 / 13.30 | 14.48 / 23.59 |
| Apache Java 4.4.0 | 1 | 1 MiB | 7.10 / 9.16 | 6.34 / 10.34 | 6.64 / 9.35 |
| Apache Java 4.4.0 | 64 | 64 KiB | 5.14 / 18.04 | 4.90 / 7.66 | 7.57 / 11.45 |
| Apache Java 4.4.0 | 64 | 1 MiB | 4.73 / 6.34 | 4.67 / 7.88 | 6.54 / 10.12 |
| Python/librdkafka | 1 | 1 MiB | 6.35 / 28.40 | 6.17 / 11.80 | 8.59 / 17.09 |
| Python/librdkafka | 64 | 1 MiB | 4.71 / 13.50 | 4.06 / 9.84 | 7.64 / 12.95 |
| Native librdkafka | 1 | 64 KiB | 10.19 / 20.16 | 9.23 / 17.52 | 11.37 / 16.21 |
| Native librdkafka | 1 | 1 MiB | 7.17 / 14.58 | 6.13 / 8.66 | 8.21 / 13.28 |
| Native librdkafka | 64 | 64 KiB | 5.13 / 8.48 | 4.04 / 6.77 | 6.03 / 14.57 |
| Native librdkafka | 64 | 1 MiB | 4.50 / 7.88 | 4.74 / 7.19 | 6.38 / 10.71 |
| Rust 0.2.2 | 1 | 64 KiB | 4.85 / 8.42 | 3.91 / 8.78 | 8.31 / 15.13 |
| Rust 0.2.2 | 1 | 1 MiB | 3.94 / 8.19 | 3.58 / 5.54 | 4.66 / 7.17 |
| Rust 0.2.2 | 64 | 64 KiB | 1.71 / 3.36 | 2.01 / 4.02 | 3.92 / 7.90 |
| Rust 0.2.2 | 64 | 1 MiB | 1.82 / 4.33 | 1.81 / 5.33 | 4.17 / 7.40 |
| Fetch v6 RPC | 1 | 64 KiB | 2.73 / 5.59 | 3.44 / 6.94 | 6.12 / 9.09 |
| Fetch v6 RPC | 1 | 1 MiB | 3.45 / 6.80 | 2.29 / 4.61 | 4.24 / 15.08 |
| Fetch v6 RPC | 64 | 64 KiB | 0.40 / 0.63 | 0.50 / 2.90 | 4.15 / 5.56 |
| Fetch v6 RPC | 64 | 1 MiB | 1.78 / 4.32 | 1.79 / 5.65 | 3.25 / 7.89 |

## Dedicated RF1 tail follow-up

The follow-up repeated all eight cells where the candidate p99 initially rose, plus the previously losing Rust single-record 1 MiB case. Each build ran 300 measured scans in each of two startup orders. 10,800/10,800 verified. The paired intervals resample alternating order blocks inside each startup order. [Raw tail observations](tail-scans.jsonl.gz) · [Tail build and history identities](tail-identity.json)

| Reader | Records/batch | Fetch page | Previous p95 / p99 ms | Current p95 / p99 ms | p99 ratio interval (95%) |
| --- | ---: | ---: | ---: | ---: | ---: |
| Fetch v6 RPC | 1 | 64 KiB | 4.37 / 9.69 | 4.09 / 8.88 | 0.608–1.488 |
| Fetch v6 RPC | 64 | 64 KiB | 0.25 / 3.83 | 0.26 / 2.32 | 0.237–4.136 |
| Fetch v6 RPC | 64 | 1 MiB | 0.17 / 0.31 | 0.16 / 0.75 | 0.758–11.748 |
| Apache Java 4.4.0 | 1 | 1 MiB | 8.67 / 14.18 | 8.82 / 16.02 | 0.700–1.467 |
| Apache Java 4.4.0 | 64 | 1 MiB | 6.68 / 11.24 | 6.16 / 11.09 | 0.696–2.128 |
| Rust 0.2.2 | 1 | 64 KiB | 5.31 / 9.90 | 4.91 / 8.93 | 0.438–1.322 |
| Rust 0.2.2 | 1 | 1 MiB | 3.88 / 7.34 | 3.97 / 7.06 | 0.348–1.292 |
| Rust 0.2.2 | 64 | 64 KiB | 1.94 / 7.28 | 2.45 / 6.67 | 0.662–1.908 |
| Rust 0.2.2 | 64 | 1 MiB | 1.31 / 3.49 | 1.40 / 3.49 | 0.537–1.788 |

Two of the nine pooled p99 values remained higher on the new build. With 1 MiB pages, batched raw Fetch rose from 0.312 to 0.748 ms and single-record Java rose from 14.18 to 16.02 ms. All nine paired 95% intervals include 1. The original three-broker comparison also measured a higher p99 than Apache for single-record Java at 1 MiB and native C at 64 KiB. Repeating these tails under sustained load on another host remains a release-planning priority. [Per-order measurements and intervals](summary.json)

## Replayed Java histories and four-partition catch-up

The short replay rotates across four Java-written 4,500-record histories. The four-partition catch-up checks 4,096 distinct 1 KiB values per partition and every offset, with 16,384 records per scan. Both RF1 executables read copies of the same stopped history within each comparison. [Replay observations, stopped-log digests and producer receipts](stored.json.gz)

| Workload | Historical RF1 | Previous RF1 | Current RF1 | Apache | Current / previous (95%) | Current / Apache (95%) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Java, one partition | 97,101 | 1,405,094 | 1,569,704 | 1,031,968 | 1.12× (1.03–1.17) | 1.52× (1.33–1.87) |
| 1 KiB values, four partitions, 64 KiB pages | 1,444 | 337,208 | 404,440 | 129,526 | 1.20× (0.99–1.32) | 3.12× (2.18–3.27) |
| 1 KiB values, four partitions, 1 MiB pages | 247,195 | 573,774 | 643,902 | 582,771 | 1.12× (1.06–1.21) | 1.10× (0.83–1.31) |

## Compare clients with the broker fixed

The independently interleaved five-client study ran on the current broker and Apache 4.4.0. It uses published 0.2.0, tagged 0.2.1, the 0.2.2 candidate, Apache Java 4.4.0 and native librdkafka 2.16.0. The candidate exceeded Java’s median in 8/8 cells and native C’s in 8/8. Every missed five-second lifecycle cutoff receives zero throughput credit. The 0.2.2 reader binary is identical to the previous client campaign. [Client attempts and poll timings](client-scans.jsonl.gz) · [Client identities, layout and receipts](client-context.json) · [Earlier fixed numerical baselines](../client-fetch-pages-20261203/README.md)

| Fixed broker | Records/batch | Page | 0.2.0 now | 0.2.1 | 0.2.2 | Java | Native C | 0.2.2 / pinned 0.2.0 | 0.2.2 / Java (95%) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Apache 4.4.0 | 1 | 64 KiB | 40,539 | 1,273,862 | 1,551,424 | 487,901 | 1,323,419 | 51.20× | 3.18× (2.09–4.23) |
| Apache 4.4.0 | 1 | 1 MiB | 1,659,549 | 1,736,144 | 2,320,353 | 1,204,966 | 1,465,040 | 1.45× | 1.93× (1.76–2.18) |
| Apache 4.4.0 | 64 | 64 KiB | 2,220,285 | 2,318,230 | 3,584,745 | 1,406,701 | 2,200,271 | 1.57× | 2.55× (2.08–4.29) |
| Apache 4.4.0 | 64 | 1 MiB | 1,917,385 | 1,955,091 | 3,146,920 | 1,595,669 | 2,378,780 | 1.52× | 1.97× (1.46–2.34) |
| RF1 | 1 | 64 KiB | 463 (15/30) | 1,553,270 | 2,276,354 | 632,710 | 1,804,388 | 301.14× | 3.60× (3.29–3.91) |
| RF1 | 1 | 1 MiB | 0 (13/30) | 1,589,494 | 2,161,815 | 1,145,156 | 1,844,632 | undefined | 1.89× (1.67–2.38) |
| RF1 | 64 | 64 KiB | 41,921 | 2,788,203 | 5,257,818 | 2,569,847 | 3,817,995 | 125.28× | 2.05× (1.72–2.79) |
| RF1 | 64 | 1 MiB | 41,692 | 2,270,101 | 3,797,593 | 2,069,157 | 3,572,091 | 18.55× | 1.83× (1.32–2.29) |

The fixed 0.2.0 ratios use the numerical medians from the earlier published comparison. The RF1 single-record 1 MiB pinned median was zero because most attempts timed out, so its ratio is undefined. The concurrently run 0.2.0 medians and their failures are shown separately. The JSON contains the paired comparisons with each client, 69× targets, p50/p95/p99/p99.9 scan and poll latency, and first-delivery times. With 30 attempts the upper two client percentiles select the slowest completed scan. [Complete per-client results](summary.json)

The candidate, tagged Rust, Java and native clients each finished 240/240 measured scans. Published 0.2.0 finished 208/240, with 32 timeouts. Across all five clients, 1,168/1,200 scans verified 5,256,000 offsets and values. Rust 0.2.2 measured 1.83–3.60× contemporary Java across the eight cases. All eight Java comparison intervals excluded a tie. Against native C the range was 1.06–1.63× and six intervals excluded a tie. On RF1 with 64-record batches, the two page sizes reached 125.28× and 18.55× their respective pinned 0.2.0 rates. [Raw client timings and timeouts](client-scans.jsonl.gz)

## Workload, durability and outstanding coverage

All measurements used plaintext loopback on one Linux x86-64 AMD EPYC 9V74 host with four vCPUs of quota. Brokers used logical CPU 3 and readers used CPU 4. The standalone RF1 broker had one Tokio worker. Apache Kafka 4.4.0 used OpenJDK 21 with a 192–256 MiB broker heap. Within each comparison the clients, page limits, payloads, batch layouts and verification clock were fixed. The fresh Java producer used one replica, minimum ISR 1, acks=1, one in-flight request, zero retries, no idempotence and no compression. RF1 synchronized its journal before acknowledging. Apache used `log.flush.interval.messages=1`. [Pinned broker configuration](../rf1-client-broker-20261203/server.properties) · [Apache flush configuration](https://kafka.apache.org/44/configuration/broker-configs/#brokerconfigs_log.flush.interval.messages)

The fixed-reader study checked complete three-server order blocks in two RF1 process startup orders. Throughput is the median of per-attempt rates. Each timeout receives zero credit. The pooled intervals use 2,000 paired block resamples stratified by startup order. P95 and p99 are empirical percentiles of completed scans. The raw Fetch clock sums RPC times, and its SHA-256 must match an independent read of the stopped log. For the smaller fresh series, every individual scan and producer report is retained. An initial pair of four-partition and five-client collectors shared the benchmark CPUs. Both were interrupted and their samples excluded. The retained collectors ran sequentially. [Collector](run.sh) · [Verification and statistics](report.py)

The measured RF1 listener advertised seven Kafka API keys. Apache 4.4.0 advertised 77. The comparison covers ordinary uncompressed RF1 reads and a low-rate producer. Saturated Produce, concurrent catch-up and tailing, replicated durability, groups, transactions, authenticated serving, restart under load and independent-host repeats remain open. The production-readiness plan tracks those behaviors alongside API-version evidence. [Release and package checks](builds.json) · [Support and interoperability](../../../support.md) · [Production and performance priorities](../../../plan/next-work.md)

| Wire API | RF1 versions | Apache 4.4.0 versions |
| --- | --- | --- |
| Produce | 3–13 | 0–13 |
| Fetch | 4–6 | 4–18 |
| ListOffsets | 1–3 | 1–11 |
| Metadata | 0–13 | 0–13 |
| ApiVersions | 0–4 | 0–5 |
| CreateTopics | 2–4 | 2–7 |
| DeleteTopics | 1–6 | 1–6 |

These ranges came from the running servers in each phase. The real-client runs exercised topic setup, metadata, ordinary Produce, watermark lookup and Fetch. Each API can have additional behavior limits. [Recorded version replies](context.json) · [Apache 4.4 protocol](https://kafka.apache.org/44/design/protocol/) · [Broker behavior and operational coverage](../../../support.md)

## Reproduce from the repository root

Recompute the published tables from the retained inputs with Python 3.

```sh
study=docs/evidence/perf/rf1-journal-readback-20261204
python3 "$study/report.py" > /tmp/partitionline-readback-summary.json
cmp /tmp/partitionline-readback-summary.json "$study/summary.json"
```

For live trials, use Rust 1.100.1, Kafka 4.4.0, JDK 21 and `confluent-kafka==2.16.2` with native librdkafka 2.16.0. Set `KAFKA_DIST` to the extracted Apache distribution, `READERS` to the pinned five-client build, and `HISTORIES` to its stopped, verified seed directory. Use the same absolute paths for the full run. The commands below build the broker executables from the archived crate contents. [Pinned reader builds, Java class and stopped-history preparation](../capped-consumer-20261204/README.md#reproduce-the-comparison)

```bash
repo=$PWD
work=$(mktemp -d)
previous=046a68a395cfbfee4b3d64c910b00a22a1b2112b
candidate=ec3b0a0441b062c4d00922d1ce605b50cb271c83
historical=5fcc09fdd05e295a56ce4a63e551071cfeca8a20
for rev in "$previous" "$candidate" "$historical"; do
  git worktree add --detach "$work/source-$rev" "$rev"
  cargo package --locked --manifest-path "$work/source-$rev/partitionline-broker/Cargo.toml" \
    --target-dir "$work/package-$rev"
  mkdir "$work/unpacked-$rev"
  tar -xzf "$work/package-$rev/package/partitionline-broker-0.1.0.crate" -C "$work/unpacked-$rev"
  cargo install --locked --path "$work/unpacked-$rev/partitionline-broker-0.1.0" \
    --bin operator --root "$work/install-$rev"
done
bash "$repo/docs/evidence/perf/rf1-journal-readback-20261204/run.sh" \
  "$KAFKA_DIST" "$work/install-$previous/bin/operator" "$work/install-$candidate/bin/operator" \
  "$work/install-$historical/bin/operator" "$READERS" "$HISTORIES" "$work/results" 3 4
```

Select two available logical CPUs for the final arguments. The runner verifies both broker orders, fresh writes, the short and four-partition replays, the independent client matrix, and the tail repeat. It writes the results and a regenerated `summary.json` under `results/evidence`.
