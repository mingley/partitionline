# RF1 journal reads and Kafka Fetch throughput

One complete Kafka Fetch on the six stopped Java-written histories took **nine journal reads**, down from **18**, in every traced request. The broker read exactly the same 272,613–277,728 physical bytes per history. The packed Kafka response, batch digest, high watermark and last stable offset matched. The release operator requests the known window length directly and reuses initialized memory on subsequent refills. Short reads and interrupts still retry. A short file aborts the Fetch. Every stored entry still passes the journal header, payload CRC and Kafka offset assignment checks. [Source and regression test](https://github.com/mingley/partitionline/blob/68eb03109a0a7bcfe698b76fa941f93986df0d89/partitionline-broker/src/journal.rs) · [Disk and wire receipts](summary.json)

On the original complete-scan clock, the candidate reached **1,125,069 records/s**, the preceding RF1 operator reached **1,058,561**, and Apache Kafka 4.4.0 reached **548,375**. The candidate reached **11.76×** the historical 95,632 baseline and needs a further **5.87×** for 6,598,608. Its ratio to the preceding operator was 1.06× (0.74–1.25). [Original acceptance clock](../fixed-java-rf1-20261203/README.md) · [Current performance priorities](../../../plan/next-work.md)

## Java-written histories with the original verifier

Each phase ran all six server orders. Across three fresh process starts, each peer occupied each position at every round number. Each Java writer produced 4,500 records with RF1, local durability, acknowledgements from the leader, one request in flight, and disabled retries, idempotence and compression. The original Python/librdkafka 2.16.0 verifier checked the low and high watermarks before timing assignment through the final offset and decimal payload assertion. Each of the build comparison and identical-baseline control produced 54 complete scans, or 243,000 verified records. The two RF1 slots in a control run use the same executable. [Exact producer and consumer settings](../rf1-release-profile-20261204/fresh.py) · [Earlier first-history effect](../rf1-readback-order-20261204/README.md)

| Build comparison | Scans per peer | Preceding RF1 records/s | Candidate records/s | Apache records/s | Candidate full scan p50 / p95 / p99, ms | Apache full scan p50 / p95 / p99, ms | Candidate / Apache |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| All | 18 | 1,058,561 | 1,125,069 | 548,375 | 4.00 / 8.36 / 17.52 | 8.21 / 82.99 / 100.63 | 2.05× (1.42–2.23) |
| First history | 3 | 1,233,609 | 761,794 | 56,891 | 5.91 / 6.29 / 6.33 | 79.10 / 102.45 / 104.53 | 13.39× |
| Subsequent histories | 15 | 979,602 | 1,133,391 | 694,158 | 3.97 / 9.99 / 17.85 | 6.48 / 9.74 / 10.52 | 1.63× (1.30–2.18) |

The two RF1 slots in the separate identical-binary campaigns reached 978,924 and 967,297 records/s. Their ratio was 0.99× (0.92–1.17). Intervals resample matched rounds within each phase and report ratios of median rates. First-history figures use three observations per slot, one per phase. That group has no interval estimate. The report retains each phase's three broker medians, first delivery, complete-scan tails and Java acknowledgement p99. The archive includes the actual batch layouts. [Summaries](summary.json) · [Archived observations](raw.tar.gz)

Across the 18 original-clock pairs, the update reached 1.06× the preceding broker (0.74–1.25). It reached 2.05× Apache (1.42–2.23) overall and 1.63× (1.30–2.18) after excluding each first history. The 0.682 ms budget for 69× is shorter than the 1.610 ms median previously measured just delivering and verifying queued data in this external reader. [Queued-reader control](../rf1-reader-queue-20261204/README.md)

## Warm Kafka Fetch v6

The untraced probe ran 864 verified requests per executable slot over two CPU placements, six balanced process blocks per placement and six immutable histories. Its clock starts before sending Fetch and stops after receiving the complete response. Batch verification follows the clock. The median paired block speedup against previous RF1 was **0.96× (0.88–1.10)**. The independent identical-candidate process gave 0.91× (0.86–1.02). These intervals resample whole process blocks within CPU placement. The disk tracer was used only to count reads.

| Server | Untraced round trip p50 / p95 / p99, ms | Socket sampler round trip p50 / p95 / p99, ms | Request read through first response write p50 / p95 / p99, ms | Sum of successful socket writes p50 / p95 / p99, ms |
| --- | ---: | ---: | ---: | ---: |
| Previous RF1 | 0.264 / 0.549 / 2.495 | 0.236 / 0.369 / 0.514 | 0.149 / 0.226 / 0.305 | 0.044 / 0.087 / 0.161 |
| Candidate | 0.265 / 0.893 / 6.208 | 0.260 / 0.820 / 2.753 | 0.162 / 0.601 / 1.864 | 0.045 / 0.090 / 0.162 |
| Candidate copy | 0.245 / 0.422 / 2.086 | — | — | — |

The Linux socket sampler checked the actual byte counts and timestamps of each successful request read and response write. Each build ran 384 sampled and 384 plain control requests. The median paired block ratio for request-read to first-write time, previous / candidate, was 0.94×. Sampler / plain round-trip ratios were 0.98× previously and 1.01× on the candidate. That internal interval includes scheduling, storage work, response preparation and dispatch. The two timing methods overlap. [Stage distributions and individual blocks](summary.json) · [Sampler source](sample.c)

The candidate’s untraced round-trip p99 rose from 2.50 to 6.21 ms. The identical candidate process reached 2.09 ms. Before the first write, the sampled candidate took 0.162 ms at the median and 1.864 ms at p99, compared with 0.149 and 0.305 ms previously. The median syscall reduction did not establish a shorter time to the first write. These timings warrant replication on a second host.

## Fixed Java and native consumers on both servers

Each cell used the identical external Java 4.4.0 or native librdkafka 2.16.0 consumer, one of two byte-matched stopped histories, a 256-record poll cap and 32 measured scans per broker across two CPU placements. Single-record batches held 49,152 records, 64-record batches held 262,144. Every returned partition, offset and value was verified. Rates are medians in records/s. Timeouts contribute zero throughput and are counted separately. First-delivery and full-scan percentiles are in the machine-readable report. The historical pin for each cell was frozen with the same reader and history. [Settings and historical pins](../rf1-catchup-20261204/README.md) · [All outcomes, syscall counts, first delivery and tails](summary.json)

| Reader | Records/batch | Fetch KiB | Previous RF1 | Candidate | Apache | Candidate / previous | Candidate / Apache | Candidate / own pin | Candidate / Apache scan p99, ms |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| java | 1 | 64 | 1,320,266 | 1,436,135 | 996,387 | 1.09× (0.85–1.29) | 1.44× (1.25–1.80) | 70.24× | 81.79 / 102.12 |
| native | 1 | 64 | 2,088,950 | 2,088,737 | 1,465,622 | 1.00× (0.95–1.08) | 1.43× (1.29–1.60) | 101.45× | 63.38 / 80.35 |
| java | 1 | 1024 | 2,392,976 | 2,306,133 | 2,557,281 | 0.96× (0.77–1.17) | 0.90× (0.65–1.17) | 6.08× | 51.25 / 42.41 |
| native | 1 | 1024 | 2,328,184 | 2,363,373 | 2,451,101 | 1.02× (0.90–1.30) | 0.96× (0.87–1.15) | 7.63× | 76.94 / 62.37 |
| java | 64 | 64 | 4,132,629 | 3,687,101 | 3,605,678 | 0.89× (0.59–1.34) | 1.02× (0.82–1.59) | 33.80× | 212.65 / 219.43 |
| native | 64 | 64 | 6,036,751 | 5,906,487 | 4,912,978 | 0.98× (0.92–1.08) | 1.20× (1.08–1.27) | 53.58× | 142.46 / 114.28 |
| java | 64 | 1024 | 5,705,872 | 4,733,096 | 6,503,447 | 0.83× (0.56–1.62) | 0.73× (0.51–1.29) | 2.34× | 168.75 / 129.93 |
| native | 64 | 1024 | 5,417,444 | 5,052,350 | 4,923,990 | 0.93× (0.84–1.03) | 1.03× (0.90–1.13) | 3.39× | 761.40 / 151.86 |

All 768 primary scans verified. Against previous RF1, all eight paired throughput intervals included 1.00×. Against Apache, RF1 led on both single-record 64 KiB reads and on native batched 64 KiB reads with intervals above 1.00×. Apache had the higher median on both 1 MiB single-record reads and Java's batched 1 MiB reads. RF1 crossed 69× its own historical pin on the two small-page single-record cells. The original 4,500-record target has its own separate pin.

### Batched 1 MiB tail repeat

The primary native candidate had a 761.40 ms complete-scan p99, including a 1,050.28 ms verified scan. We repeated this cell and its Java counterpart on fresh server copies with an additional identical candidate, 64 measured scans per reader and server, and four warmups per CPU placement. All four brokers occupied each position eight times per placement and cell. The first candidate and preceding RF1 exchanged startup order between placements. The native reader and stored history hashes matched the primary run.

| Reader | Preceding RF1 records/s | Candidate records/s | Identical candidate records/s | Apache records/s | Candidate / previous | Candidate / Apache | Scan p99 previous / candidate / identical / Apache, ms |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| java | 3,688,517 | 3,700,019 | 3,757,086 | 3,861,558 | 1.00× (0.81–1.17) | 0.96× (0.77–1.11) | 230.81 / 197.63 / 245.12 / 168.48 |
| native | 5,950,525 | 6,190,652 | 5,860,312 | 4,990,206 | 1.04× (1.02–1.06) | 1.24× (1.17–1.29) | 1047.19 / 96.93 / 106.89 / 118.96 |

All 512 repeat scans verified. On the native reader, the candidate ran 1.04× the preceding build, while the same candidate’s two processes differed by 1.06×. The preceding build had two polls lasting about one second; the primary candidate had one. In all three scans the poll began after 158,208 verified records and returned the next 256 correct records. The native candidate p99 returned to 96.93 ms in the repeat. Java's paired intervals included a tie with both peers.

### What happened during the one-second native poll

A diagnostic repeated the batched 1 MiB scan 72 times per server and reader configuration. One reader was the original unmodified native executable. A second build added only librdkafka Fetch logging. A third used the same logged build with the queue backoff set to 10 ms. Each setting ran on both servers and verified every byte and offset. Rates and full-scan p50/p95/p99 are retained separately from the primary results.

| Server | Reader | Verified | Scans logging a queue threshold | Scans with a poll ≥800 ms | Records/s | Full-scan p50 / p95 / p99, ms |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| RF1 | Original | 72 | — | 0 | 6,388,549 | 41.03 / 61.03 / 65.73 |
| RF1 | Fetch logging | 72 | 4 | 1 | 6,266,129 | 41.84 / 56.24 / 418.41 |
| RF1 | Fetch logging, 10 ms backoff | 72 | 7 | 0 | 5,947,233 | 44.08 / 59.31 / 116.07 |
| Apache | Original | 72 | — | 0 | 5,086,091 | 51.54 / 78.87 / 187.10 |
| Apache | Fetch logging | 72 | 0 | 0 | 5,216,074 | 50.26 / 69.80 / 86.20 |
| Apache | Fetch logging, 10 ms backoff | 72 | 0 | 0 | 5,169,106 | 50.71 / 69.89 / 147.81 |

With the default 1,000 ms backoff, one logged RF1 reader reported 111,232 queued messages against the 100,000 threshold. Exactly 1,000 ms elapsed until the partition became fetchable again. The application spent 984.68 ms in a single poll at offset 233,216. The queue explains this captured event. Earlier uninstrumented stalls at 158,208 lack that internal evidence. With 10 ms backoff, seven RF1 scans hit the message threshold and none had an 800 ms poll. The original diagnostic control also had zero long polls in 72 runs. Shortening the backoff changed the reader configuration and its median throughput. [Raw transitions, poll offsets, rates and tails](summary.json) · [librdkafka 2.16.0 queue settings](https://github.com/confluentinc/librdkafka/blob/v2.16.0/CONFIGURATION.md)

The live Kafka ApiVersions replies matched across four primary and repeat process starts. Both RF1 builds advertised seven keys, including Fetch v4–6. Apache 4.4.0 advertised 77 keys, including Fetch v4–18. The raw responses retain every min/max. The support matrix also tracks producer, group, transaction and authentication semantics. [Advertised versions](summary.json) · [Client and broker support](../../../support.md#what-the-standalone-broker-accepts) · [Apache Kafka protocol](https://kafka.apache.org/44/design/protocol/)

The installed broker recovered both acknowledged records after forced process termination, repaired a torn final header and rejected both a damaged payload and an invalid base offset with a torn tail. The packaged Rust consumer verified 262,144 records in each of four fixed-broker/isolation combinations, including pause and seek. Release checks retain the initial hosted Admin deadline and the local experimental five-node checkpoint failure alongside their controls. [Build, recovery, client and release checks](qualification.json)

These workloads cover warm, plaintext, single-partition RF1 reads on one Linux x86_64 host. Independent hardware, authenticated traffic, sustained concurrent writes and replicated reads remain open. Client implementation performance is tracked on fixed servers in a separate Rust/Java/librdkafka matrix. [Client throughput, first delivery and tails](../poll-window-20261204/README.md) · [Broker compatibility and release criteria](../../../plan/next-work.md)

## Reproduce

From the repository root, Python 3.11 or newer can check the published results. The archive contains the six stopped short RF1 histories, raw reader receipts, actual Java producer output, stopped-layout hashes, the measured journal-read syscall lines and per-process socket sample files.

```bash
D=docs/evidence/perf/rf1-window-reads-20261204
raw=$(mktemp -d)
tar -xzf "$D/raw.tar.gz" -C "$raw"
python3 -B "$D/report.py" "$raw" > "$raw/recomputed.json"
cmp "$D/summary.json" "$raw/recomputed.json"
```

For live runs use Linux, Rust 1.100.1, JDK 21, Apache Kafka 4.4.0, Python 3.12 with confluent-kafka 2.16.2, librdkafka 2.16.0, a C11 compiler and strace. Set `BEFORE` and `CANDIDATE` to release-built operators from the preceding and candidate revisions. The historical RF1 operator and the preceding main share the same broker tree. The measured default executable was byte-identical to an operator installed from the candidate crate archive. [Before build and external reader prerequisites](../rf1-catchup-20261204/README.md#reproduce) · [Candidate source](https://github.com/mingley/partitionline/commit/68eb03109a0a7bcfe698b76fa941f93986df0d89) · [Digest list](raw-sha256.json)

Use the two stopped partitions from the earlier catch-up study as `FIXED_SEED`. Set `KAFKA_DIST` to the extracted Apache distribution and `READERS` to its pinned Java and native driver build. Set `W` to a new output directory. The capture used broker/reader CPU pairs 0/1 and 3/4. The launcher permits overriding all four IDs on another machine.

```bash
export BEFORE CANDIDATE KAFKA_DIST READERS FIXED_SEED RDKAFKA_INCLUDE RDKAFKA_LIBRARY W
export SHORT_SEED="$raw/seed"
bash "$D/run.sh"
cargo test --locked --manifest-path partitionline-broker/Cargo.toml --lib sized_window_reads_once_and_retries_partial_refills
```
