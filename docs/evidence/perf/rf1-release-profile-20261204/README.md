# Kafka broker release profile and verified RF1 throughput

The archive-installed RF1 broker gave the fixed Java reader **1,923,345 verified records/s**, up from 1,715,674 with the prior RF1 build on single-record batches and 1 MiB Fetch pages. Apache served the same Java reader at 1,949,027. On 64 KiB pages with the Rust reader, RF1 rose from 1,653,654 to 1,822,686. Release compilation with ThinLTO also reduced the default operator’s size by 27.7%.
[Complete numerical results](summary.json) · [Build identities](builds.json)

## Original readback and the 69× goal

The original Java-producer/Python-reader experiment measured **95,632 records/s on RF1 and 488,934 on Apache**. The fixed target is **6,598,608 verified records/s**. Four fresh pairs with the new operator gave **1,031,651 on RF1 and 630,915 on Apache**, or 10.79× the pinned RF1 baseline. The previous campaign recorded 1,155,494 on RF1. These fresh writes and readbacks vary across runs. [Original comparison](../fixed-java-rf1-20261203/README.md) · [Previous shipping build](../rf1-fetch-readback-20261203/README.md) · [Four fresh pairs](fresh.json)

A separate balanced six-round comparison measured the same fresh clock on all three servers. RF1 reached **1,190,378** with the candidate and **1,207,950** with the previous profile. Apache reached **612,295**. The candidate achieved **12.45×** the pinned 95,632, **1.94×** contemporary Apache and **0.99×** its immediate predecessor. It would take another 5.54× to reach the target from this run. Java’s median per-run steady-state Produce acknowledgment p99 was 494 ms, 441 ms and 676 ms respectively at the offered 1,000 records/s. [All 18 fresh histories and Java reports](fresh-triad.json)

## Archived broker builds on identical stored RF1 histories

| Verified readback | Historical RF1 | Previous RF1 | Current RF1 | Apache 4.4.0 | Current / previous (95%) | Current / Apache (95%) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 4,500 Java records, one partition | 287,359 | 1,423,738 | 1,414,616 | 975,428 | 0.99× (0.87–1.05) | 1.45× (1.24–1.77) |
| 1 KiB values, four partitions, 64 KiB pages | 1,450 | 396,192 | 402,664 | 153,691 | 1.02× (0.90–1.19) | 2.62× (2.03–2.92) |
| 1 KiB values, four partitions, 1 MiB pages | 148,440 | 628,831 | 792,894 | 645,458 | 1.26× (0.99–1.68) | 1.23× (0.92–1.38) |

The four-partition 64 KiB case measured 277.78× the historical RF1 binary (95% interval 246.65–301.79×). The major improvement in that scenario preceded this compiler change. On the one-partition Java histories, changing the release profile alone measured 0.99× the previous build (0.87–1.05×).

## Fixed-reader matrix

All **6,480/6,480** measured attempts completed. The 5,040 application scans verified 22.68 million offset/value pairs. A further 1,440 Fetch v6 scans checked 6.48 million records’ batch ranges and disk digests. RF1 had a higher median than Apache in 12 of 14 end-to-end cells, with ten paired intervals above 1. Four of 14 end-to-end cells had a candidate/previous interval above 1. The Rust reader on 1 MiB single-record pages still favored Apache. [Raw application and wire trials](scans.jsonl.gz) · [Java and native C trials](external-scans.jsonl.gz)

| Fixed reader | Records/batch | Page | Previous RF1 records/s | Current RF1 records/s | Apache records/s | Current / previous (95%) | Current / Apache (95%) | RF1 p99 ms, previous → current |
| --- | ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Apache Java | 1 | 64 KiB | 1,167,586 | 1,250,790 | 946,321 | 1.07× (0.97–1.21) | 1.32× (1.02–1.55) | 16.018 → 14.715 |
| Native C | 1 | 64 KiB | 1,567,896 | 1,656,310 | 1,182,130 | 1.06× (1.02–1.09) | 1.40× (1.23–1.62) | 18.997 → 14.735 |
| Rust 0.2.2 | 1 | 64 KiB | 1,653,654 | 1,822,686 | 1,299,635 | 1.10× (1.06–1.13) | 1.40× (1.28–1.61) | 8.178 → 6.431 |
| Apache Java | 1 | 1 MiB | 1,715,674 | 1,923,345 | 1,949,027 | 1.12× (1.01–1.22) | 0.99× (0.85–1.16) | 8.440 → 8.725 |
| Python/librdkafka | 1 | 1 MiB | 1,258,938 | 1,259,780 | 1,205,829 | 1.00× (0.98–1.03) | 1.04× (1.00–1.13) | 7.555 → 10.062 |
| Native C | 1 | 1 MiB | 1,580,965 | 1,629,464 | 1,577,085 | 1.03× (1.00–1.06) | 1.03× (0.96–1.09) | 8.062 → 9.841 |
| Rust 0.2.2 | 1 | 1 MiB | 1,756,600 | 1,812,292 | 2,057,558 | 1.03× (1.01–1.05) | 0.88× (0.85–0.91) | 4.915 → 6.170 |
| Apache Java | 64 | 64 KiB | 3,310,492 | 3,374,122 | 2,410,872 | 1.02× (0.92–1.15) | 1.40× (1.25–1.60) | 8.852 → 8.128 |
| Native C | 64 | 64 KiB | 3,698,114 | 3,716,888 | 2,535,517 | 1.01× (0.97–1.06) | 1.47× (1.32–1.60) | 6.073 → 8.820 |
| Rust 0.2.2 | 64 | 64 KiB | 4,148,458 | 4,241,542 | 3,271,866 | 1.02× (0.99–1.06) | 1.30× (1.26–1.35) | 2.935 → 1.579 |
| Apache Java | 64 | 1 MiB | 3,455,063 | 3,682,654 | 2,758,836 | 1.07× (0.95–1.17) | 1.33× (1.22–1.54) | 7.347 → 10.560 |
| Python/librdkafka | 64 | 1 MiB | 2,099,952 | 2,096,003 | 1,587,802 | 1.00× (0.97–1.01) | 1.32× (1.28–1.40) | 5.228 → 3.799 |
| Native C | 64 | 1 MiB | 3,831,371 | 3,784,699 | 2,669,193 | 0.99× (0.95–1.02) | 1.42× (1.34–1.51) | 4.176 → 6.270 |
| Rust 0.2.2 | 64 | 1 MiB | 3,741,987 | 3,865,323 | 3,051,587 | 1.03× (0.98–1.09) | 1.27× (1.21–1.33) | 1.997 → 1.785 |

### Established Fetch v6 RPCs

RPC time ends at the last response byte. The check runs afterward. These rates use a different clock from the end-to-end readback target.

| Fixed reader | Records/batch | Page | Previous RF1 records/s | Current RF1 records/s | Apache records/s | Current / previous (95%) | Current / Apache (95%) | RF1 p99 ms, previous → current |
| --- | ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Fetch v6 RPC | 1 | 64 KiB | 3,404,232 | 3,777,514 | 2,762,635 | 1.11× (1.07–1.17) | 1.37× (1.24–1.60) | 6.407 → 5.492 |
| Fetch v6 RPC | 1 | 1 MiB | 4,803,805 | 5,740,950 | 8,786,280 | 1.20× (1.12–1.29) | 0.65× (0.60–0.73) | 6.316 → 4.279 |
| Fetch v6 RPC | 64 | 64 KiB | 24,643,643 | 26,737,282 | 10,660,502 | 1.08× (1.00–1.24) | 2.51× (2.29–3.03) | 0.631 → 3.971 |
| Fetch v6 RPC | 64 | 1 MiB | 28,409,211 | 28,099,894 | 12,820,270 | 0.99× (0.91–1.12) | 2.19× (2.03–2.59) | 0.727 → 3.614 |

## Tail-latency repeat

The 120-round comparison had nine higher candidate p99 values. A separate two-server repeat used the same stored RF1 histories, 300 measured rounds per cell and process startup order, and 12 warmups per phase. The second phase reversed which executable started first. Each cell contains 600 observations per build. Paired p99 intervals resample whole two-round blocks within each phase 2,000 times. [Every tail attempt](tail-scans.jsonl.gz) · [Tail runner](tails.py)

| Reader | Records/batch | Page | Previous RF1 p95 / p99 ms | Current RF1 p95 / p99 ms | p99 ratio 95% interval |
| --- | ---: | --- | ---: | ---: | ---: |
| Fetch v6 RPC | 64 | 64 KiB | 0.919 / 4.518 | 0.571 / 4.659 | 0.546–1.250 |
| Fetch v6 RPC | 64 | 1 MiB | 0.243 / 2.776 | 0.227 / 3.486 | 0.207–2.760 |
| Apache Java | 1 | 1 MiB | 7.438 / 9.803 | 7.094 / 10.367 | 0.846–1.501 |
| Apache Java | 64 | 1 MiB | 6.084 / 8.332 | 5.700 / 7.514 | 0.640–1.122 |
| Python/librdkafka | 1 | 1 MiB | 9.036 / 13.040 | 8.233 / 13.535 | 0.817–1.338 |
| Native C | 1 | 1 MiB | 6.524 / 8.441 | 5.990 / 8.216 | 0.800–1.278 |
| Native C | 64 | 64 KiB | 3.603 / 6.535 | 3.868 / 6.695 | 0.866–1.272 |
| Native C | 64 | 1 MiB | 3.444 / 6.688 | 2.843 / 6.413 | 0.630–1.113 |
| Rust 0.2.2 | 1 | 1 MiB | 5.792 / 14.592 | 5.342 / 10.631 | 0.493–0.996 |

All 10,800 measured scans verified. Five of nine candidate p99 estimates remained higher. Eight paired p99 intervals included a tie. The Rust reader on single-record 1 MiB pages measured a lower p99 in this repeat (10.631 vs 14.592 ms). Batched Fetch v6 p99 rose from 4.518 to 4.659 ms at 64 KiB and from 2.776 to 3.486 ms at 1 MiB. The intervals are wide enough to warrant an independent-host repeat before drawing a conclusion about tails.

Both RF1 releases advertised the same seven plaintext API ranges. Apache 4.4.0 advertised 77 keys. The behavioral suites passed 829 default-feature and 977 all-feature tests, including the compiled registry and Apache golden fixtures. Four cases were ignored in each suite. [Actual ApiVersions replies](api-versions.json) · [Kafka feature support and limitations](../../../support.md) · [Build and package checks](builds.json)

## What changed

The standalone broker is a separate Cargo package. Release builds from its manifest now use cross-crate ThinLTO and one codegen unit, the same settings as the root Rust client. On Rust 1.100.1 for Linux x86-64 the default-feature operator shrank from 3,664,304 to 2,648,184 bytes (27.7%). The clean source build and two independent default-feature installations from the crate produced the same executable. Cargo uses the consuming workspace's release profile when embedding the broker as a library.
[Source change](https://github.com/mingley/partitionline/commit/e1f5db14dd64af4e5fe438135f3891a001f82bb4) · [Cargo profile rules](https://doc.rust-lang.org/cargo/reference/profiles.html#lto) · [Build and package identities](builds.json)

The initial 40-round screen compared the shipping build with two source prototypes. One validated windowed journal entries in memory before copying them. The other used the already checked offset bounds for entries that fit a Fetch response in full. Both returned the expected bytes. All paired median intervals for their gains over the shipping release included a tie. A separate Rust socket-read prototype also produced mixed tails. These experiments directed the next measurement toward the standalone release build. [Diagnostic results](diagnosis.json)

## What the clocks cover

- **Fresh Java-written history.** Apache's Kafka 4.4.0 producer offers 1,000 records/s, writes 4,500 decimal payloads and reports steady-state acknowledgment latencies after the first 500. A separate Python/librdkafka consumer obtains the watermarks, starts its clock before assignment, consumes at most 256 messages per poll and checks every offset and value. The original four-pair runner rotates the server order. A second experiment puts Apache and both RF1 builds in every order position twice over six fresh topics per server. Source and current RF1 stores can group different numbers of records into a batch on fresh writes. [Original tool and verifier](../fixed-java-rf1-20261203/run.py) · [Three-server crossover](fresh.py) · [Stored batch layouts](fresh-triad-layout.json)
- **Replayed histories.** The current and previous RF1 processes receive byte-identical copies made after the seed server stopped. The single-partition replay rotates through four 4,500-record Java histories over 32 measured rounds. The four-partition replay writes 4,096 distinct 1 KiB values per partition through librdkafka, checks delivery receipts, then reads all 16,384 values over 16 measured rounds per server and page size. The 64 KiB and 1 MiB limits apply per partition. [Collector](../rf1-fetch-readback-20261203/compare.py) · [Multi-partition receipts](multipart-receipts.json) · [Stopped short-history digests](short-disk-sha256.json)
- **Fixed readers.** The 4,500-record study uses histories with 4,500 single-record batches or 70 batches of 64 plus one of 20. The Rust 0.2.2 candidate, Apache Java 4.4.0 and native librdkafka 2.16.0 use direct assignment, a poll cap of 256, CRC checking and full partition, offset and value verification. Python uses the historical librdkafka readback and its 1 MiB per-partition setting. A native application and a Python binding have separate clocks. Each three-server block balances order for each reader, batch layout and page size. Java and native C run in a separate crossover using the same binaries and stopped histories. Compare brokers within each fixed reader. [Reader sources and builds](../capped-consumer-20261204/README.md#what-was-measured) · [Runner](replay.py)
- **Wire time.** The Fetch v6 clock accumulates time from sending each request to receiving its complete reply. It checks the high watermark, partition error, offsets and complete record batches, then matches the concatenated batch SHA-256 against that server's stopped log. Its timer excludes record delivery into an application. [Wire reader](../rf1-fetch-readback-20261203/fetch_v6.py) · [Disk digest check](check_disk.py)

Every peer ran on the same Linux host. Each measured broker used logical CPU 3. Readers and producers used CPU 4. Only one trial sent traffic at a time. Runs used plaintext loopback, one replica, minimum ISR 1, acks=1, one in-flight producer request, no retries, no idempotence and no compression. The RF1 journal synchronized before acknowledgments. Apache used `log.flush.interval.messages=1`. The Java process used a 192–256 MiB broker heap on JDK 21. The RF1 process used one Tokio worker. [Pinned host and executable hashes](identity.json) · [Apache broker settings](../rf1-client-broker-20261203/server.properties) · [Kafka flush setting](https://kafka.apache.org/44/configuration/broker-configs/#brokerconfigs_log.flush.interval.messages)

Median throughput is the median of individual verified scan rates. Failed attempts receive zero throughput credit and remain in the counts. The 120-round tables use empirical scan p50, p95 and p99 on completed attempts. P99 is the second slowest of 120. The 32- and 16-round replay p99 estimates are maxima. Paired 95% intervals resample whole balanced blocks 10,000 times with seed 69. The host, workload scope and sample count constrain every comparison. Remaining qualification includes sustained load beyond cached histories, independent machines and matched replicated, grouped and secure profiles.
[Raw fixed-reader trials](scans.jsonl.gz) · [Java and native C trials](external-scans.jsonl.gz) · [Raw short replay](short.jsonl.gz) · [Raw multi-partition replay](multipart.jsonl.gz)

## Reproduce on Linux

For fresh Java-written readbacks, run all three order phases to balance the first measured peer across process starts. Phase 0 preserves this study’s schedule. [First-history effects, verified tails and commands](../rf1-readback-order-20261204/README.md)

To recompute the tables from the retained trials, run the following from the repository root. This step uses Python's standard library.

```sh
python3 docs/evidence/perf/rf1-release-profile-20261204/report.py
```

For live trials, use Rust 1.100.1, Apache Kafka 4.4.0 with JDK 21, and Python with `confluent-kafka==2.16.2` (librdkafka 2.16.0). Set `KAFKA_DIST` to the extracted Apache distribution. Set `READERS` and `HISTORIES` to the five-reader build and stopped results produced by the capped-consumer comparison. The hardware needs two distinct available logical CPUs and a filesystem supporting directory fsync. [Pinned distributions and reader build commands](../capped-consumer-20261204/README.md#reproduce-the-comparison)

```sh
repo=$PWD
work=$(mktemp -d)
new="$repo/docs/evidence/perf/rf1-release-profile-20261204"
original="$repo/docs/evidence/perf/rf1-fetch-readback-20261203"
historic=5fcc09fdd05e295a56ce4a63e551071cfeca8a20
before=1515722ffb3c08138feb72d38d3f48bc95bce8ac
candidate=e1f5db14dd64af4e5fe438135f3891a001f82bb4
for rev in "$historic" "$before" "$candidate"; do
  mkdir "$work/src-$rev"
  git archive "$rev" partitionline-broker | tar -xf - -C "$work/src-$rev"
  cargo install --locked --path "$work/src-$rev/partitionline-broker" --bin operator \
    --target-dir "$work/build-$rev" --root "$work/install-$rev"
done
old="$work/install-$historic/bin/operator"
prev="$work/install-$before/bin/operator"
next="$work/install-$candidate/bin/operator"
for profile in short multipart; do
  blocks=8
  if [ "$profile" = multipart ]; then blocks=4; fi
  python3 "$original/compare.py" "$KAFKA_DIST" "$old" "$prev" "$next" "$work/$profile" \
    --broker-cpu 3 --client-cpu 4 --profile "$profile" --blocks "$blocks"
done
python3 "$new/replay.py" --kafka "$KAFKA_DIST" --operator "$prev" --candidate "$next" \
  --reader "$READERS/bin/candidate" --results "$HISTORIES" --output "$work/matrix" --broker-cpu 3 --client-cpu 4
python3 "$new/fresh.py" --kafka "$KAFKA_DIST" --before "$prev" --candidate "$next" \
  --output "$work/fresh-triad" --broker-cpu 3 --client-cpu 4
python3 "$new/replay.py" --kafka "$KAFKA_DIST" --operator "$prev" --candidate "$next" \
  --reader "$READERS/bin/candidate" --external-build "$READERS" --readers java native \
  --results "$HISTORIES" --output "$work/external" --broker-cpu 3 --client-cpu 4
python3 "$new/tails.py" --kafka "$KAFKA_DIST" --before "$prev" --candidate "$next" \
  --build "$READERS" --results "$HISTORIES" --output "$work/tails" --broker-cpu 3 --client-cpu 4
python3 "$new/retain.py" "$work" "$work/evidence"
```

The measured candidate came from `cargo package --locked`, followed by `cargo install --locked --path` on the extracted archive. The broker packaging script also checks default and all-feature builds, performs a backup and restore, and compares the recovered journal and metadata. [Package checks](../../../../scripts/broker-package.sh)
