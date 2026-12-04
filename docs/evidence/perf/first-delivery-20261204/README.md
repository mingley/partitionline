# Kafka consumer first delivery and complete RF1 readback

The 0.2.2 Rust client transfers a decoded page directly into an empty queue when one partition is assigned. On RF1 with 64 records per batch, a 1 MiB Fetch and an 8,192-record poll limit, first delivery took **16.81 ms**, versus **21.93 ms** on preceding main and **3.87 ms** in Java. The full Rust scan verified all 262,144 values and offsets at **6,798,136 records/s**, versus 5,581,817 in Java. The batch layout, Fetch sizes and visibility rules were identical. [Consumer implementation](../../../../src/consumer.rs) · [Source and executable identities](builds.json)

## Client throughput with each broker fixed

Each entry is the median of 48 complete scans, 24 on each of two CPU placements. Ratios use rates from matched rounds. Parentheses give 95% within-placement paired bootstrap intervals from 5,000 resamples. Times start before manual assignment and include value and offset checks. Times end at the last check for throughput and the first nonempty poll for first delivery. [All cells including assignment, first-delivery, poll, full-scan and lifecycle p50/p95/p99](summary.json)

| Broker | Records/batch | Poll limit | Prior Rust records/s | 0.2.2 records/s | Java records/s | librdkafka records/s | 0.2.2 / prior Rust | 0.2.2 / Java | 0.2.2 / librdkafka |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Apache 4.4.0 | 1 | 256 | 2,749,905 | 3,039,465 | 1,875,187 | 2,058,862 | 1.11× (1.02–1.22) | 1.62× (1.38–2.02) | 1.48× (1.34–1.61) |
| Apache 4.4.0 | 1 | 8192 | 2,862,526 | 3,121,280 | 2,086,929 | 2,342,420 | 1.09× (0.94–1.27) | 1.50× (1.24–1.99) | 1.33× (1.13–1.57) |
| Apache 4.4.0 | 64 | 256 | 4,806,198 | 5,999,795 | 4,625,803 | 5,014,836 | 1.25× (1.10–1.35) | 1.30× (0.98–1.68) | 1.20× (1.08–1.34) |
| Apache 4.4.0 | 64 | 8192 | 5,180,191 | 7,235,337 | 4,878,704 | 5,052,859 | 1.40× (1.26–1.47) | 1.48× (1.16–1.85) | 1.43× (1.32–1.50) |
| RF1 | 1 | 256 | 2,816,962 | 3,184,525 | 1,912,990 | 2,065,945 | 1.13× (1.05–1.31) | 1.66× (1.44–1.99) | 1.54× (1.35–1.89) |
| RF1 | 1 | 8192 | 2,984,107 | 3,430,954 | 2,098,509 | 2,249,693 | 1.15× (1.08–1.20) | 1.63× (1.40–1.81) | 1.53× (1.42–1.76) |
| RF1 | 64 | 256 | 4,311,956 | 5,564,963 | 4,250,157 | 5,081,043 | 1.29× (1.16–1.51) | 1.31× (0.96–1.68) | 1.10× (1.01–1.28) |
| RF1 | 64 | 8192 | 4,959,062 | 6,798,136 | 5,581,817 | 4,995,863 | 1.37× (1.25–1.52) | 1.22× (1.05–1.61) | 1.36× (1.26–1.48) |

Rust had higher median full-scan throughput than Java in 8 of 8 cells. The paired intervals excluded equality in 6. Java had lower median first-delivery latency in 7 cells.

## Time to the first records and scan tails

Each latency cell lists p50 / p95 / p99 in milliseconds. The same external process, settings and fixed broker were used for each reader's repeated scans. Sample tails describe this host and workload.

| Broker | Records/batch | Poll limit | Prior Rust first | 0.2.2 first | Java first | 0.2.2 complete scan | Java complete scan |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Apache 4.4.0 | 1 | 256 | 4.35 / 6.75 / 14.18 | 3.83 / 8.65 / 11.23 | 3.31 / 10.41 / 13.31 | 16.17 / 23.34 / 29.62 | 26.22 / 48.68 / 63.77 |
| Apache 4.4.0 | 1 | 8192 | 4.35 / 8.16 / 12.39 | 4.01 / 6.97 / 10.85 | 4.87 / 10.67 / 18.54 | 15.75 / 22.73 / 29.21 | 23.55 / 53.58 / 191.99 |
| Apache 4.4.0 | 64 | 256 | 16.22 / 28.47 / 86.86 | 16.49 / 58.47 / 277.40 | 4.08 / 10.55 / 14.49 | 43.69 / 98.86 / 388.53 | 56.68 / 146.26 / 381.59 |
| Apache 4.4.0 | 64 | 8192 | 16.49 / 29.85 / 34.30 | 15.12 / 28.11 / 30.23 | 4.52 / 22.90 / 32.81 | 36.23 / 53.41 / 59.23 | 53.73 / 121.94 / 256.41 |
| RF1 | 1 | 256 | 4.56 / 9.43 / 22.82 | 3.94 / 7.85 / 13.98 | 3.24 / 6.35 / 14.22 | 15.44 / 24.44 / 26.83 | 25.70 / 46.33 / 185.94 |
| RF1 | 1 | 8192 | 4.54 / 10.26 / 11.58 | 4.04 / 6.30 / 11.72 | 3.88 / 16.30 / 28.51 | 14.33 / 24.74 / 28.73 | 23.42 / 53.77 / 72.30 |
| RF1 | 64 | 256 | 22.03 / 57.88 / 109.43 | 20.16 / 39.26 / 79.27 | 3.20 / 10.29 / 17.42 | 47.11 / 97.40 / 250.04 | 61.75 / 154.08 / 377.74 |
| RF1 | 64 | 8192 | 21.93 / 55.15 / 57.09 | 16.81 / 34.94 / 53.89 | 3.87 / 10.93 / 18.45 | 38.56 / 85.77 / 380.37 | 47.02 / 130.68 / 605.34 |

## Progress against the published Rust client

Client goals use prospective 0.2.0 pins from the same two stopped histories. The RF1 series with timeouts remain incomplete. Each ratio below uses the original pin as its denominator. The final comparison also measures preceding main concurrently. [Original 0.2.0 attempts and raw rows](../consumer-drain-20261204/README.md)

| Broker | Records/batch | Poll limit | 0.2.0 verified / attempted | Published pin records/s | 69× target records/s | 0.2.2 / pin |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Apache 4.4.0 | 1 | 256 | 6 / 6 | 94,359 | 6,510,779 | 32.21× |
| Apache 4.4.0 | 1 | 8192 | 6 / 6 | 34,632 | 2,389,620 | 90.13× |
| Apache 4.4.0 | 64 | 256 | 6 / 6 | 126,515 | 8,729,530 | 47.42× |
| Apache 4.4.0 | 64 | 8192 | 6 / 6 | 188,205 | 12,986,148 | 38.44× |
| RF1 | 1 | 256 | 1 / 6 | incomplete | open | open |
| RF1 | 1 | 8192 | 0 / 6 | incomplete | open | open |
| RF1 | 64 | 256 | 2 / 6 | incomplete | open | open |
| RF1 | 64 | 8192 | 0 / 6 | incomplete | open | open |

The two-reader confirmation reran the published 0.2.0 and candidate executables on Apache. It contains 256 scans across four cells, with 32 matched rounds per cell across both placements. The earlier RF1 timeouts stay in the denominator of the prospective pin inventory.

| Records/batch | Poll limit | Concurrent 0.2.0 records/s | 0.2.2 records/s | 0.2.2 / concurrent 0.2.0 |
| ---: | ---: | ---: | ---: | ---: |
| 1 | 256 | 94,150 | 2,896,347 | 30.76× (20.14–43.18) |
| 1 | 8192 | 72,847 | 2,851,359 | 39.14× (29.79–51.08) |
| 64 | 256 | 328,233 | 5,578,371 | 17.00× (11.89–23.18) |
| 64 | 8192 | 313,666 | 6,506,657 | 20.74× (10.19–28.62) |

On Apache with one record per batch and an 8,192-record cap, the candidate reached 90.13× the prospective 0.2.0 pin. The concurrent comparison measured 39.14× (29.79–51.08) against the same published version. Retain both denominators when assessing the 69× goal.

## Where first delivery spends time

A separate release build recorded the number of decoded records, time applying the Fetch body, time staging the page, and time staging plus draining its first poll. Both builds decoded 81,792 records before returning 8,192. Median queue staging fell from **4.82 ms to 3.3 µs**. Applying the decoded response still took 15.51 ms. The instrumented clocks include 12 measured scans per cell. Public throughput and tail results use separate executables. [Diagnostic harness](profile.py) · [Changes inserted into extracted source](instrument.py)

The consumer keeps the same decoded allocation, its broker fetch cursor, and a separate delivered position for commits. Its buffer charge includes keys, values and headers. The per-topic byte metric counts keys and values. A wire fixture exercises both isolation levels, checks the exact counters and verifies that three capped polls use one Fetch. A second regression reproduces a retained batch spanning a high watermark of 3. The old client returned offsets 2, 3 and 4 while replaying buffered data. The fixed client returns 2, then obtains 3 and 4 from the next response once the watermark reaches 5. [Capped poll and offset tests](../../../../tests/consumer_fetch_semantics.rs) · [Retained-batch watermark and memory tests](../../../../tests/fetch_buffer_budget.rs)

Apache Java keeps an iterator over a completed partition fetch between polls. A follow-up for Rust can test materializing only the next poll's records while retaining the complete batch boundaries and its broker watermarks. Acceptance includes compacted offsets, corrupted or compressed batches, aborted transactions, seek, pause/resume, delivered commits, unchanged Fetch count and the full-scan tails in this table. [Apache Kafka consumer configuration](https://kafka.apache.org/44/configuration/consumer-configs/#consumerconfigs_max.poll.records) · [Kafka 4.4.0 CompletedFetch](https://github.com/apache/kafka/blob/4.4.0/clients/src/main/java/org/apache/kafka/clients/consumer/internals/CompletedFetch.java)

## Broker throughput with the original external reader

Six fresh Java-produced histories per server used the original Python/librdkafka verifier. Each scan verified 4,500 payloads, offsets and partition identity. Both RF1 process slots used the same operator binary. RF1 measured **1,061,165 records/s** in the designated candidate slot and 1,081,110 in the identical-binary control. Apache Kafka 4.4.0 reached **473,936**. The RF1-to-Apache point ratio was 2.24×. The original RF1 pin of 95,632 requires **6,598,608 verified records/s** for 69×. This run reached **11.10×** and needs another **6.22×**. The historical Apache reference was 488,934 records/s. [Fresh rates, scan p95/p99, producer ack p99 and paired intervals](broker.json) · [Original verifier](../fixed-java-rf1-20261203/README.md)

## Scope and reproduction

All runs used one Linux machine, two CPU placements, RF1, warm plaintext, manual assignment, read-uncommitted isolation, disabled auto-commit, uncompressed records, 1 MiB Fetch and partition limits, and 10 ms broker wait. Per-scan client creation and watermark discovery preceded the timed assignment. SHA-256 checks on both stopped stores verified matching Kafka batch layouts before replay. The single-record history contained 49,152 records and the 64-record-batch history contained 262,144. There were two warmups per cell and placement. The primary final-code series completed 1,536 measured scans. The queue-only comparison completed 1,024 scans, its A/B/A repeat completed 768, and the preliminary unchanged-reader comparison completed 256. [Peer API versions, exact binaries, round order, poll timings and layout hashes](raw.tar.gz) · [Archive and member SHA-256](raw-sha256.json)

An earlier four-run comparison carried an instrumented baseline under the candidate label. All 1,792 timed scans from that build are retained under `excluded/` and excluded from the results. The accepted builds check Cargo's fresh flags, library and driver paths, executable hashes, and diagnostic marker. The final comparison builds both release archives with the same driver name. These results cover one host. Replicated writes, authenticated consumers, group rebalances, cold reads, concurrent producers and independent-hardware qualification remain open. [Kafka broker and client readiness](../../../plan/next-work.md#wire-and-recovery-priorities)

Recompute the tables with Python 3.11+ and the checked-in evidence. The summary checks every expected case, paired round and scan count. The original broker report checks all six rounds for each process slot.

```sh
d=docs/evidence/perf/first-delivery-20261204
work=$(mktemp -d)
tar -xzf "$d/raw.tar.gz" -C "$work"
python3 -B "$d/summarize.py" "$work" "$work/summary.json"
cmp "$d/summary.json" "$work/summary.json"
python3 -B "$d/../rf1-catchup-20261204/report.py" "$work" --fresh > "$work/broker.json"
cmp "$d/broker.json" "$work/broker.json"
```

For a new run, use Rust 1.100.1, Apache Kafka 4.4.0, and the [Java and librdkafka 2.16.0 public-reader build](../client-fetch-pages-20261203/README.md#reproduce-on-linux). Set `PEERS` to its output, `KAFKA_DIST` to the Kafka distribution and `OPERATOR` to the fixed release-built RF1 binary. Install the Python confluent-kafka version from that peer build in the measurement environment. Package `88b3fb4f` and `e6ebb895` with `cargo package --locked --no-verify` in separate clean checkouts. Set `BEFORE_CRATE` and `CANDIDATE_CRATE` to those archives. Use separate outputs for each phase and run them serially.

```sh
d=docs/evidence/perf/first-delivery-20261204
w=$(mktemp -d)
python3 -B "$d/build.py" --before "$BEFORE_CRATE" --candidate "$CANDIDATE_CRATE" \
  --output "$w/readers" --target "$w/target" --profiles
python3 -B "$d/../rf1-catchup-20261204/prepare.py" --kafka "$KAFKA_DIST" \
  --operator "$OPERATOR" --output "$w/seed" --broker-cpu 3 --client-cpu 4
for phase in 0 1; do
  if [ "$phase" = 0 ]; then bc=3; cc=4; else bc=0; cc=1; fi
  python3 -B "$d/../consumer-drain-20261204/measure.py" --history single --mode compare \
    --build "$PEERS" --clients "$w/readers" --kafka "$KAFKA_DIST" --operator "$OPERATOR" \
    --results "$w/seed" --output "$w/release-$phase" --phase "$phase" \
    --rounds 24 --warmups 2 --broker-cpu "$bc" --client-cpu "$cc"
done
python3 -B "$d/profile.py" --results "$w/seed" --output "$w/profile" --kafka "$KAFKA_DIST" \
  --operator "$OPERATOR" --before "$w/readers/bin/profile-before" --candidate "$w/readers/bin/profile-candidate" \
  --rounds 12 --broker-cpu 3 --client-cpu 4
python3 -B "$d/../rf1-release-profile-20261204/fresh.py" --kafka "$KAFKA_DIST" \
  --before "$OPERATOR" --candidate "$OPERATOR" --output "$w/fresh" --broker-cpu 0 --client-cpu 1
```

To reproduce the intermediate queue-only comparison, build `08afd4e2` as the candidate and use 16 rounds in `compare` and 32 in `repeat` at both placements. The diagnostic rows in this archive used that intermediate change. The final matrix includes the watermark repair. [Pinned source and build hashes](builds.json)

For the concurrent published confirmation, build the tagged 0.2.0 archive using the [public baseline driver](../consumer-drain-20261204/build.sh), place its executable at `$w/readers/bin/published`, and rerun `measure.py` with `--mode confirm --rounds 16` on each placement. This compares two Rust readers on Apache; every original RF1 timeout remains in the pin inventory.
