# Kafka read-committed consumer performance and transaction visibility

With the default 32 MiB buffer on one RF1 partition, the Rust candidate verified **6,841,293 records/s** on a 262,144-record committed-isolation scan. The previous Rust client verified 5,665,714 and Java verified 5,175,715. Median time to first delivery was 16.27 ms for Rust and 3.15 ms for Java. The stored data had 64 records per batch and the poll cap was 8,192. [Complete per-client distributions](summary.json) · [Verified source and executables](builds.json)

## Rust, Java and librdkafka on fixed brokers

Each row uses 32 measured scans per reader across two client/broker CPU placements. Values are verified records/s. Ratios use the medians of paired rounds, with 95% intervals from 5,000 seeded, within-placement bootstrap samples. Preceding main was `478e4e43` and the candidate was `79221f4c`. Each public reader manually assigned the same stopped partition, with a 1 MiB Fetch, a 1 MiB partition maximum, 10 ms maximum wait and auto-commit off. [Raw round order, Fetch API versions and offsets](raw.tar.gz)

### `read_committed`

| Broker | Records/batch | Poll cap | Previous Rust | Candidate | Java | librdkafka | Candidate / previous | Candidate / Java | Candidate / librdkafka |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Apache 4.4.0 | 1 | 256 | 1,970,359 | 2,763,018 | 1,786,134 | 2,279,885 | 1.40× (1.13–1.65) | 1.55× (1.16–1.83) | 1.21× (1.03–1.41) |
| Apache 4.4.0 | 1 | 8192 | 2,149,788 | 3,030,079 | 1,821,333 | 2,141,098 | 1.41× (1.29–1.57) | 1.66× (1.15–2.03) | 1.42× (1.23–1.82) |
| Apache 4.4.0 | 64 | 256 | 5,558,811 | 6,086,533 | 3,849,837 | 5,039,917 | 1.09× (1.01–1.21) | 1.58× (1.25–1.91) | 1.21× (1.12–1.34) |
| Apache 4.4.0 | 64 | 8192 | 6,307,954 | 7,602,664 | 5,507,790 | 5,085,141 | 1.21× (1.09–1.35) | 1.38× (1.21–1.99) | 1.50× (1.34–1.65) |
| RF1 | 1 | 256 | 2,227,718 | 3,172,207 | 2,101,761 | 2,480,207 | 1.42× (1.31–1.63) | 1.51× (1.30–2.08) | 1.28× (1.18–1.51) |
| RF1 | 1 | 8192 | 2,310,798 | 3,482,518 | 1,958,242 | 2,467,797 | 1.51× (1.40–1.56) | 1.78× (1.28–2.06) | 1.41× (1.28–1.48) |
| RF1 | 64 | 256 | 4,659,358 | 5,893,428 | 3,787,123 | 5,520,664 | 1.26× (0.91–1.68) | 1.56× (1.13–1.73) | 1.07× (0.83–1.15) |
| RF1 | 64 | 8192 | 5,665,714 | 6,841,293 | 5,175,715 | 5,265,995 | 1.21× (0.98–1.37) | 1.32× (0.93–1.72) | 1.30× (1.09–1.50) |

Rust had higher median throughput than Java in 8/8 cells. Its paired interval cleared equality in 7/8. Against previous Rust, 8/8 medians increased and 6/8 intervals cleared equality. Java delivered the first records sooner in 5/8 cells.

### `read_uncommitted`

| Broker | Records/batch | Poll cap | Previous Rust | Candidate | Java | librdkafka | Candidate / previous | Candidate / Java | Candidate / librdkafka |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Apache 4.4.0 | 1 | 256 | 2,990,094 | 3,188,538 | 1,741,276 | 2,136,788 | 1.07× (0.93–1.17) | 1.83× (1.48–2.00) | 1.49× (1.27–1.71) |
| Apache 4.4.0 | 1 | 8192 | 3,123,199 | 3,119,010 | 1,922,455 | 2,281,684 | 1.00× (0.91–1.09) | 1.62× (1.36–2.01) | 1.37× (1.23–1.55) |
| Apache 4.4.0 | 64 | 256 | 6,733,475 | 6,096,426 | 4,024,771 | 5,020,556 | 0.91× (0.78–1.04) | 1.51× (1.03–1.78) | 1.21× (1.13–1.35) |
| Apache 4.4.0 | 64 | 8192 | 8,153,588 | 7,104,059 | 5,800,011 | 5,203,139 | 0.87× (0.79–1.12) | 1.22× (1.05–1.60) | 1.37× (1.30–1.64) |
| RF1 | 1 | 256 | 3,448,797 | 3,346,997 | 1,805,329 | 2,397,236 | 0.97× (0.86–1.03) | 1.85× (1.54–2.12) | 1.40× (1.28–1.99) |
| RF1 | 1 | 8192 | 3,569,962 | 3,610,072 | 2,070,082 | 2,410,682 | 1.01× (0.95–1.07) | 1.74× (1.48–2.22) | 1.50× (1.35–2.00) |
| RF1 | 64 | 256 | 6,822,512 | 6,464,050 | 3,786,748 | 5,973,278 | 0.95× (0.85–0.99) | 1.71× (1.13–1.84) | 1.08× (0.99–1.15) |
| RF1 | 64 | 8192 | 7,229,857 | 6,825,527 | 5,042,460 | 5,828,714 | 0.94× (0.66–1.03) | 1.35× (0.95–1.54) | 1.17× (0.82–1.32) |

Rust had higher median throughput than Java in 8/8 cells. Its paired interval cleared equality in 7/8. Against previous Rust, 2/8 medians increased and 0/8 intervals cleared equality. Java delivered the first records sooner in 6/8 cells.

## First delivery and full-scan tails

Each entry gives p50 / p95 / p99 in milliseconds. The scan clock includes assignment and every value and offset check. The separate lifecycle clock also includes client setup and shutdown. All four readers’ assignment, poll, first-delivery, scan and lifecycle distributions are available in the machine-readable results. These are single-host sample tails. [Latency and outcome data](summary.json)

| Isolation | Broker | Records/batch | Poll cap | Previous Rust first | Candidate first | Java first | Candidate scan | Java scan |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| committed | Apache 4.4.0 | 1 | 256 | 7.02 / 16.83 / 17.71 | 4.11 / 11.34 / 17.99 | 4.53 / 9.99 / 14.70 | 17.79 / 32.68 / 33.14 | 27.52 / 46.91 / 57.83 |
| committed | Apache 4.4.0 | 1 | 8192 | 6.25 / 15.89 / 20.45 | 4.28 / 8.10 / 10.61 | 5.42 / 14.13 / 37.68 | 16.22 / 25.89 / 28.33 | 26.99 / 57.92 / 91.17 |
| committed | Apache 4.4.0 | 64 | 256 | 17.72 / 30.09 / 40.07 | 15.60 / 31.44 / 33.51 | 3.80 / 13.15 / 15.48 | 43.08 / 74.67 / 85.43 | 68.10 / 205.62 / 316.49 |
| committed | Apache 4.4.0 | 64 | 8192 | 14.59 / 38.23 / 41.46 | 8.89 / 28.31 / 29.73 | 6.51 / 21.62 / 53.19 | 34.48 / 60.42 / 61.97 | 47.60 / 121.01 / 420.90 |
| committed | RF1 | 1 | 256 | 6.32 / 14.04 / 21.67 | 3.91 / 5.51 / 5.71 | 3.16 / 8.95 / 14.02 | 15.52 / 27.87 / 29.14 | 23.41 / 67.03 / 71.21 |
| committed | RF1 | 1 | 8192 | 6.22 / 14.41 / 14.57 | 4.10 / 7.07 / 13.14 | 4.51 / 16.20 / 22.72 | 14.11 / 20.41 / 34.26 | 25.12 / 39.06 / 48.26 |
| committed | RF1 | 64 | 256 | 21.97 / 112.33 / 125.69 | 20.26 / 62.98 / 96.07 | 4.96 / 9.79 / 81.38 | 44.49 / 148.23 / 254.27 | 69.25 / 153.90 / 157.03 |
| committed | RF1 | 64 | 8192 | 19.47 / 53.67 / 64.21 | 16.27 / 35.08 / 79.97 | 3.15 / 43.81 / 56.09 | 38.32 / 275.64 / 284.75 | 50.69 / 108.06 / 130.34 |
| uncommitted | Apache 4.4.0 | 1 | 256 | 3.54 / 6.10 / 7.40 | 3.69 / 6.97 / 7.57 | 3.03 / 8.90 / 11.76 | 15.42 / 24.54 / 26.18 | 28.23 / 48.86 / 68.84 |
| uncommitted | Apache 4.4.0 | 1 | 8192 | 3.83 / 8.71 / 10.13 | 3.81 / 7.07 / 7.66 | 5.75 / 13.91 / 19.36 | 15.76 / 24.55 / 32.04 | 25.58 / 59.32 / 77.05 |
| uncommitted | Apache 4.4.0 | 64 | 256 | 11.13 / 20.53 / 21.38 | 16.47 / 40.59 / 71.73 | 3.76 / 13.03 / 16.42 | 43.00 / 99.03 / 104.58 | 65.20 / 142.26 / 149.32 |
| uncommitted | Apache 4.4.0 | 64 | 8192 | 9.28 / 51.47 / 122.69 | 12.87 / 20.36 / 20.50 | 5.02 / 15.39 / 20.10 | 36.90 / 68.82 / 251.89 | 45.20 / 71.15 / 108.63 |
| uncommitted | RF1 | 1 | 256 | 3.79 / 7.66 / 9.13 | 3.68 / 22.29 / 50.28 | 3.01 / 7.36 / 9.78 | 14.69 / 39.93 / 77.13 | 27.23 / 44.85 / 46.16 |
| uncommitted | RF1 | 1 | 8192 | 3.97 / 7.16 / 12.88 | 3.85 / 5.92 / 10.74 | 5.86 / 12.41 / 104.49 | 13.62 / 24.24 / 33.91 | 23.75 / 55.93 / 268.03 |
| uncommitted | RF1 | 64 | 256 | 15.72 / 132.03 / 191.06 | 16.59 / 158.48 / 169.24 | 2.57 / 7.62 / 9.82 | 40.55 / 230.65 / 238.46 | 69.24 / 135.69 / 141.55 |
| uncommitted | RF1 | 64 | 8192 | 15.99 / 31.16 / 31.39 | 16.62 / 86.71 / 214.23 | 3.41 / 10.50 / 16.01 | 38.41 / 113.90 / 258.12 | 52.00 / 100.39 / 105.38 |

## Progress toward 69× the published Rust client

The denominator is the published 0.2.0 reader on the same fixed history and isolation. Committed pins used four measured attempts per cell before the final candidate build. Uncommitted pins use the earlier six-attempt series. A timeout leaves the whole cell open. [Uncommitted baseline attempts](../consumer-drain-20261204/README.md) · [Committed baseline receipts](raw.tar.gz)

| Isolation | Broker | Records/batch | Poll cap | 0.2.0 verified / attempted | Published pin records/s | 69× target | Candidate / pin |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| committed | Apache 4.4.0 | 1 | 256 | 4 / 4 | 158,320 | 10,924,114 | 17.45× |
| committed | Apache 4.4.0 | 1 | 8192 | 4 / 4 | 99,378 | 6,857,109 | 30.49× |
| committed | Apache 4.4.0 | 64 | 256 | 4 / 4 | 199,631 | 13,774,543 | 30.49× |
| committed | Apache 4.4.0 | 64 | 8192 | 4 / 4 | 215,327 | 14,857,530 | 35.31× |
| committed | RF1 | 1 | 256 | 0 / 4 | incomplete | open | open |
| committed | RF1 | 1 | 8192 | 0 / 4 | incomplete | open | open |
| committed | RF1 | 64 | 256 | 0 / 4 | incomplete | open | open |
| committed | RF1 | 64 | 8192 | 0 / 4 | incomplete | open | open |
| uncommitted | Apache 4.4.0 | 1 | 256 | 6 / 6 | 94,359 | 6,510,779 | 33.79× |
| uncommitted | Apache 4.4.0 | 1 | 8192 | 6 / 6 | 34,632 | 2,389,620 | 90.06× |
| uncommitted | Apache 4.4.0 | 64 | 256 | 6 / 6 | 126,515 | 8,729,530 | 48.19× |
| uncommitted | Apache 4.4.0 | 64 | 8192 | 6 / 6 | 188,205 | 12,986,148 | 37.75× |
| uncommitted | RF1 | 1 | 256 | 1 / 6 | incomplete | open | open |
| uncommitted | RF1 | 1 | 8192 | 0 / 6 | incomplete | open | open |
| uncommitted | RF1 | 64 | 256 | 2 / 6 | incomplete | open | open |
| uncommitted | RF1 | 64 | 8192 | 0 / 6 | incomplete | open | open |

The concurrent 0.2.0 versus candidate comparisons on Apache used 24 matched rounds per cell and isolation level across two placements. The primary frozen pin and this independent concurrent comparison answer different questions about the 69× target. The four RF1 committed pins timed out in all 16 measured attempts.

| Isolation | Records/batch | Poll cap | Concurrent 0.2.0 | Candidate | Candidate / concurrent 0.2.0 |
| --- | ---: | ---: | ---: | ---: | ---: |
| committed | 1 | 256 | 62,322 | 2,874,542 | 46.12× (26.65–55.58) |
| committed | 1 | 8192 | 105,084 | 3,076,685 | 29.28× (18.85–52.27) |
| committed | 64 | 256 | 420,785 | 5,587,681 | 13.28× (8.72–36.26) |
| committed | 64 | 8192 | 272,284 | 6,206,221 | 22.79× (12.88–25.88) |
| uncommitted | 1 | 256 | 80,070 | 3,132,619 | 39.12× (28.81–51.61) |
| uncommitted | 1 | 8192 | 80,493 | 3,269,576 | 40.62× (22.29–52.73) |
| uncommitted | 64 | 256 | 360,978 | 6,451,334 | 17.87× (11.58–48.01) |
| uncommitted | 64 | 8192 | 416,281 | 8,036,739 | 19.31× (9.82–25.24) |

The one-record-batch, uncommitted, 8,192-record poll on Apache reached 90.06× its frozen 0.2.0 pin. The same candidate compared with concurrent 0.2.0 measured 40.62× (22.29–52.73). Both denominators stay visible in the 69× assessment.

## Repeat with an identical candidate executable

Two separate repeats rotated previous Rust and two processes running the same candidate executable. Committed-isolation cells have 40 paired rounds and uncommitted cells have 48. The latter repeat covers both batched poll caps because the RF1 uncommitted, 256-record primary cell was slower than previous Rust. The candidate-to-copy interval measures variation between the two identical builds.

| Isolation | Broker | Records/batch | Poll cap | Candidate / previous | Candidate / identical candidate |
| --- | --- | ---: | ---: | ---: | ---: |
| committed | Apache 4.4.0 | 1 | 256 | 1.49× (1.32–1.60) | 1.07× (0.90–1.16) |
| committed | Apache 4.4.0 | 64 | 8192 | 1.13× (1.00–1.26) | 0.97× (0.86–1.08) |
| committed | RF1 | 1 | 256 | 1.55× (1.42–1.68) | 1.08× (0.97–1.15) |
| committed | RF1 | 64 | 8192 | 1.16× (1.12–1.21) | 1.00× (0.97–1.05) |
| uncommitted | Apache 4.4.0 | 64 | 256 | 0.99× (0.95–1.05) | 0.91× (0.87–0.96) |
| uncommitted | Apache 4.4.0 | 64 | 8192 | 0.99× (0.97–1.04) | 0.97× (0.92–1.03) |
| uncommitted | RF1 | 64 | 256 | 0.99× (0.98–1.01) | 1.01× (0.99–1.04) |
| uncommitted | RF1 | 64 | 8192 | 0.99× (0.97–1.03) | 0.99× (0.97–1.01) |

The RF1 uncommitted 256-record poll on 64-record batches measured 0.95× (0.85–0.99) against preceding Rust in the primary series. The independent repeat measured 0.99× (0.98–1.01). The two identical candidate processes measured 1.01× (0.99–1.04).

## Kafka protocol versions on the measured listeners

Stock Apache advertised 77 API keys and the fixed RF1 operator advertised 7. All four primary captures agreed. Clients chose among the versions offered by each server. The timed reads exercise assignment, ListOffsets and Fetch on ordinary data. Topic creation and population precede timing. The live transaction check requires Apache’s coordinator. [Kafka wire protocol](https://kafka.apache.org/44/design/protocol/) · [Behavior and operational support](../../../support.md#what-the-standalone-broker-accepts)

| API | Key | RF1 advertised min–max | Apache 4.4.0 advertised min–max |
| --- | ---: | ---: | ---: |
| Produce | 0 | 3–13 | 0–13 |
| Fetch | 1 | 4–6 | 4–18 |
| ListOffsets | 2 | 1–3 | 1–11 |
| Metadata | 3 | 0–13 | 0–13 |
| ApiVersions | 18 | 0–4 | 0–5 |
| CreateTopics | 19 | 2–4 | 2–7 |
| DeleteTopics | 20 | 1–6 | 1–6 |

## What changed in the consumer

When an uncompressed ordinary batch has short keys and no headers or relevant abort intervals, a committed consumer can visit its records without first allocating a decoded record vector. The direct visitor checks the batch header and every returned offset against the high watermark and last stable offset. With the default retention budget, a complete uncompressed frame provides a conservative upper bound on its payload. Near the limit the full decoder computes the exact charge. The first valid batch retains its existing progress guarantee. [Consumer implementation](../../../../src/consumer.rs) · [Wire and memory limit regressions](../../../../tests/fetch_buffer_budget.rs)

The packaged, unpublished 0.2.2 predecessor at `478e4e43` reproduced a cursor of 11 after reading actual offsets 0 and 1 from a compacted batch with a preserved end of 11 and a broker last stable offset of 4. The candidate leaves the cursor at 4 and later delivers 11 when the boundary advances. An explicit seek to 8 waits at 8. A separate irregular batch advertises an end of 2 and contains offsets 0 and 5. The candidate returns only 0 until 5 becomes stable. Its three-batch, five-byte retention test also checks every delivered offset and the pending-byte gauge across four capped polls using one wire Fetch. [Compacted ranges and future seek](../../../../tests/consumer_fetch_semantics.rs) · [Kafka consumer isolation and poll configuration](https://kafka.apache.org/44/configuration/consumer-configs/#consumerconfigs_isolation.level)

## Real open, aborted and committed transactions

A transactional producer wrote two records at offsets 6 and 7, then an ordinary producer wrote offset 8. Rust, Java 4.4.0 and librdkafka 2.16.0 each observed the following visibility windows against stock Apache. The Rust probe kept one connection and its assignment through both phases and returned at most two records per poll. Java and librdkafka replayed each complete window independently. All three checked values and offsets. Java and Rust also checked end offsets and positions. Rust checked its fetch cursor, empty polls and pending bytes. [Transaction receipts](transaction-receipt.json) · [Apache consumer implementation](https://github.com/apache/kafka/blob/4.4.0/clients/src/main/java/org/apache/kafka/clients/consumer/internals/CompletedFetch.java)

| Log state | Isolation | Visible end | Visible data offsets |
| --- | --- | ---: | --- |
| transaction open | read_committed | 6 | 0, 1, 2, 3, 4, 5 |
| transaction open | read_uncommitted | 9 | 0, 1, 2, 3, 4, 5, 6, 7, 8 |
| aborted then committed | read_committed | 15 | 0, 1, 2, 3, 4, 5, 8, 10, 11, 12, 14 |
| aborted then committed | read_uncommitted | 15 | 0, 1, 2, 3, 4, 5, 6, 7, 8, 10, 11, 12, 14 |

The producer’s EndTxn acknowledgement can precede the partition marker. The fixture waits for a committed ListOffsets response before appending the next ordinary record. This fixes marker order and keeps the expected offsets independent of scheduling. The long throughput histories contain ordinary records. Transactions here establish visibility behavior on Apache. The standalone RF1 broker’s transaction coordinator remains a production gap. [Live fixture](transactions.py) · [Current broker API support](../../../support.md#what-the-standalone-broker-accepts)

## Broker throughput with the original external reader

The fixed Java producer and original Python/librdkafka verifier delivered **918,683 records/s on RF1 versus 619,644 on Apache 4.4.0**. Each of six fresh histories per process contained 4,500 verified records. The Java producer used the original settings on each server. Its actual stored batch layouts varied across the fresh histories and are retained in the raw archive. The identical RF1 operator in the second process slot measured 765,220. The paired RF1/Apache ratio was 1.48× (1.15–4.79). The original RF1 pin was 95,632 and the historical Apache reference was 488,934. The current run reaches **9.61×** the RF1 pin, with another **7.18×** needed for 6,598,608. The target allows 0.682 ms for this entire scan. [Rates, scan p95/p99 and Java producer ack p99](broker.json) · [Original configuration](../fixed-java-rf1-20261203/README.md)

## Scope and remaining work

The primary series completed 2,048 measured scans across 16 cells. The confirmation completed 384 and the identical-binary repeat completed 1,056. The large history contains 262,144 records and the one-record-batch history contains 49,152. Both use one warm plaintext partition, RF1 and acks=1 during seeding, no compression, no retries and one in-flight request. Both servers synchronize the seeded writes. Kafka's leader epoch is excluded from the comparison of otherwise identical stored batch bytes. Each primary cell had two warmups per placement. Executables were pinned on one Linux x86_64 host. [Checksums and raw members](raw-sha256.json) · [Seed and byte verifier](../rf1-catchup-20261204/prepare.py)

The earlier profile decoded 81,792 records before an 8,192-record poll. This change reduces the work per eligible record. A resumable decoder still needs to preserve immediate error reporting, byte limits, cursor and commit semantics, seek/pause, and Fetch counts while bringing first delivery closer to Java. Batches with long keys or headers can fall back after a partial visit. Their throughput, compressed payloads, authenticated connections, groups, replication, concurrent writers and independent hardware need separate comparative cells. [Earlier first-delivery profile](../first-delivery-20261204/README.md#where-first-delivery-spends-time) · [Production and performance roadmap](../../../plan/next-work.md#wire-and-recovery-priorities)

## Reproduce the measurements

Run from the repository root. The raw archive contains the timing and client outcome of each scan, its round and order, the stopped-history hashes, the measured executables, advertised protocol versions and the original broker verifier results. These commands need Python 3.11 or later and its standard library.

```sh
d=docs/evidence/perf/stable-fetch-20261204
w=$(mktemp -d)
tar -xzf "$d/raw.tar.gz" -C "$w"
python3 -B "$d/summarize.py" "$w" "$w/summary.json"
cmp "$d/summary.json" "$w/summary.json"
python3 -B "$d/../rf1-catchup-20261204/report.py" "$w" --fresh > "$w/broker.json"
cmp "$d/broker.json" "$w/broker.json"
cmp "$d/transaction-receipt.json" "$w/transactions/transaction-receipt.json"
```

For a live run use Linux, Rust 1.100.1, JDK 21, Apache Kafka 4.4.0, Python 3.12, confluent-kafka 2.16.2 and librdkafka 2.16.0. Set `KAFKA_DIST`, `RDKAFKA_INCLUDE` and `RDKAFKA_LIBRARY` to the distribution directory, header directory and exact shared library. Set `OPERATOR` to the locked, release-built RF1 operator from `96b3e6d6`. The run used CPU pairs 3/4 and 0/1. Select equivalent available pairs on the replay host. [Peer dependencies](../client-fetch-pages-20261203/README.md#reproduce-on-linux) · [Build the operator](../rf1-catchup-20261204/README.md#reproduce) · [Source archives, compiler and binary hashes](builds.json)

```bash
d=docs/evidence/perf/stable-fetch-20261204
drivers=docs/evidence/perf/client-fetch-pages-20261203
w=$(mktemp -d)
curl -fsSL https://static.crates.io/crates/partitionline/partitionline-0.2.0.crate -o "$w/published.crate"
for pair in 'before 478e4e436602572a1755385fe976abb1ff99b74a' 'candidate 79221f4c4536c22c23a7d12487c73a97b24d0159'; do
  read -r name revision <<< "$pair"
  git worktree add --detach "$w/$name-src" "$revision"
  cargo package --locked --no-verify --manifest-path "$w/$name-src/Cargo.toml" --target-dir "$w/package-$name"
  cp "$w/package-$name/package/partitionline-0.2.2.crate" "$w/$name.crate"
done
for name in published before candidate; do
  python3 -B "$d/build.py" --drivers "$drivers" --output "$w/readers" --target "$w/build" \
    rust --name "$name" --archive "$w/$name.crate"
done
python3 -B "$d/build.py" --drivers "$drivers" --output "$w/readers" --target "$w/build" \
  peers --kafka "$KAFKA_DIST" --include "$RDKAFKA_INCLUDE" --librdkafka "$RDKAFKA_LIBRARY"
python3 -B "$d/../rf1-catchup-20261204/prepare.py" --kafka "$KAFKA_DIST" --operator "$OPERATOR" \
  --output "$w/seed" --broker-cpu 3 --client-cpu 4

run_series() {
  python3 -B "$d/run.py" --results "$w/seed" --output "$w/$1" --kafka "$KAFKA_DIST" \
    --operator "$OPERATOR" --readers "$w/readers" --isolation "$2" --mode "$3" \
    --phase "$4" --rounds "$5" --warmups "$6" --broker-cpu "$7" --client-cpu "$8" "${@:9}"
}
run_series pin read_committed pin 0 4 1 0 1
for placement in 0 1; do
  if [[ $placement == 0 ]]; then levels='read_committed read_uncommitted'; bc=3; cc=4; else levels='read_uncommitted read_committed'; bc=0; cc=1; fi
  for level in $levels; do run_series "$level-$placement" "$level" compare "$placement" 16 2 "$bc" "$cc"; done
done
for placement in 0 1; do
  if [[ $placement == 0 ]]; then bc=3; cc=4; else bc=0; cc=1; fi
  run_series "repeat-$placement" read_committed repeat "$placement" 20 2 "$bc" "$cc"
  run_series "confirm-$placement" read_committed confirm "$placement" 12 2 "$bc" "$cc"
  run_series "concurrent-uncommitted-$placement" read_uncommitted confirm "$placement" 12 2 "$bc" "$cc"
  run_series "batched-$placement" read_uncommitted repeat "$placement" 24 2 "$bc" "$cc" --batched-repeat
done
python3 -B "$d/summarize.py" "$w" "$w/summary.json"
python3 -B "$d/../rf1-release-profile-20261204/fresh.py" --kafka "$KAFKA_DIST" \
  --before "$OPERATOR" --candidate "$OPERATOR" --output "$w/fresh" --broker-cpu 0 --client-cpu 1
python3 -B "$d/../rf1-catchup-20261204/report.py" "$w" --fresh
```

To verify transactions with the same public crate, use a fresh output and return to the repository root for the commands below. The probe has a separate locked dependency tree. It uses stock Java and librdkafka as independent readers.

```bash
python3 -B "$d/build_transaction.py" --archive "$w/candidate.crate" --kafka "$KAFKA_DIST" \
  --output "$w/probe" --target "$w/probe-target"
python3 -B "$d/transactions.py" --results "$w/seed" --output "$w/transactions" --kafka "$KAFKA_DIST" \
  --operator "$OPERATOR" --reader "$w/probe/transaction-reader" --java "$w/probe/java" --broker-cpu 3 --client-cpu 4
cargo test --locked --test consumer_fetch_semantics committed_compacted_fetch_keeps_the_cursor_within_the_stable_range
cargo test --locked --test fetch_buffer_budget stable_committed_batches_charge_payload_at_the_retention_boundary
```

The preliminary archive at `858f4685` enabled direct visiting only with an unlimited decoded buffer. Its 2,048 four-reader scans and its published-client confirmation are retained under `intermediate/`. To replay that comparison, substitute its source for the candidate in a fresh directory. The final four-reader matrices use the public 32 MiB default. Compression, headers, active abort intervals and tight retention boundaries still use the full decoder. [Consumer retention contract](../../../resource-contract.md#consumer)
