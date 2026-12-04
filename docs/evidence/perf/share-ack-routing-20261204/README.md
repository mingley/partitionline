# Kafka share consumers with broker-confirmed acknowledgements

On stock Apache Kafka 4.4.0, the Rust 0.2.2 candidate polled, checked and acknowledged 1,024-record windows at **199,798 records/s**. Apache Java reached **101,786**, the preceding Partitionline build **210,723** and the published-only pin **227,453**. All 1,152 comparison windows succeeded. Each group's acknowledged history survived a stopped-and-restarted broker. The target for this cell is **15,694,257 records/s**. [Source change](https://github.com/mingley/partitionline/commit/f73f32ba9d72ade51adb84d7c84299e535d319e1) · [Source packages and executable hashes](study.json)

## Ordinary ShareFetch and confirmed ACCEPT

Median verified records/s from the first public poll through byte and offset verification and the last confirmed acknowledgement. Each client ran 96 measured windows per size across two fresh Kafka histories. Before starting those comparisons we ran four independent instances of the published 0.2.0 crate on two separate fresh brokers, verified 192 windows per size and froze the rounded medians. Each target equals 69 times its frozen pin. [Published pins](pins.json) · [Per-phase medians, tails and paired intervals](public.json)

| Records | 0.2.0 pin | 69× target | 0.2.0 in comparison | Previous main | Candidate | Apache Java | Candidate / pin | Candidate / Java |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 268 | 18,492 | 243 | 243 | 249 | 127 | 0.93× | 1.96× |
| 64 | 15,688 | 1,082,472 | 15,061 | 15,397 | 16,185 | 7,964 | 1.03× | 2.03× |
| 1,024 | 227,453 | 15,694,257 | 209,252 | 210,723 | 199,798 | 101,786 | 0.88× | 1.96× |

Across the three windows the paired 95% throughput intervals against previous main all included 1. At 1,024 records the candidate's p99 was **30.96 ms**, versus **22.21 ms** previously and **10.57 ms** for the published crate. Window clocks include natural client scheduling, decoding, checksum work, application checks and broker replies. The ack clock covers Rust `ShareGroup::accept` or Java's per-record `acknowledge(ACCEPT)` and `commitSync` with checked partition results. [Apache Java share-consumer semantics](https://kafka.apache.org/44/javadoc/org/apache/kafka/clients/consumer/KafkaShareConsumer.html)

| Records | Client | p50 ms | p95 ms | p99 ms | Confirmed ack p50 ms |
| ---: | --- | ---: | ---: | ---: | ---: |
| 1 | published | 4.11 | 10.38 | 15.01 | 2.88 |
| 1 | before | 4.12 | 10.68 | 19.90 | 2.81 |
| 1 | candidate | 4.01 | 9.20 | 13.92 | 2.78 |
| 1 | java | 7.87 | 13.87 | 21.18 | 4.41 |
| 64 | published | 4.25 | 8.02 | 13.89 | 2.79 |
| 64 | before | 4.16 | 9.09 | 11.11 | 2.81 |
| 64 | candidate | 3.95 | 7.21 | 9.47 | 2.80 |
| 64 | java | 8.04 | 16.70 | 26.65 | 4.34 |
| 1,024 | published | 4.89 | 10.27 | 10.57 | 3.17 |
| 1,024 | before | 4.86 | 9.24 | 22.21 | 2.97 |
| 1,024 | candidate | 5.13 | 11.26 | 30.96 | 3.37 |
| 1,024 | java | 10.06 | 25.86 | 39.91 | 5.94 |

### 1,024-record tail repeat

Two more fresh Kafka directories used 256 measured windows per client per directory (2,048 calls). The second directory rotated group identities by two slots. Peer order stayed balanced and the group-state restart checks still applied. The candidate / prior median rate was 1.00× (paired 95% 0.95–1.05). Its p99 / published p99 was 1.03× (0.81–1.19). The candidate / previous-main p99 ratio was 0.87× (0.32–1.07). [All ratios, intervals, acknowledgement times and phase medians](tail.json)

| Client | Median records/s | p50 ms | p95 ms | p99 ms |
| --- | ---: | ---: | ---: | ---: |
| published | 276,753 | 3.70 | 8.95 | 11.16 |
| before | 285,054 | 3.59 | 8.54 | 13.22 |
| candidate | 285,897 | 3.58 | 9.33 | 11.50 |
| java | 160,221 | 6.39 | 15.81 | 23.33 |

## Fragmented acquisitions and executor time

Before the fix an indexed range ending at `i64::MAX` lost the last offset when it followed a full 1,024-entry scan. A long one-leader lookup could also occupy one executor poll for the whole operation. The client now walks the ordered acquisition index directly, yields after each 1,024 visited runs when more work remains, and completes on the inclusive last offset. A unit test checks the boundary with one and two owning brokers and observes a pending poll without relying on a clock.

The real redelivery history uses the public Rust client on Apache. It acquires 1,025 records, releases the 513 at even positions and retains the other 512. It reacquires the released records with delivery count 2, verifies all original bytes and alternating counts, and accepts the entire contiguous range. Eight windows verified **8,200 unique records, 4,104 redeliveries** and zero residual client locks. After restart an independent Java consumer's first available record was offset 8,200. This checks the fragmented public path at ordinary offsets. The signed-offset boundary is covered by the deterministic unit test. [Public redelivery driver](fragment.rs) · [Raw verification](raw.tar.gz)

An instrumented release build separately calls the production lookup on a prebuilt map with one acquisition run per offset. For 200,000 fully covered runs the old path requested **6,393,600 allocator bytes in 1,763 calls**. The candidate requested zero and returned to the runtime in 196 polls. Its 99th-percentile longest poll fell from **2.987 ms to 0.207 ms**. Its median total lookup time rose from **0.913 ms to 1.002 ms**. The table pairs previous main / candidate. These clocks include the poll instrumentation and exclude record decoding, networking and Kafka persistence. [All successful and missing-range trials](private.json)

| Acquired runs | Allocation calls | Executor polls | Total median μs | Longest poll p99 μs |
| ---: | ---: | ---: | ---: | ---: |
| 1 | 1 / 0 | 1 / 1 | 0.31 / 0.25 | 1.81 / 1.31 |
| 1,025 | 10 / 0 | 1 / 2 | 4.62 / 4.77 | 21.95 / 17.58 |
| 32,768 | 288 / 0 | 1 / 32 | 129.51 / 163.07 | 565.69 / 84.89 |
| 200,000 | 1,763 / 0 | 1 / 196 | 913.43 / 1,001.79 | 2,987.45 / 206.51 |

## Reproduce

Use a Linux checkout, stable Rust, JDK 21, Apache Kafka 4.4.0, and Python with confluent-kafka 2.16.2 and librdkafka 2.16.0. Run from the repository root. Set `KAFKA_DIST` to the unpacked distribution, `WORK` to an empty absolute directory and `PUB`, `PREV`, `CAND` to the three extracted Cargo packages in [study.json](study.json). Download the 0.2.0 archive from crates.io. To recreate each other archive, use a clean checkout at the listed commit, run `cargo package --locked --no-verify` and extract the resulting tarball. Select allowed logical CPUs with `--client-cpu` and `--broker-cpu`. The defaults are client 4 and broker 2,3.

```sh
D=docs/evidence/perf/share-ack-routing-20261204
python3 "$D/build.py" --kafka "$KAFKA_DIST" --out "$WORK/apps"   --library published "$PUB" --library before "$PREV" --library candidate "$CAND" --fragment "$CAND"
for phase in 0 1; do
  python3 "$D/run.py" --kafka "$KAFKA_DIST" --build "$WORK/apps" --out "$WORK/pin-$phase" --pin --rounds 24 --shift "$phase"
done
python3 "$D/summarize.py" freeze "$WORK/new-pins.json" "$WORK/pin-0" "$WORK/pin-1"
for phase in 0 1; do
  python3 "$D/run.py" --kafka "$KAFKA_DIST" --build "$WORK/apps" --out "$WORK/comparison-$phase" --rounds 48 --shift "$phase"
  python3 "$D/run.py" --kafka "$KAFKA_DIST" --build "$WORK/apps" --out "$WORK/tail-$phase" --tail --rounds 256 --shift "$phase"
done
python3 "$D/run.py" --kafka "$KAFKA_DIST" --build "$WORK/apps" --out "$WORK/fragment" --fragment --rounds 8
python3 "$D/summarize.py" compare "$WORK/public.json" "$D/pins.json" "$WORK/comparison-0" "$WORK/comparison-1"
python3 "$D/summarize.py" compare "$WORK/tail.json" "$D/pins.json" "$WORK/tail-0" "$WORK/tail-1"
python3 "$D/build_route.py" --out "$WORK/routes" --library before "$PREV" --library candidate "$CAND"
for trial in before-0 candidate-0 candidate-1 before-1; do
  taskset -c 4 "$WORK/routes/bin/${trial%-*}" 128 "${trial#*-}" > "$WORK/$trial.csv"
done
python3 "$D/summarize.py" routes "$WORK/private.json" "$WORK"/*.csv
cargo test --locked --lib share::tests::share_ack_routes_the_final_offset_after_a_full_index_chunk -- --exact
cargo test --locked --test share_semantics -- --test-threads=1
```

The writer is an independent idempotent librdkafka producer with `acks=all`, one plaintext partition, RF1, minimum ISR 1, no compression and log flush interval one message. Every delivery receipt must match the sent partition and offset. Each group uses earliest reset, explicit acceptance, record-limit acquisition, a 4,096-record poll cap, 50 ms Fetch wait, one-byte minimum and 16 MiB Fetch maximum. Only one window is available at a time. Members also check timestamps, key and value bytes, delivery count, duplicates and completeness. The writer, member startup, IPC and post-restart probe are outside the clock. Four warm rounds precede each ordinary series. Intervals resample four-round blocks within each fresh history, 2,000 times with a fixed seed. Tails are nearest-rank observations. This shared host and its RF1 broker cover one deployment.

The stock broker finalized `share.version=2`. Apache 4.4 specifies ShareGroupHeartbeat (76) v1, ShareFetch (78) and ShareAcknowledge (79) v1–2, and DescribeShareGroupOffsets (90) v0–1. The Rust paths accept heartbeat v0–1 and fetch/ack v0–2 for earlier peers. Record-limit mode requires ShareFetch v2. The source-only Partitionline RF1 broker currently omits these coordinator APIs. [Apache protocol schemas at 4.4.0](https://github.com/apache/kafka/tree/4.4.0/clients/src/main/resources/common/message) · [Rust and RF1 wire coverage](../../../support.md#what-the-standalone-broker-accepts)

In the first verifier pilot, Java Admin observed start offset 6,533 after offset 6,533 was acknowledged. Apache writes the share state, then advances its in-memory start. The final verifier cleanly restarts the broker, confirms both topic watermarks, adds one fence record, and rejoins each group with a new Java process. The probe must receive the fence first and the subsequent Admin read must cover the entire timed history. Metadata recovery has a bounded startup retry. [Apache 4.4 share partition persistence](https://github.com/apache/kafka/blob/4.4.0/core/src/main/java/kafka/server/share/SharePartition.java#L2575-L2622)

Repeat the tail cell on independent hardware, then measure multi-member contention, expiry, leader and coordinator loss under RF2, and authenticated sessions. The external-reader RF1 broker throughput goal continues to use its own 95,632 records/s pin. [Broker result and reader controls](../rf1-reader-queue-20261204/README.md)
