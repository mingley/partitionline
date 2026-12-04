# Listing committed consumer group offsets on Apache Kafka 4.4.0

The archive-built Partitionline 0.2.2 candidate listed and verified committed offsets **2.09–2.10× faster than the preceding main** on one Linux host. Apache's Java Admin client was still **1.76–1.97× faster than the candidate**. All 3,600 measured calls passed. These are client measurements on the same Apache coordinator. The Partitionline RF1 broker does not yet serve consumer group offsets. [Raw results and paired intervals](matched-summary.json) · [Broker API coverage](../../../support.md#what-the-standalone-broker-accepts)

## Public clients on a fixed coordinator

Every rate is the median number of verified committed offsets per second for one group. The clock starts at the public Admin call and ends after checking the last partition, offset, epoch and metadata byte. Each cell has 240 attempts, with each client occupying each of the five trial positions 48 times. Brackets contain paired 95% bootstrap intervals, stratified by broker run using four-round blocks.

| Partitions | Published 0.2.0 | Prior main | Metadata move alone | Candidate | Java | Candidate / prior main | Candidate / Java |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 128 | 128 | 127 | **268** | **529** | 2.10 [2.01, 2.15] | 0.51 [0.46, 0.54] |
| 16 | 2,036 | 2,049 | 2,027 | **4,281** | **7,935** | 2.09 [2.00, 2.16] | 0.54 [0.48, 0.61] |
| 64 | 7,999 | 8,165 | 8,028 | **17,098** | **30,059** | 2.09 [2.01, 2.17] | 0.57 [0.51, 0.71] |

| Partitions | Prior main p50 / p95 / p99 ms | Candidate p50 / p95 / p99 ms | Java p50 / p95 / p99 ms |
| ---: | ---: | ---: | ---: |
| 1 | 7.82 / 13.67 / 16.39 | 3.73 / 8.48 / 10.25 | 1.89 / 7.54 / 12.37 |
| 16 | 7.81 / 13.79 / 19.96 | 3.74 / 7.79 / 10.24 | 2.02 / 7.32 / 11.09 |
| 64 | 7.84 / 12.59 / 15.22 | 3.74 / 10.21 / 13.09 | 2.13 / 7.29 / 9.98 |

Two fresh Apache processes ran with opposite client startup orders. All four Rust builds and Java used 30-second operation limits and a common 15-second external stop. The 450 warmups also passed. Two earlier 3,600-call controls used Java's 10-second API and eight-second request limits. The first used a source build and the second the exact archive. Both measured a roughly twofold median gain. On the first control, candidate p99 at 16 partitions was 18.40 ms against 15.08 ms on the prior main. The archive control and matched-timeout repeat gave lower candidate p99 on that cell. Repeat tails on an independent host. [Source build](live-summary.json) · [First archive run](archive-summary.json) · [Matched limits, all five readers](matched-summary.json)

The 69× goals for these three workloads use published 0.2.0 medians fixed before the cleanup change. The baselines are 124.67, 2,031.08 and 8,040.93 offsets/s. Targets are **8,602, 140,145 and 554,824 offsets/s** respectively. The candidate reached 2.11–2.15× those pins. The original RF1 data-record target is a separate 6,598,608 verified records/s. [Pinned Admin measurements](pins.json) · [Fresh RF1 broker comparison](../rf1-journal-readback-20261204/README.md)

## What changed on the wire and in the client

The prior main copied decoded metadata strings into an index, then constructed the Admin result. The candidate indexes mutable references and moves the winning metadata into the result. Duplicate partitions retain their last offset, epoch and metadata. A returned partition error still fails the Rust call. The first 2,304 public calls measured this change alone. All three throughput intervals against the prior main included a tie. [Source change](https://github.com/mingley/partitionline/commit/dfd63a6077c70f72d36aa3c2fe6469ff971aabd6) · [Initial four-client run](projection-live-summary.json)

Two further waits delayed successful calls after their required cleanup. The client now immediately finishes an empty set of coordinator dials and returns once the successful fetch has retired its sockets. Real cancelled dials are drained, and errors still settle dropped sockets. The socket tests exercise cancellation, remote coordinators and reuse of the public client. [Source change](https://github.com/mingley/partitionline/commit/57fd482d02198a0b2e6c08a732f5dbb1e436c1e6) · [Socket and API tests](../../../../tests/offset_client.rs)

A separate local framing trace counted the API key and version on each verified call. On all 24 measured calls per reader, Rust sent ApiVersions v4, Metadata v13, FindCoordinator v6 and OffsetFetch v10. Java sent FindCoordinator v6 and OffsetFetch v9 on all 24. Rust resolves UUIDs to topic names. On these healthy, static groups the full returned fields were equal. Java maps missing offsets to null and skips individual errored partitions. Test topic recreation, missing offsets, moving coordinators and error propagation before reusing capabilities or topic identities across calls. The proxy timings are diagnostic only. [Per-call wire signatures](trace-summary.json) · [Apache offset schema](https://github.com/apache/kafka/blob/4.4.0/clients/src/main/resources/common/message/OffsetFetchResponse.json) · [Apache Java handler](https://github.com/apache/kafka/blob/4.4.0/clients/src/main/java/org/apache/kafka/clients/admin/internals/ListConsumerGroupOffsetsHandler.java)

## Large decoded responses and cancellation

The preceding main failed its 80 ms scheduler check on native macOS arm64 at 103.21 ms. A private wrapper timed the real release-mode indexing and projection functions on Linux. The 1,440 measured trials alternated binaries and verified the projected contents after timing. Peak RSS includes the process and the prepared input. The index-only time includes building and dropping the index. [Native CI failure](https://github.com/mingley/partitionline/actions/runs/47289753353/job/144895032614) · [All layouts, RSS, poll timings and tails](projection-summary.json)

| Input | Prior median ms | Candidate median ms | Prior p99 ms | Candidate p99 ms |
| --- | ---: | ---: | ---: | ---: |
| 250,000 partitions with nonempty metadata | 74.64 | 52.24 | 498.26 | 65.45 |
| 250,000 rows repeating 64 partitions | 8.61 | 3.29 | 13.13 | 3.91 |
| 65,536 dense partitions | 11.99 | 8.15 | 36.73 | 31.78 |
| 4,096 dense partitions | 0.66 | 0.42 | 3.42 | 6.45 |
| Index and drop 1,500,000 partitions | 315.17 | 157.39 | 804.84 | 235.73 |
| Cancel during indexing 1,500,000 partitions | 39.22 | 37.34 | 48.07 | 48.05 |

The 30 ms cancellation timer and subsequent drop completed within 80 ms on 128/128 prior trials and 127/128 candidate trials. The candidate outlier took **133.75 ms**, including one 92.81 ms poll. Candidate cancellation's median whole-process peak RSS fell from 109,764 to 98,208 KiB. The original unmodified 80 ms test passed 24/24 local Linux repetitions, alternating default and all features. Production qualification still requires native scheduler checks and further observation under load. [Linux test outcomes](linux-cancellation.json)

## Semantics and reproduction

The fixed broker was Apache Kafka 4.4.0 on JDK 21, with one KRaft node, plaintext loopback, RF1, minimum ISR 1 and `log.flush.interval.messages=1`. The topic had 64 partitions and the offsets topic had one. An independent librdkafka 2.16.0 writer committed each group's offsets, epochs and metadata. An OffsetFetch v7 decoder then verified the exact bytes. An initial pilot failed because the Python writer stored a trailing zero byte that its own high-level getter hid. Every retained reader checks the full metadata, including that byte. Timed calls used persistent client instances, all partitions, `requireStable=false`, static group membership and no concurrent writes. The shared CPU host had separate broker and client cores. Per-attempt latencies omit process startup and the external control pipe. The analyzer assigns zero throughput to failures and retains every attempt. Sustained load, large groups on a real broker, multiple coordinators, auth and failover remain unmeasured. [Wire receipts](wire-offsets.json) · [Broker configuration](../rf1-client-broker-20261203/server.properties) · [Compiler, peer and archive identities](identity.json)

Regenerate the tables from the compressed JSONL samples, from the repository root.

```sh
D=docs/evidence/perf/admin-offset-list-20261204
for series in projection-live live archive matched
do
    python3 "$D/summarize.py" live "$D/$series-0.jsonl.gz" "$D/$series-1.jsonl.gz" | diff - "$D/$series-summary.json"
done
python3 "$D/summarize.py" projection "$D/projection-0.jsonl.gz" "$D/projection-1.jsonl.gz" | diff - "$D/projection-summary.json"
python3 "$D/summarize_trace.py" "$D/trace.jsonl.gz" "$D/traced-calls.jsonl.gz" | diff - "$D/trace-summary.json"
```

For a fresh run use Linux with two available cores, Rust 1.100.1, JDK 21, Apache Kafka 4.4.0 and Python 3.12 with `confluent-kafka==2.16.2` and native library 2.16.0. Set `KAFKA_DIST` to the unpacked Kafka distribution and `WORK` to an empty absolute scratch directory. Prepare the published crate and the three revisions without changing the active branch. Cargo's normalized archives and package SHA-256 identities are recorded above. Local executable hashes can depend on the build paths.

```sh
mkdir -p "$WORK/sources"
curl --fail --location https://static.crates.io/crates/partitionline/partitionline-0.2.0.crate -o "$WORK/published.crate"
echo "64a0f75a8c9b3c9854f90bc0760949e1e6b1bdd6e25c740c446f2b11314b0713  $WORK/published.crate" | sha256sum --check
tar -xzf "$WORK/published.crate" -C "$WORK/sources"
for revision in 6d8c04fd dfd63a60 57fd482d
do
    git worktree add --detach "$WORK/$revision" "$revision"
    cargo package --locked --no-verify --manifest-path "$WORK/$revision/Cargo.toml" --target-dir "$WORK/pkg-$revision"
    mkdir "$WORK/sources/$revision"
    tar -xzf "$WORK/pkg-$revision/package/partitionline-0.2.2.crate" --strip-components=1 -C "$WORK/sources/$revision"
done
python3 "$D/build.py" --before "$WORK/sources/6d8c04fd" --projection "$WORK/sources/dfd63a60" \
    --candidate "$WORK/sources/57fd482d" --published "$WORK/sources/partitionline-0.2.0" \
    --kafka "$KAFKA_DIST" --output "$WORK/build"
for phase in 0 1
do
    python3 "$D/live.py" "$WORK/live-$phase" --phase "$phase" --rounds 120 --warmups 15 \
        --projection --build "$WORK/build" --kafka "$KAFKA_DIST" --client-cpu 4 --broker-cpu 3
    python3 "$D/collect_projection.py" "$WORK/build/projection/before" "$WORK/build/projection/projection" \
        "$WORK/projection-$phase.jsonl.gz" --phase "$phase" --cpu 4
done
python3 "$D/summarize.py" live "$WORK/live-0/calls.jsonl.gz" "$WORK/live-1/calls.jsonl.gz"
python3 "$D/live.py" "$WORK/traced" --trace --rounds 8 --warmups 4 \
    --build "$WORK/build" --kafka "$KAFKA_DIST" --client-cpu 4 --broker-cpu 3
python3 "$D/summarize_trace.py" "$WORK/traced/trace.jsonl" "$WORK/traced/calls.jsonl.gz"
```
