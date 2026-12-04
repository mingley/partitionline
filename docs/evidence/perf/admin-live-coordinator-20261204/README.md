# Kafka Admin group-offset reads on a local or remote coordinator

On Apache Kafka 4.4.0, the archive-built Rust `Admin::list_all_consumer_group_offsets` verified **72,443 offsets/s** for a quiescent 64-partition group when the bootstrap broker coordinated it. Apache Java Admin verified **32,286**. With two brokers and a separate group coordinator, Rust verified **58,416 offsets/s** and Java **27,065**. These are median rates for a single long-lived client doing one complete request at a time. The six cells reached **9.01–15.88×** their respective pinned 0.2.0 baselines. Each still falls short of 69×. [Machine-readable matrix, artifact identities and pinned goals](study.json)

## Public API throughput and tails

Both clients returned the topic, partition, committed offset, leader epoch and complete metadata string, including its trailing zero byte. The timer ended after checking the last result. One Apache KRaft process served the local RF1/minISR1 case. The remote case used two Apache broker JVMs, RF2/minISR2, and verified coordinator placement and both in-sync replicas before and after each timed run. Each cell below contains 240 calls per client from two fresh Kafka starts. Clients rotated through all five trial positions 48 times each. All 7,200 measured calls and 900 warmups completed. [Local results](archive-local-summary.json) · [Remote results](archive-remote-summary.json)

| Bootstrap and coordinator | Partitions | 0.2.0 in this run | Previous main | Bootstrap reuse only | Candidate | Java 4.4.0 | Candidate / Java [95% interval] | Candidate / pinned 0.2.0 | 69× goal |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Local | 1 | 127 | 273 | 1,177 | 1,238 | 596 | 2.08 [1.90, 2.42] | 9.93× | 8,602 |
| Local | 16 | 1,997 | 4,313 | 17,747 | 19,001 | 8,929 | 2.13 [1.92, 2.46] | 9.36× | 140,145 |
| Local | 64 | 7,828 | 16,752 | 68,939 | 72,443 | 32,286 | 2.24 [1.97, 2.70] | 9.01× | 554,824 |
| Remote | 1 | 91 | 151 | 267 | 969 | 460 | 2.11 [1.92, 2.37] | 15.71× | 4,259 |
| Remote | 16 | 1,458 | 2,317 | 4,248 | 16,005 | 7,328 | 2.18 [1.96, 2.56] | 15.88× | 69,544 |
| Remote | 64 | 5,715 | 9,407 | 16,950 | 58,416 | 27,065 | 2.16 [1.85, 2.56] | 14.84× | 271,550 |

The units are verified offsets/s. Each paired 95% interval resamples four-round blocks within the two runs on this shared machine. The local pins came from the earlier public 0.2.0 experiment. The remote pins came from two published-client-only RF2 runs with 96 measured calls per group size, completed before comparative testing. The contemporaneous 0.2.0 column exposes host variation. [Original local pins](../admin-offset-list-20261204/pins.json) · [Remote pin trials, complete calls, placement and configurations](raw.tar.gz)

| Coordinator | Partitions | Previous main p50 / p95 / p99 ms | Candidate p50 / p95 / p99 ms | Java p50 / p95 / p99 ms |
| --- | ---: | --- | --- | --- |
| Local | 1 | 3.66 / 10.19 / 14.77 | 0.81 / 4.34 / 10.23 | 1.68 / 6.89 / 12.74 |
| Local | 16 | 3.71 / 9.35 / 14.91 | 0.84 / 4.51 / 6.61 | 1.79 / 7.04 / 12.01 |
| Local | 64 | 3.82 / 8.40 / 12.02 | 0.88 / 5.07 / 7.58 | 1.98 / 8.36 / 11.53 |
| Remote | 1 | 6.62 / 14.89 / 17.93 | 1.03 / 5.03 / 8.85 | 2.17 / 7.10 / 13.04 |
| Remote | 16 | 6.91 / 13.32 / 18.77 | 1.00 / 4.38 / 6.75 | 2.18 / 8.03 / 12.32 |
| Remote | 64 | 6.80 / 14.72 / 17.57 | 1.10 / 5.42 / 8.22 | 2.36 / 7.30 / 10.62 |

The packaged candidate had a lower p99 than Java in all six cells on this repeat. In the independent source-build comparison, Rust exceeded Java's median rate in all six cases. Two Rust p99 measurements were higher. At 64 partitions locally they were 13.70 and 12.79 ms, and at 16 partitions remotely they were 15.57 and 15.07 ms. Report tail uncertainty on another host and under saturation before qualifying either client for a latency objective. [Source comparison and complete per-client times](study.json)

## Requests removed and behavior preserved

Previously each warm Rust listing opened fresh connections for discovery and the offset read. Reusing the authenticated Admin bootstrap raised local 64-partition throughput to 73,367 offsets/s in the first comparison. The remote case still paid for another authenticated connection on every call, with 16,140 offsets/s against Java's 23,693. The final implementation keeps at most one extra coordinator connection per Admin. Each call looks up the coordinator and refreshes the topic name-to-UUID mapping. The socket's handshake supplies its own version range. Idle connections, sessions due for SASL reauthentication, failed requests, cancellation and coordinator changes go through the reconnection path. `Admin::metrics` counts the retained connection and `Admin::close` drains it. The same path serves selected partitions through `Admin::list_consumer_group_offsets`. The benchmark exercised listing all partitions. [Public regression cases](../../../../tests/offset_client.rs) · [Admin implementation](../../../../src/admin/offsets.rs)

A separate two-broker proxy run captured 36 warm calls per client. Previous main sent ApiVersions v4, Metadata v13, FindCoordinator v6, ApiVersions v4 and OffsetFetch v10 on every call. The candidate sent Metadata v13, FindCoordinator v6 and OffsetFetch v10. All 36 candidate OffsetFetch replies used 1 physical connection. Java sent FindCoordinator v6 and OffsetFetch v9. Kafka v9 supports consumer member identity and v10 identifies topics by UUID. Refreshing Metadata lets a long-lived client resolve a recreated topic to its current ID. [Observed requests and distinct coordinator connections](wire.json) · [Apache 4.4 OffsetFetch schema](https://github.com/apache/kafka/blob/4.4.0/clients/src/main/resources/common/message/OffsetFetchResponse.json) · [Apache Java Admin handler](https://github.com/apache/kafka/blob/4.4.0/clients/src/main/java/org/apache/kafka/clients/admin/internals/ListConsumerGroupOffsetsHandler.java)

In a separate real two-broker run, the preferred leader for `__consumer_offsets` moved from node 2 to 1 and back to 2. The same five client processes completed all 30 public listings after the elections. An independent direct OffsetFetch v7 reader rechecked all 81 offsets after each move. This covers completed, planned elections. A broker crash during the RPC, authentication changes under live load and simultaneous group changes still need live qualification. The public socket tests cover topic recreation, cancellation, remote disconnect with a downgraded replacement and idle expiry. The pinned Apache SDKs 4.1.2, 4.2.1 and 4.3.1 exercised 96 process profiles and parsed 180 independently encoded offset bodies per feature mode. Each mode recorded 78 successes and 18 expected refusals. The KIP-848/v8 case now checks the membership error, observed heartbeat and absence of offset operations. [Movement receipts and both full SDK summaries](raw.tar.gz) · [Kafka replica reassignment and preferred leaders](https://kafka.apache.org/44/operations/basic-kafka-operations/)

## Reproduce

Use Linux, Java 21, Apache Kafka 4.4.0, Rust 1.100.1, Python 3.12 and confluent-kafka 2.16.2 with librdkafka 2.16.0. All connections used plaintext loopback. Both topologies had a 64-partition user topic, a single offsets partition and per-message local log sync. librdkafka committed the seeded offsets synchronously. The clients used 30-second API limits with the same 15-second outer deadline, `requireStable=false`, persistent instances and no concurrent writes. The client labels map to exact sources and archive hashes in the matrix. This run measures the Rust and Java clients against Apache. The standalone Partitionline broker currently serves seven Kafka API keys and does not implement committed group-offset storage. Its separately measured RF1 readback uses a fixed external producer and reader. [Host and binary digests](study.json) · [RF1 broker rate and external-reader timing](../rf1-reader-queue-20261204/README.md) · [Supported Kafka APIs](../../../support.md#what-the-standalone-broker-accepts)

From the repository root, recompute the published summaries and wire counts from every retained attempt.

```sh
D=docs/evidence/perf/admin-offset-list-20261204
E=docs/evidence/perf/admin-live-coordinator-20261204
R=$(mktemp -d)
tar -xzf "$E/raw.tar.gz" -C "$R"
for series in bootstrap-local bootstrap-remote source-local source-remote archive-local archive-remote
do
    python3 "$D/summarize.py" live "$R/$series-0.jsonl.gz" "$R/$series-1.jsonl.gz" | diff - "$R/$series-summary.json"
done
python3 "$D/summarize_trace.py" "$R/trace/source-remote-trace.jsonl.gz" \
    "$R/trace/source-remote-calls.jsonl.gz" "$R/trace/source-remote-peer-trace.jsonl.gz"
```

For a new comparison, unpack Kafka into `KAFKA_DIST`. Use an empty absolute directory `WORK` for the source copies and resulting runs. The bootstrap-only arm builds the public application against its original source. The two other main revisions use Cargo's normalized archives. The Java reader is compiled against the same distribution as the brokers.

```sh
mkdir -p "$WORK/sources"
curl -fL https://static.crates.io/crates/partitionline/partitionline-0.2.0.crate -o "$WORK/published.crate"
echo "64a0f75a8c9b3c9854f90bc0760949e1e6b1bdd6e25c740c446f2b11314b0713  $WORK/published.crate" | sha256sum -c -
tar -xzf "$WORK/published.crate" -C "$WORK/sources"
for revision in f1d2f299 21a53e87 46f9e15d
do
    git worktree add --detach "$WORK/$revision" "$revision"
done
for revision in f1d2f299 46f9e15d
do
    cargo package --locked --no-verify --manifest-path "$WORK/$revision/Cargo.toml" --target-dir "$WORK/pkg-$revision"
    mkdir "$WORK/sources/$revision"
    tar -xzf "$WORK/pkg-$revision/package/partitionline-0.2.2.crate" \
        --strip-components=1 -C "$WORK/sources/$revision"
done
python3 "$D/build.py" --kafka "$KAFKA_DIST" --output "$WORK/build" \
    --before "$WORK/sources/f1d2f299" --published "$WORK/sources/partitionline-0.2.0" \
    --candidate "$WORK/sources/46f9e15d" --extra-reader bootstrap-only "$WORK/21a53e87"
for phase in 0 1
do
    python3 "$D/live.py" "$WORK/remote-$phase" --phase "$phase" --rounds 120 --warmups 15 \
        --build "$WORK/build" --extra-reader bootstrap-only --kafka "$KAFKA_DIST" --remote-broker-cpu 2
    python3 "$D/live.py" "$WORK/local-$phase" --phase "$phase" --rounds 120 --warmups 15 \
        --build "$WORK/build" --extra-reader bootstrap-only --kafka "$KAFKA_DIST"
done
python3 "$D/live.py" "$WORK/movement" --rounds 12 --warmups 8 --trace --verify-coordinator-move \
    --build "$WORK/build" --extra-reader bootstrap-only --kafka "$KAFKA_DIST" --remote-broker-cpu 2
python3 "$D/summarize.py" live "$WORK/remote-0/calls.jsonl.gz" "$WORK/remote-1/calls.jsonl.gz"
```

The defaults pin the broker to CPU 3 and the clients to CPU 4. Use separate logical CPUs available on your machine, record the assignment, and use identical placements for every arm. Open-loop load, many distinct coordinators, large topic catalogs, production TLS/SASL, independent hardware and librdkafka as the measured Admin reader are still open comparison cells.
