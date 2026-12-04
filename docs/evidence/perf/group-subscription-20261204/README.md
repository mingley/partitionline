# Kafka classic consumer group subscription performance

An active classic group sends its topic names and owned partitions to the coordinator in JoinGroup. The Rust client now builds the ordering index in 8,192-entry steps. Sorted runs whose boundaries already agree can be returned directly. Disjoint reverse runs are copied in reverse run order, and each write of a wide topic's partition array can yield. Overlapping runs keep stable merge order.

The change helps a cooperative-sticky member rejoin without holding its executor while it initializes millions of indexes. It also improves complete encoding on ordered assignments. The real-client check below covers joins, fetches and saved offsets. The independent broker control retains the original 4,500-record acceptance clock.

## Complete subscription encoding

Packaged Rust source was `d3a496a9` before and `61ef9753` after. The comparator was Apache Kafka 4.4.0's Java client with JDK 21. Python constructed the expected v3 bytes independently. Every timed call returned a complete byte-verified blob. The table gives median millions of owned topic-partition entries per second and p99 milliseconds for an entire call.

| Input | Preceding Rust | Current Rust | Java | Current / preceding | Current / Java | Current / own pin | p99 Rust / Java, ms |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 16 entries, two topics | 25.37 | 24.96 | 16.29 | 0.98× | 1.53× | 0.95× | 0.013 / 0.025 |
| 65,536 entries, one topic in order | 43.40 | 82.23 | 56.30 | 1.89× | 1.46× | 1.79× | 6.707 / 6.486 |
| 65,536 descending, 64 topics | 46.34 | 68.10 | 52.32 | 1.47× | 1.30× | 1.42× | 5.673 / 8.544 |
| 65,536 in order, 64 topics | 48.63 | 85.69 | 54.15 | 1.76× | 1.58× | 1.73× | 5.192 / 7.128 |
| 65,536 shuffled, 64 topics | 8.15 | 8.04 | 4.99 | 0.99× | 1.61× | 0.96× | 21.469 / 46.861 |
| 32,768 shuffled, repeated partitions | 9.91 | 9.91 | 5.13 | 1.00× | 1.93× | 0.97× | 11.292 / 23.939 |
| 32,768 distinct topics, shuffled ownership | 5.24 | 5.36 | 1.94 | 1.02× | 2.76× | 1.03× | 15.430 / 58.710 |

Each of the seven 69× client targets remains open. The one-topic median was 1.89× preceding Rust (paired 95% bootstrap interval 1.87–1.93). Java's one-topic p99 was lower. Shuffled ownership fell to 0.986× preceding Rust (0.973–0.998), and its p99 rose from 12.915 to 21.469 ms. The second identical candidate process took 18.974 ms at p99. The two identical processes differed by 2.3% at the small-input median. An initial change at `eb04eaba` improved ascending inputs but slowed descending ones to 0.86× preceding Rust. The reverse-run path was added after this result. [All pins, throughput intervals, p50/p95/p99 and both candidates](summary.json)

The pins used 32 measured rounds and 12 warmups on each of two CPU placements before changing Rust. The four-peer comparison used four fresh process sets on logical CPUs 0, 3, 0 and 3. Each set ran 16 warmup and 32 measured rounds. Within a round the peers ran sequentially on the same CPU, with balanced positions over each four-round block. One persistent current-thread Tokio runtime per Rust process and one warmed JVM performed the public calls. The timer covers returned bytes, including cooperative yields. Byte comparison follows each call outside the clock. Small-input trials contain 32 calls, others one. Rates use each trial's median call duration. Tails use individual calls. Intervals resample paired rounds within each process set 2,000 times. All process sets ran on one Linux x86_64 host.

## Runtime pacing and coordinator behavior

At two million owned partitions, the median time inside the first poll fell from **16.361 to 0.692 ms** with debug no-default-features libraries and from **0.379 to 0.063 ms** with release default-feature libraries. Each figure covers 48 calls on two CPU placements. The synchronous construction of topic strings happened before each clock. A scheduled 30 ms timer on Tokio's default current-thread runtime completed in 31.19 / 31.30 ms at the median and 34.05 / 48.84 ms at the maximum, preceding / current. Both versions passed all 24 isolated runs of the unchanged 80 ms regression test in this campaign. Earlier qualification of the preceding revision saw 170.50 ms in the complete suite and 94.82 ms in an isolated rerun. Shorter first-poll work is reproducible. Timer wake time also depends on scheduling. [All first-poll, cancellation, timer and test observations](acceptance.json)

On two fresh Apache Kafka 4.4.0 standalone KRaft brokers, the preceding Rust, current Rust and Java clients each joined four fresh classic groups with the cooperative-sticky assignor. Each client consumed and committed four records from each of four partitions, called its public forced-rebalance API, and polled until its generation advanced. A separate librdkafka 2.16.0 Admin client retrieved the member's actual subscription bytes from the stable coordinator and verified all four owned partitions and the preceding generation. Each client added a second four-partition topic and verified all new keys, values, headers and offsets. The external Admin client checked all eight final commits. Across 12 groups this covers 384 records and 96 final partition offsets. Kafka's Java assignor also wrote its generation in the opaque user-data field. Both Rust builds left that field null. This measurement used one member per group. Mixed-member transfers, rack-aware assignment and coordinator failover need separate performance and ownership receipts for this revision. The standalone RF1 broker currently lacks group APIs. [Live workflow source](live.py) · [Actual coordinator metadata and checks](acceptance.json) · [Apache subscription schema](https://github.com/apache/kafka/blob/4.4.0/clients/src/main/resources/common/message/ConsumerProtocolSubscription.json) · [Apache serializer](https://github.com/apache/kafka/blob/4.4.0/clients/src/main/java/org/apache/kafka/clients/consumer/internals/ConsumerProtocol.java)

The live join also clones the topic name for each owned partition in `assignment_pairs_cooperative` and clones the completed blob once per advertised assignor in `join_protocol_entries`. Both allocations fall outside the codec clock. Measure allocation bytes, time to send JoinGroup and time to reassignment together before translating the codec results into application-level rebalance performance. [Assignment collection](https://github.com/mingley/partitionline/blob/61ef9753856f7346468b68f24130bc327cffe574/src/consumer.rs#L4311) · [JoinGroup request preparation](https://github.com/mingley/partitionline/blob/61ef9753856f7346468b68f24130bc327cffe574/src/group.rs#L3444)

## Original RF1 readback

The same installed RF1 executable ran as two independent broker processes. The primary process delivered **1,169,331 verified records/s**, its identical copy 1,273,431, and Apache Kafka 4.4.0 **642,111**. This is **12.23×** the historical RF1 pin of 95,632 records/s and **5.64× short of the 6,598,608 target**. The contemporary RF1 / Apache ratio was **1.82×** (paired 95% interval 1.34–2.88). RF1 / identical copy was 0.92× (0.78–1.06). The original observation was 95,632 on RF1 and 488,934 on Apache. These are separate runs.

| Original clock, 18 histories per peer | Primary RF1 | Identical RF1 | Apache Kafka 4.4.0 |
| --- | ---: | ---: | ---: |
| Median verified records/s | 1,169,331 | 1,273,431 | 642,111 |
| First returned batch p50 / p99, ms | 2.31 / 5.32 | 2.00 / 3.48 | 5.04 / 112.66 |
| Complete scan p50 / p99, ms | 3.86 / 7.51 | 3.53 / 5.03 | 7.02 / 114.27 |

Three independent server starts each used six fresh single-partition histories per broker. The same Java producer wrote 4,500 monotonic decimal payloads per history with `acks=1`, no compression or idempotence and one in-flight request. The same Python/librdkafka reader checked the watermarks and timed assignment through the last verified offset and value. The peer order rotated across starts. Every one of the 54 scans completed, covering 243,000 records. On the 15 later histories per peer the RF1 / Apache median ratio was 1.75× (1.26–2.16). There are only three first-history observations per peer. This control used the previous installed operator byte for byte, independently of the client serializer change.

The target permits 0.682 ms to consume and verify 4,500 records. In the preceding stopped-broker control, delivery and checking of already-queued messages alone took 1.610 ms at the median. Repeat the original verifier on an independent host. Apache also had higher medians on three fixed-reader 1 MiB cells in the preceding study. Keep those workloads visible when evaluating overall broker performance. [Raw ratios, first-batch and complete-scan tails](acceptance.json) · [Original 95,632 / 488,934 comparison](../fixed-java-rf1-20261203/README.md) · [Stopped-broker reader control](../rf1-reader-queue-20261204/README.md) · [Fixed-reader comparison](../rf1-window-reads-20261204/README.md)

## Qualification

Both complete no-default-features unit runs passed the changed group timer and run-boundary ordering tests. The first full run passed 2,350 of 2,354 tests. Four 80 ms checks in Admin config/group decoding, reassignment flattening and consumer pending-run handling exceeded their deadlines. The full run on CPU 3 passed 2,353 of 2,354. Its remaining failure was a 133.19 ms consumer resume. The five affected test names then had 0 failures in 80 isolated trials split between preceding and current Rust. Protocol oracles, decoder smoke and Fetch-buffer checks passed 63 tests, with one recorded ignore. The whole-suite failures remain release evidence. Six open dependency PRs had red checks on their existing heads. The sampled failed jobs exercise different cases, including other deadline checks and broker elections. [Source revisions, commands and individual failures](qualification.json)

## Reproduce

Read the retained results with Python 3.11 or newer from the repository root. The scripts reject duplicate or missing calls, incomplete phase coverage, changed fixture or executable digests, and incorrect wire/offset observations.

```bash
D=docs/evidence/perf/group-subscription-20261204
W=$(mktemp -d)
(cd "$D" && sha256sum -c SHA256SUMS)
tar -xzf "$D/raw.tar.gz" -C "$W"
python3 -B "$D/report.py" "$W/receipts" "$W/rates.json"
python3 -B "$D/acceptance.py" "$W/receipts" "$W/acceptance.json"
cmp "$D/summary.json" "$W/rates.json"
cmp "$D/acceptance.json" "$W/acceptance.json"
```

To collect fresh data, use a Linux host with the CPU placements shown below or choose available CPUs and record the change in the reporting contract. Set `KAFKA_HOME` to Kafka 4.4.0. Use Rust 1.100.1, JDK 21 and the Python confluent-kafka 2.16.2 binding with native librdkafka 2.16.0. [Exact tool versions](environment.json) Select a fast local disk with room for Rust compilation and Kafka topic logs. These commands build isolated downstream consumers from the three source archives and lock their dependencies.

```bash
D=$(pwd)/docs/evidence/perf/group-subscription-20261204
W=$(mktemp -d)
for spec in before:d3a496a9 pilot:eb04eaba final:61ef9753; do
  label=${spec%:*}
  ref=${spec#*:}
  git worktree add --quiet --detach "$W/tree-$label" "$ref"
  cargo package --manifest-path "$W/tree-$label/Cargo.toml" --locked --no-verify --target-dir "$W/pkg-$label"
  mkdir "$W/source-$label"
  tar -xzf "$W/pkg-$label/package/partitionline-0.2.2.crate" -C "$W/source-$label"
  pkg="$W/source-$label/partitionline-0.2.2"
  cargo fetch --manifest-path "$pkg/Cargo.toml" --locked
  python3 -B "$D/build.py" --package "$pkg" --target "$W/build" --output "$W/$label" --driver encode --driver live
done
python3 -B "$D/fixtures.py" "$W/fixtures"
mkdir "$W/java"
javac -cp "$KAFKA_HOME/libs/kafka-clients-4.4.0.jar" -d "$W/java" "$D/EncodeSubscription.java" "$D/LiveGroup.java"
for phase in 0 1; do
  cpu=$((phase * 3))
  python3 -B "$D/measure.py" --before "$W/before/encode" --fixtures "$W/fixtures" \
    --output "$W/pin-$phase" --phase "$phase" --cpu "$cpu" --warmups 12 --rounds 32
done
for build in pilot final; do
  for phase in 0 1 2 3; do
    cpu=$(((phase % 2) * 3))
    python3 -B "$D/measure.py" --before "$W/before/encode" --candidate "$W/$build/encode" \
      --java "$W/java" --kafka "$KAFKA_HOME" --fixtures "$W/fixtures" \
      --output "$W/$build-$phase" --phase "$phase" --cpu "$cpu" --warmups 16 --rounds 32
  done
done
python3 -B "$D/collect.py" --work "$W" --kafka "$KAFKA_HOME" --output "$W/comparison"
# The per-case rates and tails from this run are in "$W/comparison/summary.json".
for phase in 0 1; do
  python3 -B "$D/live.py" --before "$W/before/live" --candidate "$W/final/live" --java "$W/java" \
    --kafka "$KAFKA_HOME" --output "$W/live-$phase" --phase "$phase" --client-cpu 0 --broker-cpu 2
done
```

For the pacing check, build a locked no-default-features lib test and `protocol_oracles` at both revisions with Cargo's `--message-format=json-render-diagnostics --no-run`. Use separate target directories so the preceding binary stays available. Pass each Cargo event file to `probes.py EVENTS OUT`. For release probes use the downstream `build.jsonl` and add `--release`. Run `pacing.py --help` for the six executable or directory arguments. Use `--cpus 0 3`. Each phase reverses before/current order. The observations retain individual runs and warmups. [Probe compiler](probes.py) · [Pacing runner](pacing.py)

For the original broker control use the same installed RF1 operator for both executable arguments. Keep Apache's binary distribution, writer and verifier fixed. [Original benchmark implementation](../rf1-release-profile-20261204/fresh.py) · [RF1 build and recovery checks](../rf1-window-reads-20261204/README.md)

```bash
for phase in 0 1 2; do
  python3 -B docs/evidence/perf/rf1-release-profile-20261204/fresh.py --kafka "$KAFKA_HOME" \
    --before "$RF1_OPERATOR" --candidate "$RF1_OPERATOR" --output "$W/broker-$phase" \
    --broker-cpu 2 --client-cpu 0 --order-phase "$phase"
done
```
