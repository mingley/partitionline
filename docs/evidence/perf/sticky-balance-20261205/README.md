# Kafka consumer group assignment, offset transfer and RF1 readback

Partitionline now balances classic sticky and cooperative-sticky assignments across all subscribed topics. When one consumer reads A and B and a second reads only A, with four partitions per topic, the preceding Rust leader could settle at six partitions versus two. The new Rust leader and Apache Kafka 4.4.0's Java assignor both settle at four versus four. During a cooperative transfer the new owner waits for the previous owner to revoke. Existing, balanced ownership stays in place. [Rust implementation](../../../../src/group/sticky.rs) · [Apache sticky assignment contract](https://kafka.apache.org/44/javadoc/org/apache/kafka/clients/consumer/StickyAssignor.html) · [Apache cooperative protocol](https://kafka.apache.org/44/javadoc/org/apache/kafka/clients/consumer/CooperativeStickyAssignor.html)

The preceding client is `fe2eecca`, the first cross-topic implementation is `8eb5d80e`, and the measured client is `955f695f`. On 5 December we froze the preceding client and tested the first implementation. It repaired the ownership split. Java still led on cold and single-topic assignment. On 7 December we tested two changes together. For members with equal loads, the client fills eligible buckets in round-robin order. When it retained every previous claim and moved none, it returns the assignment directly. Unretained claims, conflicting owners and balancing moves still trigger the revocation check. [Pilot samples and final ratios](acceptance.json) · [Build identities and dates](environment.json)

## Client assignment throughput and latency

Each call assigned 8,192 partitions using decoded subscription and topic metadata in memory. Rust used its public asynchronous cooperative-sticky assignor on a current-thread Tokio runtime. Java used `CooperativeStickyAssignor.assignPartitions`. Input construction, printing results and validation were outside both clocks. Each trial returned a full ownership vector. Validation checked member IDs, topic eligibility, exact preserved claims, duplicates, any withheld partitions and cold-start balance.

| Workload | Preceding Rust partitions/s | Current Rust partitions/s | Java partitions/s | Current / Java, paired 95% interval | Rust p99 ms | Java p99 ms |
| --- | ---: | ---: | ---: | --- | ---: | ---: |
| One topic, 16 members, striped owners | 2,802,274 | 10,938,024 | 4,885,801 | 2.24× (2.13–2.34) | 2.38 | 12.31 |
| Eight topics, 16 members, striped owners | 2,692,575 | 8,127,395 | 2,904,774 | 2.80× (2.67–2.94) | 2.33 | 13.78 |
| Eight topics, 16 members, no previous owners | 5,230,985 | 22,000,628 | 15,599,397 | 1.41× (1.22–1.51) | 0.61 | 6.36 |
| Two topics, two members with unequal eligibility | Incomplete | 20,514,439 | 4,085,792 | 5.02× (4.61–5.28) | 1.09 | 17.67 |
| Eight topics, one continuing member | 3,185,877 | 18,051,966 | 4,317,582 | 4.18× (4.07–4.36) | 1.95 | 8.93 |

Each topic in the restricted case contained 4,096 partitions. The preceding callable omitted 2,048 already correctly owned partitions in its first cooperative round. Its complete-assignment throughput is undefined for this case. The one-topic, eight-topic steady, cold and singleton cases improved **3.90×, 3.02×, 4.21× and 5.67×** against the preceding client measured alongside the candidate. The independent candidate copy's interval included 1 in all five cases. The candidate had a higher maximum than Java in the singleton case. [All rates, p50/p95/p99/max, per-input pins, pilot results and paired intervals](acceptance.json)

The 3,200 measured calls came from four process sets, each with 16 warm-up and 40 measured rounds across all five inputs. Before/current/identical-current/Java order and workload order rotated. The processes shared the same pinned CPU one call at a time. The four placements were CPUs 0, 3, 0, 3 on one Linux x86-64 VM. Java used OpenJDK 21 with a 96–192 MiB heap and one active processor. Bounds are paired, round-resampled percentile intervals within each placement. The Rust and Java public object representations differ. A networked group's join time includes serialization, coordinator and member work outside this assignment clock.

Four valid pins were measured prospectively before editing the assignor, independently of the paired study. The candidate reached 2.67× to 5.40× those pins. In two additional candidate-only process sets, the previously incomplete case established a valid baseline for the **next** change of 21,756,855 complete partitions/s over 80 measured calls. Its future target is 1,501,222,995 partitions/s. The target for each assignment shape is 69× its own complete-workload pin. [Exact rates and targets](acceptance.json)

## Live ownership and coordinator movement

The fixed-input replay takes member IDs, topic subscriptions and initial owners from eight recorded mixed Rust/Java groups. It runs both input orders and constructs v3 subscription bytes for each successive generation. The live tests below retain each actual coordinator response. All 16 preceding Rust cases settled at 6/2. All 16 current Rust and 16 Apache Java cases settled at 4/4. Generations with an outgoing owner retained the partition or withheld it before reassignment. Wire subscription bytes, intermediate owners and final splits are in the archive. [Public downstream replay](replay.rs) · [Independent Java assignor](StickyReplay.java)

Eight fresh single-broker groups verified 344 records, 64 final offsets and 28 partitions moving from Rust to Java and back. With Rust joining first, preceding Rust moved two of four A partitions and the candidate moved all four. When Java joined first, four moved with either Rust build. Four more groups ran on fresh two-broker Kafka clusters, with replication factor 2 and minimum ISR 2 for the offsets and data topics. A preferred-replica election transferred the offsets leader while both group members were alive. Those runs verified another 172 records, 32 final offsets and 14 round-trip partition transfers. Both implementations kept the same member identities through each election. All four A partitions moved with the candidate in both arrival orders.

| API observed on the two advertised brokers | Rust client | Apache Java client |
| --- | ---: | ---: |
| FindCoordinator | 6 | 6 |
| JoinGroup | 9 | 9 |
| SyncGroup | 5 | 5 |
| Heartbeat | 4 | 4 |
| OffsetFetch | 10 | 9 |
| OffsetCommit | 10 | 9 |

Correlated replies place Rust's initial commit on the old coordinator and its final commit on the elected coordinator. Java committed the transferred partitions on the elected coordinator. Apache reported both ISR members for every data partition and for `__consumer_offsets-0` before and after the election. [All four placement and version summaries](acceptance.json) · [Apache Kafka 4.4 wire protocol](https://kafka.apache.org/44/design/protocol/)

The native producer used idempotence and all acknowledgements. The observer decoded each member's subscription and assignment bytes, checked acknowledged offsets, and re-read final group offsets after Rust resumed. The two group programs checked topic, partition, offset, key, value and empty headers for every record they received. Adding a byte to one return marker made the Rust member fail the run. Observed rebalance times include a 100 ms polling interval. These short functional histories support ownership and recovery conclusions. They do not estimate a production rebalance p99. [Live Rust member](transfer.rs) · [Live Java member](TransferMember.java) · [Receipt and wire verification](replay.py)

The first four migration attempts elected a new leader, but the native administrative observer repeatedly queried its cached previous coordinator. Both clients sent heartbeats to the elected broker. Those attempts timed out before final offsets could be verified. They are retained under `raw/pilot/relocations`. The rerun obtains a fresh administrative view for placement and records the replica order and both member IDs before and after the election. The application members continue on their original instances. Abrupt broker loss, static membership, TLS/SASL, larger group churn and other group protocols need separate trials.

## Broker readback on the original target

The independent broker control used the original Java writer and Python/librdkafka verifier on 54 fresh 4,500-record histories. The RF1 operator, its byte-identical second process and Apache Kafka 4.4.0 each served 18 scans across three starts. The verifier checked 243,000 records in total. The group client under test does not participate in this workload. [Original clock and settings](../fixed-java-rf1-20261203/README.md) · [Records, tails, controls and first/later scans](acceptance.json)

| Fixed server | Median records/s | Complete scan p50 / p95 / p99 ms | First batch p50 / p95 / p99 ms |
| --- | ---: | ---: | ---: |
| Partitionline RF1 | 1,254,492 | 3.59 / 3.92 / 4.01 | 2.10 / 2.31 / 2.36 |
| Same RF1 executable, separate process | 1,158,685 | 3.88 / 4.64 / 4.71 | 2.30 / 2.52 / 2.59 |
| Apache Kafka 4.4.0 | 610,995 | 7.38 / 55.63 / 57.56 | 5.65 / 54.20 / 56.12 |

RF1 measured **2.05× Apache** (1.63–2.38) and **13.12×** the historical 95,632 records/s. Reaching 6,598,608 records/s still requires **5.26×** on this exact workload. The same-binary ratio was 1.08 (0.98–1.12). On the 15 later scans per server, RF1 measured 1,258,750 and Apache 683,611. The first three Apache scans contributed disproportionately to its high aggregate tail. Retain both reader and server costs, repeat on independent hardware, and keep compression, authentication, replication, simultaneous clients and broker group support as distinct gates. [Previous fixed-reader bottleneck and 0.682 ms budget](../rf1-reader-queue-20261204/README.md)

## Test and release scope

The Linux run passed the five focused assignment tests, including 256 sparse or overlapping subscription profiles, stale and duplicate claims, cancellation and a single-topic former owner. The candidate passed 2,358 of 2,359 no-default library tests. Matching two million producer acknowledgements held the caller for 166.51 ms against an 80 ms limit. The first implementation's full run instead failed the million-aborted-transaction Fetch decoder at 185.33 ms. On two pinned CPUs the candidate passed all 16 isolated replays of these two tests. Preceding Rust passed 15 of 16, failing once on the producer case. Both source runs passed the protocol oracle, decoder smoke and Fetch budget suites. The existing public cooperative-transfer integration case and all 20 close/commit cases passed on the candidate. Keep the original limits and repeat the whole suites on native release platforms.

The six open dependency PRs had failing checks. In two inspected lockfile-only PRs the failures were on native offset validation and the broker's five-peer Raft observer. The pre-change main also failed an ARM64 Admin timing test and two broker Raft cases. The root 0.2.2 release gate includes exact-commit native CI, external archive consumers and registry authorization. [Commands, individual failures and negative controls](qualification.json) · [Root and companion release gates](../../../RELEASE.md)

## Reproduce

For the recorded numbers, use a checkout containing this directory, Python 3.12 and the pinned native client. Commands run from the repository root. The archive contains the individual observations, vectors, wire receipts and original harness inputs.

```bash
D="$PWD/docs/evidence/perf/sticky-balance-20261205"
W=$(mktemp -d)
python3 -m venv "$W/venv"
"$W/venv/bin/pip" install confluent-kafka==2.16.2
source "$W/venv/bin/activate"
(cd "$D" && sha256sum -c SHA256SUMS)
tar xzf "$D/raw.tar.gz" -C "$W"
python3 -B "$D/replay.py" "$W/raw" "$W/acceptance.json"
cmp "$W/acceptance.json" "$D/acceptance.json"
```

For a new run, use Rust 1.100.1, a JDK 21, Kafka 4.4.0 and Linux CPUs 0–3. Set `KAFKA_HOME` to the extracted binary distribution. Prepare the two published-source-format archives at the exact Git commits. The builder resolves a downstream lock against each archive's own lock and checks pinned registry dependencies.

```bash
OLD="$PWD/docs/evidence/perf/group-subscription-20261204"
JAR="$KAFKA_HOME/libs/kafka-clients-4.4.0.jar"
mkdir "$W/java"
javac -cp "$JAR" -d "$W/java" "$D/AssignmentBench.java" "$D/StickyReplay.java" "$D/TransferMember.java"
for label in before after; do
  rev=fe2eeccae48a1f02a4076dfa53ca906b57815c45
  if [ "$label" = after ]; then rev=955f695f046c9f35625ec5e3caaae454a994cc57; fi
  git worktree add --detach "$W/tree-$label" "$rev"
  cargo fetch --locked --manifest-path "$W/tree-$label/Cargo.toml"
  cargo package --locked --no-verify --manifest-path "$W/tree-$label/Cargo.toml" --target-dir "$W/pkg-$label"
  mkdir "$W/src-$label"
  tar xzf "$W/pkg-$label/package/partitionline-0.2.2.crate" -C "$W/src-$label"
  python3 -B "$OLD/build.py" --package "$W/src-$label/partitionline-0.2.2" --target "$W/target" --output "$W/$label" --driver live
  for app in bench transfer replay; do
    python3 -B "$D/build_driver.py" "$W/$label/build.jsonl" "$D/$app.rs" "$W/$label/$app"
  done
done
mkdir "$W/timed"
for phase in 0 1; do
  python3 -B "$D/measure.py" --before "$W/before/bench" --out "$W/timed/pin-$phase" --cpu "$((3 * phase))" --phase "$phase" --warm 16 --rounds 40
done
for phase in 0 1 2 3; do
  python3 -B "$D/measure.py" --before "$W/before/bench" --after "$W/after/bench" --driver "$W/java" --kafka "$KAFKA_HOME" --out "$W/timed/paired-$phase" --cpu "$((3 * (phase % 2)))" --phase "$phase" --warm 16 --rounds 40
done
python3 -B "$D/report.py" "$W/timed" "$W/new-rates.json"
python3 -B "$D/assignment.py" --formal "$W/raw/reference" --kafka "$KAFKA_HOME" --driver "$W/java" --before "$W/before/replay" --after "$W/after/replay" --output "$W/new-assignments.json"
python3 -B "$D/study.py" --repo . --kafka "$KAFKA_HOME" --output "$W/groups" --driver "$W/java" --before "$W/before/transfer" --after "$W/after/transfer"
python3 -B "$D/verify_mixed.py" --formal "$W/groups" --output "$W/new-groups.json"
python3 -B "$D/negative.py" --repo . --kafka "$KAFKA_HOME" --rust "$W/after/transfer" --driver "$W/java" --output "$W/corrupt"
for cell in 'after rust-first' 'before rust-first' 'before java-first' 'after java-first'; do
  read -r label first <<< "$cell"
  python3 -B "$D/mixed.py" --repo . --kafka "$KAFKA_HOME" --rust "$W/$label/transfer" --driver "$W/java" --output "$W/relocations/$label-$first" --group "pl-move-$label-$first" --first "$first" --relocate
done
```

The broker control uses `fresh.py` with the identical installed RF1 executable for both Rust arguments, `--broker-cpu 2 --client-cpu 0` and `--order-phase` 0, 1 and 2. The matching operator SHA-256 is in `raw/broker/operator.sha256`. The same CLI verifies the complete readback and saves individual Java producer results. [Complete broker build and run commands](../group-subscription-20261204/README.md#reproduce)
