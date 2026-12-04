# Kafka Admin committed offsets after a SASL session expires

On two Apache Kafka 4.4.0 brokers, a long-lived Partitionline Admin client read and verified **39,866 committed offsets/s** for a 64-partition group after an idle period. The preceding main reached **3,861** and Apache Java Admin reached **17,017** with the same coordinator and credentials. The Rust client now keeps the authenticated bootstrap connection it opens to resolve topic names after idle or SASL expiry. Before this change, each later listing could open two more bootstrap connections. [Source change](https://github.com/mingley/partitionline/commit/ce184f3e7a772582916cdadd5af1af9c768c2099) · [Machine-readable matrix, pins and package hashes](study.json)

## Public client comparison

Each row covers 200 post-idle calls per client across two fresh RF2/minISR2 clusters. The rate uses the median of complete public calls through verification of every offset, leader epoch and metadata byte. Groups were quiescent, there was one call in flight, and each group coordinator was on a different broker from bootstrap. All 2,400 measured attempts and 120 warmup and pre-pause calls passed. The paired 95% intervals use four-round blocks stratified by broker run. [Every client's p50, p95, p99 and interval](archive-summary.json)

| Partitions | Published 0.2.0 this run | Previous main | Candidate (offsets/s) | Java (offsets/s) | Candidate / previous [95%] | Candidate / Java [95%] |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 33 | 62 | 642 | 306 | 10.28× [8.91, 11.39] | 2.10× [1.77, 2.42] |
| 16 | 514 | 1,006 | 10,032 | 4,555 | 9.97× [7.67, 11.69] | 2.20× [1.73, 2.58] |
| 64 | 2,063 | 3,861 | 39,866 | 17,017 | 10.32× [9.17, 11.38] | 2.34× [1.97, 2.71] |

The 69× targets use separate 0.2.0-only runs taken before the candidate comparison. Java and previous-main ratios use their measurements from the same four-client run. At 16 partitions Rust's p99 was **20.97 ms**, versus **14.06 ms** for Java. In an earlier exploratory source run Rust also had higher p99 at 1 and 64 partitions, including **59.17 vs 17.18 ms** at 64. The two series ran on the same shared host. The archive series identifies the exact candidate below. [Raw trials for both series](raw.tar.gz)

| Partitions | Frozen 0.2.0 offsets/s | 69× target | Candidate / pin | Further factor required | Candidate p50 / p95 / p99 (ms) | Java p50 / p95 / p99 (ms) |
| ---: | ---: | ---: | ---: | ---: | --- | --- |
| 1 | 21.17 | 1,460.48 | 30.34× | 2.27× | 1.56 / 7.52 / 12.49 | 3.27 / 9.64 / 15.56 |
| 16 | 357.14 | 24,642.34 | 28.09× | 2.46× | 1.59 / 10.44 / 20.97 | 3.51 / 10.12 / 14.06 |
| 64 | 1,297.75 | 89,544.44 | 30.72× | 2.25× | 1.61 / 7.26 / 11.06 | 3.76 / 10.55 / 14.79 |

## Healthy connection control

The same archives also ran 4,608 measured calls and 384 warmups with local RF1 and remote RF2 plaintext coordinators. All passed. At 64 partitions the candidate verified 68,712 vs 69,628 offsets/s on previous main locally and 45,576 vs 38,442 remotely. Both paired median intervals include a tie. Remote p99 at 1, 16 and 64 partitions was 18.63, 21.97 and 17.72 ms for the candidate and 13.10, 8.47 and 10.93 ms for previous main. A larger independent tail study is still needed. The input archive includes six plaintext cells and the default/all-feature Java SDK 4.1.2, 4.2.1 and 4.3.1 fixture summaries. Each feature profile exercised 96 processes and 180 independent wire bodies. [Raw cells, SDK summaries and input hashes](raw.tar.gz)

## What changed on the wire

A separate Linux connect trace used fresh client processes. After a five-second pause the archived Rust candidate opened one bootstrap and one coordinator connection inside its first resumed listing. The next 32 listings used those connections. Across rounds 2–11, the preceding main opened **60 bootstrap connections in 30 calls** and the candidate opened **zero in 30**. Java opened zero in those same call windows. TCP counts describe connect attempts inside public calls. SASL exchanges on an existing TCP socket are outside that count.

The clients still look up the current topic UUID and coordinator on every v10 listing. The broker elected the other offsets replica and then returned leadership to the first. The same Rust and Java processes verified all 12 listings after those moves. An independent v7 decoder checked all 81 seeded offsets after each election. The archive includes listener addresses, in-sync replicas, client PIDs, syscall timestamps and validation receipts. [Kafka maximum reauthentication interval](https://kafka.apache.org/44/configuration/broker-configs/#brokerconfigs_connections.max.reauth.ms) · [Plaintext local and remote coordinator controls](../admin-live-coordinator-20261204/README.md)

## Reproduce

The timed clients used SASL/PLAIN over TLS with hostname verification and a private test CA. The fixture used plaintext loopback for inter-broker traffic, seeding and independent byte checks. It set one offsets partition, 64 data partitions, synchronous offset commits, per-message log flush, a 3,500 ms maximum SASL session and 5,000 ms idle after round zero. The clients used 30-second API limits and the harness enforced a 15-second outer deadline. Startup order reversed between phases, and the clients rotated trial positions. Timeout attempts receive zero verified throughput. This workload covers one low-concurrency Kafka client operation. TLS under production load, credential rotation, OAUTH, independently hosted brokers and abrupt leader loss remain open.

Recompute both summaries and all three connection traces from the repository root. The raw archive includes the exact Rust, Java and Python applications used.

```sh
E=docs/evidence/perf/admin-sasl-renewal-20261204
R=$(mktemp -d)
tar -xzf "$E/raw.tar.gz" -C "$R"
python3 "$E/summarize.py" "$R/archive-0/calls.jsonl.gz" "$R/archive-1/calls.jsonl.gz" | diff - "$E/archive-summary.json"
python3 "$E/summarize.py" "$R/matched-0/calls.jsonl.gz" "$R/matched-1/calls.jsonl.gz" | diff - "$R/source-summary.json"
python3 "$E/count_connect.py" "$R/trace-before-expiry" | diff - "$R/trace-before.json"
python3 "$E/count_connect.py" "$R/trace-renewal" | diff - "$R/trace-renewal.json"
python3 "$E/count_connect.py" "$R/archive-trace" | diff - "$R/archive-trace.json"
for topology in local remote
do
    python3 docs/evidence/perf/admin-offset-list-20261204/summarize.py live \
        "$R/healthy-$topology-0/calls.jsonl.gz" "$R/healthy-$topology-1/calls.jsonl.gz" | diff - "$R/healthy-$topology-summary.json"
done
```

For a fresh matched run, set `KAFKA_DIST` to an unpacked Apache Kafka 4.4.0 distribution and `WORK` to an empty absolute directory. Use Linux, JDK 21, stable Rust, Python with confluent-kafka 2.16.2 linked to librdkafka 2.16.0, OpenSSL and three distinct allowed CPU IDs. The input crate hashes in the study identify the published build, previous main and measured candidate. The nested application uses the library's lockfile.

```sh
mkdir -p "$WORK/versions"
curl -fL https://static.crates.io/crates/partitionline/partitionline-0.2.0.crate -o "$WORK/published.crate"
echo "64a0f75a8c9b3c9854f90bc0760949e1e6b1bdd6e25c740c446f2b11314b0713  $WORK/published.crate" | sha256sum -c -
tar -xzf "$WORK/published.crate" -C "$WORK/versions"
for rev in d1eb5d5ccaf32b2793e5dbbab94e69cd67c88b6b ce184f3e7a772582916cdadd5af1af9c768c2099
do
    git worktree add --detach "$WORK/src-$rev" "$rev"
    CARGO_TARGET_DIR="$WORK/pkg-$rev" cargo package --locked --no-verify --manifest-path "$WORK/src-$rev/Cargo.toml"
    mkdir -p "$WORK/versions/$rev"
    tar -xzf "$WORK/pkg-$rev/package/partitionline-0.2.2.crate" -C "$WORK/versions/$rev"
done
python3 "$E/build.py" --before "$WORK/versions/d1eb5d5ccaf32b2793e5dbbab94e69cd67c88b6b/partitionline-0.2.2" \
    --candidate "$WORK/versions/ce184f3e7a772582916cdadd5af1af9c768c2099/partitionline-0.2.2" \
    --published "$WORK/versions/partitionline-0.2.0" --drivers "$R/sources" --kafka "$KAFKA_DIST" --output "$WORK/build"
for phase in 0 1
do
    python3 "$E/run.py" --runner "$R/sources/matrix.py" --build "$WORK/build" --kafka "$KAFKA_DIST" \
        --remote-broker-cpu 2 --broker-cpu 3 --client-cpu 4 --phase "$phase" --rounds 101 --output "$WORK/phase-$phase"
done
python3 "$E/summarize.py" "$WORK/phase-0/run/calls.jsonl.gz" "$WORK/phase-1/run/calls.jsonl.gz"
python3 "$E/run.py" --runner "$R/sources/trace.py" --build "$WORK/build" --kafka "$KAFKA_DIST" \
    --remote-broker-cpu 2 --broker-cpu 3 --client-cpu 4 --rounds 12 --verify-coordinator-move --output "$WORK/trace"
python3 "$E/count_connect.py" "$WORK/trace/run"
```

The final two commands require `strace`. To repeat the baseline freeze, use the same two phase commands with `pin.py`, 48 rounds and fresh output paths. To trace the prior release candidate, copy the built readers to a new directory, replace that copy's `bin/candidate` with its `bin/before`, then run the trace against that directory. The qualified crate and source hashes, counts and remaining coverage are available to automation. [Study JSON](study.json)
