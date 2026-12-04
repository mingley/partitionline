# Kafka consumer first-poll latency and fixed-reader broker readback

On RF1 with 64 records per batch and an 8,192-record committed poll, Partitionline delivered its first records in **3.01 ms**, versus 16.82 ms on preceding Rust and 4.34 ms in Java. The candidate verified **10,977,142 records/s** across the complete 262,144-record scan. [All client and broker measurements](summary.json) · [Raw observations](raw.tar.gz)

## Consumer throughput on fixed brokers

Each row has 32 scans per client across two CPU placements. Rust uses its public 32 MiB buffer. Rust, Java 4.4.0 and native librdkafka use manual assignment, 1 MiB maximum Fetch and partition sizes, 10 ms maximum wait and disabled auto-commit. Each client checks every expected partition, offset and decimal value. The one-record-batch topic has 49,152 records. The 64-record-batch topic has 262,144. In each layout the stopped encoded history matches on both brokers. Rates are median verified records/s. Ratios use matched rounds and carry 95% intervals from 5,000 bootstrap samples within placement. [Configuration and identities](builds.json) · [Independent reader implementations](../client-fetch-pages-20261203/README.md)

### `read_committed`

| Broker | Records/batch | Poll cap | Prior Rust | Candidate | Java | librdkafka | Candidate / prior | Candidate / Java | Candidate / librdkafka |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Apache | 1 | 256 | 3,391,752 | 3,048,013 | 1,570,109 | 2,010,461 | 0.90× (0.81–1.02) | 1.94× (1.58–2.20) | 1.52× (1.24–1.83) |
| Apache | 1 | 8192 | 2,666,618 | 2,911,279 | 1,683,773 | 2,283,763 | 1.09× (0.91–1.30) | 1.73× (1.36–2.05) | 1.27× (1.07–1.57) |
| Apache | 64 | 256 | 6,506,441 | 8,758,931 | 3,664,632 | 5,138,982 | 1.35× (1.20–1.47) | 2.39× (1.96–2.91) | 1.70× (1.59–2.10) |
| Apache | 64 | 8192 | 7,087,571 | 9,024,763 | 5,982,224 | 4,999,272 | 1.27× (1.15–1.43) | 1.51× (1.31–1.96) | 1.81× (1.68–1.98) |
| RF1 | 1 | 256 | 3,136,342 | 3,278,073 | 1,470,476 | 2,414,068 | 1.05× (0.92–1.36) | 2.23× (1.64–2.58) | 1.36× (1.20–1.92) |
| RF1 | 1 | 8192 | 3,460,811 | 3,537,869 | 2,089,981 | 2,357,945 | 1.02× (0.93–1.19) | 1.69× (1.40–1.91) | 1.50× (1.36–1.79) |
| RF1 | 64 | 256 | 4,537,985 | 10,041,485 | 3,612,018 | 6,091,741 | 2.21× (1.72–2.75) | 2.78× (1.84–3.67) | 1.65× (1.51–1.85) |
| RF1 | 64 | 8192 | 6,974,641 | 10,977,142 | 4,958,213 | 5,038,682 | 1.57× (1.50–2.07) | 2.21× (1.75–2.62) | 2.18× (1.94–2.47) |

### `read_uncommitted`

| Broker | Records/batch | Poll cap | Prior Rust | Candidate | Java | librdkafka | Candidate / prior | Candidate / Java | Candidate / librdkafka |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Apache | 1 | 256 | 3,398,536 | 3,292,672 | 1,790,058 | 2,327,118 | 0.97× (0.87–1.08) | 1.84× (1.36–2.26) | 1.41× (1.29–1.63) |
| Apache | 1 | 8192 | 3,271,350 | 3,650,617 | 2,171,282 | 2,321,601 | 1.12× (0.98–1.24) | 1.68× (1.33–1.90) | 1.57× (1.38–1.80) |
| Apache | 64 | 256 | 6,582,159 | 8,963,123 | 3,805,821 | 5,228,078 | 1.36× (1.22–1.57) | 2.36× (1.62–2.93) | 1.71× (1.52–1.88) |
| Apache | 64 | 8192 | 6,839,821 | 9,548,089 | 6,252,939 | 5,191,135 | 1.40× (1.28–1.52) | 1.53× (1.27–2.07) | 1.84× (1.68–2.11) |
| RF1 | 1 | 256 | 3,458,720 | 3,611,422 | 1,938,532 | 2,432,471 | 1.04× (0.90–1.21) | 1.86× (1.54–2.10) | 1.48× (1.23–2.06) |
| RF1 | 1 | 8192 | 3,609,125 | 3,781,456 | 2,258,927 | 2,596,143 | 1.05× (1.00–1.09) | 1.67× (1.34–2.18) | 1.46× (1.38–1.55) |
| RF1 | 64 | 256 | 5,272,717 | 10,631,747 | 3,994,954 | 5,852,216 | 2.02× (1.62–2.56) | 2.66× (2.01–3.30) | 1.82× (1.70–2.00) |
| RF1 | 64 | 8192 | 7,104,123 | 11,270,235 | 6,457,514 | 5,693,966 | 1.59× (1.53–1.79) | 1.75× (1.56–2.03) | 1.98× (1.85–2.09) |

## Time to first poll and full-scan tails

Times are p50 / p95 / p99 in milliseconds, measured from assignment through first delivery or final verification. The scan includes all later polls. The raw rows also retain per-poll durations, record counts, process CPU ticks and setup/shutdown clocks. [Per-client scan, poll and lifecycle distributions](summary.json)

| Isolation | Broker | Batch | Cap | Prior first | Candidate first | Java first | librdkafka first | Candidate full scan |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| committed | Apache | 1 | 256 | 3.55 / 6.14 / 6.59 | 3.99 / 8.13 / 16.95 | 3.53 / 9.05 / 20.70 | 7.92 / 17.18 / 21.04 | 16.13 / 26.88 / 38.23 |
| committed | Apache | 1 | 8192 | 4.04 / 11.34 / 26.84 | 3.68 / 8.22 / 8.79 | 6.84 / 16.07 / 46.07 | 7.13 / 18.34 / 19.94 | 16.88 / 25.92 / 27.89 |
| committed | Apache | 64 | 256 | 13.40 / 28.86 / 30.59 | 2.10 / 5.25 / 33.91 | 3.51 / 8.37 / 15.50 | 15.35 / 52.34 / 59.66 | 29.93 / 55.23 / 60.03 |
| committed | Apache | 64 | 8192 | 12.37 / 22.63 / 31.04 | 3.56 / 6.39 / 10.80 | 5.02 / 17.56 / 30.79 | 15.97 / 50.17 / 83.15 | 29.05 / 79.77 / 201.90 |
| committed | RF1 | 1 | 256 | 3.93 / 15.92 / 30.80 | 3.77 / 7.49 / 17.32 | 3.62 / 13.58 / 16.23 | 6.26 / 13.60 / 14.14 | 15.00 / 31.42 / 156.14 |
| committed | RF1 | 1 | 8192 | 3.98 / 4.83 / 9.38 | 3.91 / 7.06 / 9.00 | 5.13 / 15.77 / 18.05 | 6.32 / 13.46 / 14.46 | 13.89 / 23.56 / 28.41 |
| committed | RF1 | 64 | 256 | 25.83 / 91.87 / 106.83 | 2.00 / 5.29 / 6.57 | 2.79 / 9.20 / 48.26 | 9.49 / 28.64 / 29.60 | 26.11 / 38.47 / 44.37 |
| committed | RF1 | 64 | 8192 | 16.82 / 66.19 / 121.85 | 3.01 / 4.16 / 4.17 | 4.34 / 14.22 / 16.22 | 13.87 / 29.11 / 32.89 | 23.88 / 34.23 / 39.05 |
| uncommitted | Apache | 1 | 256 | 3.55 / 7.35 / 8.06 | 3.58 / 9.01 / 9.24 | 3.35 / 12.99 / 18.34 | 6.71 / 17.03 / 17.42 | 14.93 / 29.57 / 32.79 |
| uncommitted | Apache | 1 | 8192 | 3.75 / 10.22 / 13.78 | 3.75 / 6.88 / 18.09 | 5.59 / 9.79 / 50.61 | 6.80 / 20.10 / 35.03 | 13.46 / 28.77 / 30.21 |
| uncommitted | Apache | 64 | 256 | 15.58 / 92.79 / 171.67 | 2.35 / 5.96 / 6.07 | 4.27 / 9.67 / 10.34 | 14.22 / 26.97 / 147.90 | 29.26 / 54.14 / 61.13 |
| uncommitted | Apache | 64 | 8192 | 15.24 / 28.30 / 29.35 | 3.66 / 5.46 / 7.58 | 4.32 / 10.68 / 32.37 | 15.09 / 82.10 / 84.17 | 27.46 / 46.26 / 100.69 |
| uncommitted | RF1 | 1 | 256 | 3.78 / 5.60 / 20.27 | 3.72 / 7.09 / 12.84 | 3.31 / 8.15 / 10.46 | 5.71 / 16.49 / 65.29 | 13.61 / 26.91 / 32.08 |
| uncommitted | RF1 | 1 | 8192 | 3.96 / 5.22 / 51.25 | 3.74 / 7.32 / 10.61 | 3.85 / 14.67 / 17.71 | 5.49 / 10.71 / 17.83 | 13.00 / 26.29 / 31.36 |
| uncommitted | RF1 | 64 | 256 | 22.47 / 78.41 / 82.83 | 2.03 / 2.77 / 5.09 | 2.77 / 12.93 / 16.87 | 11.55 / 30.19 / 33.16 | 24.66 / 37.32 / 50.07 |
| uncommitted | RF1 | 64 | 8192 | 16.47 / 33.85 / 52.09 | 2.98 / 3.86 / 4.15 | 3.23 / 13.74 / 14.78 | 12.81 / 20.67 / 27.66 | 23.26 / 34.13 / 34.37 |

In 12 of 16 cells Rust delivered its first records sooner than Java at the median. Rust's median verified throughput exceeded Java in 16 cells. The paired throughput interval excluded equality in 16.

## Progress against the 69× client goal

The pins come from prospective runs of published 0.2.0 on these same histories. RF1 pin series with timeouts remain open. Concurrent comparisons used a separate run of published 0.2.0 and the candidate in 20 matched rounds per Apache cell. The two ratios have different denominators. [Original pin attempts, including timeouts](../stable-fetch-20261204/README.md)

| Isolation | Broker | Batch | Cap | 0.2.0 pin completed | Pin records/s | Candidate / pin | Candidate / concurrent 0.2.0 |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| committed | Apache | 1 | 256 | 4/4 | 158,320 | 19.25× | 34.39× (21.49–46.41) |
| committed | Apache | 1 | 8192 | 4/4 | 99,378 | 29.29× | 26.23× (17.16–61.34) |
| committed | Apache | 64 | 256 | 4/4 | 199,631 | 43.88× | 17.50× (8.06–22.20) |
| committed | Apache | 64 | 8192 | 4/4 | 215,327 | 41.91× | 28.57× (17.32–50.96) |
| committed | RF1 | 1 | 256 | 0/4 | open | open | open |
| committed | RF1 | 1 | 8192 | 0/4 | open | open | open |
| committed | RF1 | 64 | 256 | 0/4 | open | open | open |
| committed | RF1 | 64 | 8192 | 0/4 | open | open | open |
| uncommitted | Apache | 1 | 256 | 6/6 | 94,359 | 34.90× | 27.12× (20.20–38.84) |
| uncommitted | Apache | 1 | 8192 | 6/6 | 34,632 | 105.41× | 31.19× (20.17–45.19) |
| uncommitted | Apache | 64 | 256 | 6/6 | 126,515 | 70.85× | 28.95× (12.49–57.16) |
| uncommitted | Apache | 64 | 8192 | 6/6 | 188,205 | 50.73× | 33.42× (21.42–65.74) |
| uncommitted | RF1 | 1 | 256 | 1/6 | open | open | open |
| uncommitted | RF1 | 1 | 8192 | 0/6 | open | open | open |
| uncommitted | RF1 | 64 | 256 | 2/6 | open | open | open |
| uncommitted | RF1 | 64 | 8192 | 0/6 | open | open | open |

## Checked batches and control runs

The network decoder checks every batch CRC. For an eligible contiguous, uncompressed response on one assigned partition, it validates each record’s key and value ranges, timestamp and offset before the first poll returns. It constructs records for two polls at a time, with a 1,024-record minimum and whole-batch boundaries. A deferred window carries its expected cursor, log start, high watermark and last stable offset. A cancelled poll refetches from the last applied cursor. Pause retains pending data and seek discards it. Single-record layouts, transactions, headers, compression, gaps and tight buffers use the existing decoder. [Consumer resource contract](../../../resource-contract.md#consumer) · [Apache Kafka CompletedFetch](https://github.com/apache/kafka/blob/4.4.0/clients/src/main/java/org/apache/kafka/clients/consumer/internals/CompletedFetch.java)

The initial implementation also deferred single-record batches. In a separate three-process trial, full-scan rates on the 256-record poll fell to 0.83× (0.71–0.93) on Apache and 0.89× (0.83–0.92) on RF1. The release candidate keeps the single-record layout on the original decoder. The raw archive retains the pilot source patch, binary identities, both CPU placements and all attempts.

The final control rotated two processes running the identical candidate executable against preceding Rust on 64-record batches at uncommitted isolation. Each row has 48 rounds.

| Broker | Cap | Candidate / prior throughput | Candidate / identical throughput | Prior / candidate first delivery |
| --- | ---: | ---: | ---: | ---: |
| Apache | 256 | 1.42× (1.32–1.50) | 1.01× (0.95–1.06) | 5.76× (4.22–6.34) |
| Apache | 8192 | 1.42× (1.28–1.50) | 1.00× (0.91–1.07) | 4.03× (2.97–4.75) |
| RF1 | 256 | 1.62× (1.58–1.65) | 1.05× (1.01–1.07) | 7.82× (7.21–8.13) |
| RF1 | 8192 | 1.57× (1.54–1.61) | 0.99× (0.97–1.01) | 5.53× (5.18–5.69) |

On RF1 with a 256-record cap the two identical candidate processes themselves differed by 5% (1.01–1.07×). That gives a measure of process and scheduling variation within this host.

## Broker readback

The historical RF1 baseline is 95,632 records/s and its 69× target is 6,598,608. The original Java producer and Python/librdkafka verifier measured **1,221,761 records/s on RF1 and 636,263 on Apache**, across six fresh 4,500-record histories per process slot. RF1 reached 12.78× its pin, with 5.40× left. The paired RF1/Apache rate ratio was 1.92× (1.65–4.98). The second process running the identical RF1 executable measured 1,173,544. Original writes use RF1, local sync, acks=1, one in-flight request, no idempotence, no compression and zero retries. Each Java-written history kept its actual batch layout. [Original reader, scan tails and producer p99](broker.json) · [Pinned reader and settings](../fixed-java-rf1-20261203/README.md)

A separate native librdkafka 2.16.0 reader verified every decimal value and offset on stopped copies of those same six histories per server. It used identical code, 1 MiB Fetch, 256 records per application poll and CRC checking on both brokers. Each topic ran 16 times per process placement, with server order alternated. The native clock includes manual assignment, polling and verification. The ratios are paired by topic, placement and round. The interval resamples the six generated histories and the rounds within each placement.

| Server | Verified scans | Median records/s | First p50 / p95 / p99 ms | Scan p50 / p95 / p99 ms |
| --- | ---: | ---: | ---: | ---: |
| RF1 | 192/192 | 2,408,528 | 1.62 / 2.98 / 4.84 | 1.87 / 3.19 / 5.06 |
| Apache | 192/192 | 1,243,908 | 3.33 / 9.75 / 27.50 | 3.62 / 9.95 / 28.04 |

RF1 / Apache with the fixed native reader was 1.77× (1.58–2.06). The original verifier still owns the 6,598,608 records/s target. The native reader's first-delivery and CPU receipts help localize work in the client/server path. Socket-write time inside the broker still needs separate instrumentation.

## Remaining qualification

All results are from one Linux x86_64 host. Both brokers serve ordinary, single-partition histories in the client throughput matrix. Live transaction visibility previously agreed among Rust, Java and librdkafka on stock Apache. Group consumption, TLS/SASL, multi-partition scheduling, compressed and compacted workloads, RF3, sustained load and independent-host tails remain separate qualification work. The RF1 operator advertises seven API keys and Apache 4.4.0 advertises 77 on these listeners. [Version and behavior matrix](../../../support.md) · [Release and production milestones](../../../plan/next-work.md#wire-and-recovery-priorities)

## Reproduce the comparisons

From the repository root, the summaries require Python 3.11 or newer. The raw archive contains the individual scans, failed attempts, process and reader identities, Kafka API versions, topic layouts and Java producer receipts.

```sh
D=docs/evidence/perf/poll-window-20261204
W=$(mktemp -d)
tar -xzf "$D/raw.tar.gz" -C "$W"
python3 -B "$D/summarize.py" "$W" "$W/summary.json"
cmp "$D/summary.json" "$W/summary.json"
python3 -B docs/evidence/perf/rf1-catchup-20261204/report.py "$W" --fresh >"$W/broker.json"
cmp "$D/broker.json" "$W/broker.json"
```

For live measurements use Linux, Rust 1.100.1, JDK 21, Apache Kafka 4.4.0, Python 3.12, confluent-kafka 2.16.2 and librdkafka 2.16.0. Set `KAFKA_DIST`, `RDKAFKA_INCLUDE`, `RDKAFKA_LIBRARY` and `OPERATOR` to the pinned distribution, include directory, shared library and release-built RF1 binary. Use two available pairs of CPU IDs for the two placements. The measured server source is identical to the operator pin. [Build the operator](../rf1-catchup-20261204/README.md#reproduce) · [Peer prerequisites](../client-fetch-pages-20261203/README.md#reproduce-on-linux) · [Binary identities](builds.json)

```bash
D=docs/evidence/perf/poll-window-20261204
S=docs/evidence/perf/stable-fetch-20261204
drivers=docs/evidence/perf/client-fetch-pages-20261203
W=$(mktemp -d)
curl -fsSL https://static.crates.io/crates/partitionline/partitionline-0.2.0.crate -o "$W/published.crate"
for pair in 'before 89f298cfb084fa158da6b2536bd87f46253a6854' 'candidate 09daaa3cf04a4d6ccd3b8c02b775599dede737f1'; do
  read -r name rev <<< "$pair"
  git worktree add --detach "$W/$name-src" "$rev"
  cargo package --locked --no-verify --manifest-path "$W/$name-src/Cargo.toml" --target-dir "$W/pkg-$name"
  cp "$W/pkg-$name/package/partitionline-0.2.2.crate" "$W/$name.crate"
done
for name in before candidate published; do
  python3 -B "$S/build.py" --drivers "$drivers" --output "$W/readers" --target "$W/build" rust --name "$name" --archive "$W/$name.crate"
done
python3 -B "$S/build.py" --drivers "$drivers" --output "$W/readers" --target "$W/build" peers \
  --kafka "$KAFKA_DIST" --include "$RDKAFKA_INCLUDE" --librdkafka "$RDKAFKA_LIBRARY"
python3 -B docs/evidence/perf/rf1-catchup-20261204/prepare.py --kafka "$KAFKA_DIST" \
  --operator "$OPERATOR" --output "$W/seed" --broker-cpu 3 --client-cpu 4

run_series() {
  python3 -B "$S/run.py" --results "$W/seed" --output "$W/$1" --kafka "$KAFKA_DIST" --operator "$OPERATOR" \
    --readers "$W/readers" --isolation "$2" --mode "$3" --phase "$4" --rounds "$5" --warmups 2 \
    --broker-cpu "$6" --client-cpu "$7" "${@:8}"
}
for phase in 0 1; do
  if [[ $phase == 0 ]]; then levels='read_committed read_uncommitted'; bc=3; cc=4; else levels='read_uncommitted read_committed'; bc=0; cc=1; fi
  for level in $levels; do run_series "$level-$phase" "$level" compare "$phase" 16 "$bc" "$cc"; done
done
python3 -B docs/evidence/perf/rf1-release-profile-20261204/fresh.py --kafka "$KAFKA_DIST" \
  --before "$OPERATOR" --candidate "$OPERATOR" --output "$W/fresh" --broker-cpu 0 --client-cpu 1
for phase in 0 1; do
  if [[ $phase == 0 ]]; then bc=3; cc=4; else bc=0; cc=1; fi
  python3 -B "$D/broker_reader.py" --fresh "$W/fresh" --output "$W/native-$phase" --kafka "$KAFKA_DIST" \
    --operator "$OPERATOR" --reader "$W/readers/bin/librdkafka" --phase "$phase" --broker-cpu "$bc" --client-cpu "$cc"
done
for phase in 0 1; do
  if [[ $phase == 0 ]]; then bc=3; cc=4; else bc=0; cc=1; fi
  for level in read_committed read_uncommitted; do run_series "confirm-$level-$phase" "$level" confirm "$phase" 10 "$bc" "$cc"; done
  run_series "guard-$phase" read_uncommitted repeat "$phase" 24 "$bc" "$cc" --batched-repeat
done
```

The pilot applied the archived `pilot/working-source.patch` to the preceding revision and used the same Rust benchmark driver. To rerun its two-process control, build the resulting working tree with `cargo package --allow-dirty --locked --no-verify` and use its reader as the candidate in a fresh reader directory. Run the committed-isolation `repeat` mode with 12 rounds and two warmups per placement. Copy its two output directories under `$W/pilot/repeat-0` and `$W/pilot/repeat-1` before running the full summarizer. The accepted candidate has its own source and executable hashes.

```sh
cargo test --locked --test fetch_buffer_budget --test consumer_fetch_semantics
cargo test --locked --all-features --test fetch_buffer_budget --test consumer_fetch_semantics
```

To check the packaged consumer through its public API, use the same stopped histories, servers and build inputs from the live run. This separately checks decoded bytes after each poll, first-fetch cursor, pause, seek and delivery metrics on both isolation levels and servers. The transaction driver also checks an open, aborted and committed history on Apache with three clients.

```bash
python3 -B "$S/build_transaction.py" --archive "$W/candidate.crate" --kafka "$KAFKA_DIST" \
  --output "$W/probe" --target "$W/probe-build"
mkdir -p "$W/probe/src/bin"
cp "$D/verify_pending.rs" "$W/probe/src/bin/verify_pending.rs"
cargo build --locked --release --manifest-path "$W/probe/Cargo.toml" --bin verify_pending \
  --target-dir "$W/probe-build" --message-format=json >"$W/probe-build.jsonl"
reader=$(python3 - "$W/probe-build.jsonl" <<'PY'
import json, sys
with open(sys.argv[1]) as lines:
    binary, = (row["executable"] for line in lines if (row := json.loads(line)).get("target", {}).get("name") == "verify_pending" and row.get("executable"))
print(binary)
PY
)
python3 -B "$D/verify_package.py" --results "$W/seed" --output "$W/probe-ordinary" \
  --kafka "$KAFKA_DIST" --operator "$OPERATOR" --reader "$reader" --broker-cpu 3 --client-cpu 4
python3 -B "$S/transactions.py" --results "$W/seed" --output "$W/probe-transactions" --kafka "$KAFKA_DIST" \
  --operator "$OPERATOR" --reader "$W/probe/transaction-reader" --java "$W/probe/java" --broker-cpu 3 --client-cpu 4
```
