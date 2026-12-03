# Client and broker measurements, 3 December 2026

The client comparison changes the Partitionline client while holding Apache
Kafka 4.3.1 fixed. The broker comparison changes the server while holding the
candidate client fixed. Both use the same one-partition, plaintext RF1 workload.
“Candidate” (named `main` in the data) means source
[`37561e42`](https://github.com/mingley/partitionline/commit/37561e42b4edc91a6fe85f660b08fe17bba71880).
The baseline is the published [0.2.0 crate](https://crates.io/crates/partitionline/0.2.0).

| Client | Server | Ack/s | p50 ms | p95 ms | p99 ms (range) | p99.9 ms | Fetch records/s (range) |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 0.2.0 | Apache 4.3.1 | 999.82 | 1.357 | 2.280 | 9.333 (8.029–34.953) | 29.952 | 6,381 (6,266–573,122) |
| Candidate | Apache 4.3.1 | 999.96 | 1.421 | 3.412 | 44.980 (5.043–52.291) | 68.203 | 2,500 (1,968–20,037) |
| Candidate | Partitionline RF1 | 999.93 | 1.096 | 1.838 | 15.315 (9.343–19.207) | 49.906 | 8,532 (2,885–8,620) |

Each number is the median of three per-run results. Latency covers scheduled
arrival through observed acknowledgment. At 1,000 offers/s this measures a
fixed-load response, leaving saturation throughput unknown. The candidate's
paired p99 differences from 0.2.0 on Apache were +42.958, +10.027 and −2.986 ms.
Switching that client from Apache to Partitionline changed p99 by −36.976,
−25.773 and +4.300 ms. The direction reversed in the third repetition of
both comparisons. Fetch throughput varied by nearly two orders of magnitude
within one cell. These results warrant a controlled repeat with per-process
CPU, I/O and Fetch timing before attributing a difference to either side.

All nine timed Produce runs acknowledged 20,000 measured records. All nine
Rust scans finished. After each scan, Apache's Java client verified the end
offset, all 30,000 contiguous offsets, complete 100-byte values and empty
keys/headers. Identical values limit duplicate/loss detection to offset and
count inconsistencies. Replication, security, grouped consumption, transactions
and unique-record histories need separate profiles.

## A timeout retained from the pilot

The first RF1 Rust scan stopped after 21,945 of 30,000 records at its 120 s
deadline. Java then verified all 30,000, and a separate Rust scan on the same
topic completed. The pilot kept an idle topic-admin client open, and the
retained log showed that connection being closed and reconnected. The final
runs dropped the admin client after topic creation and used a 30 s scan
deadline for every peer. The cause of the earlier stall remains open. Failed
scans contribute no throughput result to the comparison. Capture timed Fetch
requests, returned byte counts and positions if it recurs.

## Inputs and records

- Linux 6.18.64 x86_64, AMD EPYC 9V74, four vCPUs of quota and 16 GiB memory.
  Both local servers used CPUs 0–1. Clients and auditors used CPUs 2–3,
  with two Tokio workers. The services shared one VM and filesystem.
- Built both clients with stable Rust 1.100.1 in Cargo release mode with
  default features and their respective lockfiles. The public
  `bench_latency` and `bench_fetch` examples are byte-identical between
  the two sources. Apache used the 4.3.1 binary distribution and OpenJDK
  21.0.12.1. librdkafka 2.16.0 (confluent-kafka 2.16.2) created fresh
  one-partition topics in rotating trial order.
- Produce used `acks=1`, idempotence off, one connection, one in-flight
  request, one record per batch, zero linger, no compression and 100-byte
  values. Ten thousand warmup records preceded 20,000 fixed-rate offers.
  Apache's effective topic flush interval was one message and min ISR was
  one. Partitionline syncs the RF1 append before acknowledging. Comparable
  power-loss behavior and replicated acknowledgments require fault tests.
- Fetch read from offset zero with direct assignment, `read_uncommitted`,
  64 KiB total and per partition, one minimum byte, a 100 ms wait and at most
  1,000 records per poll. Throughput uses the 20,000 records after warmup.
  Fetch request latency, CPU and disk utilization were not captured.
- [Per-trial outcomes, effective Fetch settings and Java audits](trials.json)
  cover nine measured and three pilot runs. [Individual ack latencies](ack-latency-ns.csv.gz)
  retain nanoseconds per scheduled offer, one column per run. Each trial
  records the SHA-256 of its original Produce JSONL. The runner checks every
  sample and the reported percentiles using the repository replay tool.
  [API version snapshots](api-versions.json) contain `[key, min, max]`
  triples from ApiVersions v0 on the two live sockets.

## Reproduce

From a Linux checkout of the candidate or a descendant, set `KAFKA_DIST`
to an extracted Kafka 2.13/4.3.1 binary distribution and use an empty work
directory. These commands create three disposable topics per repetition.
The registry archive SHA-256 is
`64a0f75a8c9b3c9854f90bc0760949e1e6b1bdd6e25c740c446f2b11314b0713`.
[Apache distribution](https://archive.apache.org/dist/kafka/4.3.1/)

```sh
EVIDENCE="$PWD/docs/evidence/perf/rf1-client-broker-20261203"
RUN=$(mktemp -d)
mkdir "$RUN/bin" "$RUN/java"
curl -fsSL https://static.crates.io/crates/partitionline/partitionline-0.2.0.crate -o "$RUN/0.2.0.crate"
echo "64a0f75a8c9b3c9854f90bc0760949e1e6b1bdd6e25c740c446f2b11314b0713  $RUN/0.2.0.crate" | sha256sum -c -
tar -xzf "$RUN/0.2.0.crate" -C "$RUN"
for version in 0.2.0 main; do
  manifest="$PWD/Cargo.toml"
  if [ "$version" = 0.2.0 ]; then manifest="$RUN/partitionline-0.2.0/Cargo.toml"; fi
  cargo build --release --locked --manifest-path "$manifest" --target-dir "$RUN/target-$version" \
    --example bench_latency --example bench_fetch
  cp "$RUN/target-$version/release/examples/bench_latency" "$RUN/bin/bench-$version"
  cp "$RUN/target-$version/release/examples/bench_fetch" "$RUN/bin/fetch-$version"
done
cargo build --locked --release --manifest-path partitionline-broker/Cargo.toml --target-dir "$RUN/broker" --bin operator
javac -cp "$KAFKA_DIST/libs/*" -d "$RUN/java" benchmarks/runtime/tools/LatencyReadback.java
python3 -m venv "$RUN/venv"
"$RUN/venv/bin/pip" install confluent-kafka==2.16.2
sed "s|^log.dirs=.*|log.dirs=$RUN/apache-data|" "$EVIDENCE/server.properties" > "$RUN/server.properties"
"$KAFKA_DIST/bin/kafka-storage.sh" format --standalone --config "$RUN/server.properties" \
  --cluster-id "$("$KAFKA_DIST/bin/kafka-storage.sh" random-uuid)"
KAFKA_HEAP_OPTS="-Xms256m -Xmx512m" taskset -c 0,1 "$KAFKA_DIST/bin/kafka-server-start.sh" \
  "$RUN/server.properties" > "$RUN/apache.log" 2>&1 &
apache_pid=$!
taskset -c 0,1 "$RUN/broker/release/operator" serve --data "$RUN/rf1" \
  --listen 127.0.0.1:28934 --advertise-host 127.0.0.1 --cluster bench-local --broker-id 1 > "$RUN/rf1.log" 2>&1 &
rf1_pid=$!
trap 'kill "$rf1_pid" "$apache_pid" 2>/dev/null || true' EXIT
```

After both listeners are ready, run the comparison in the same shell. It
writes the raw Produce, Fetch and Java logs and a summary into a new directory.

```sh
taskset -c 2,3 "$RUN/venv/bin/python" "$EVIDENCE/run.py" "$RUN/bin" "$RUN/java:$KAFKA_DIST/libs/*" \
  "$RUN/results" --apache 127.0.0.1:28932 --rf1 127.0.0.1:28934
```
