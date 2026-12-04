# Apache Kafka 4.4.0 and Partitionline RF1 with a fixed Java producer

The same Apache Java 4.4.0 producer wrote 4,500 unique values per run to each
broker. Librdkafka 2.16.0 then verified every value against its expected
offset and each high watermark. Eight runs yielded 36,000 verified records.
Partitionline used the default release-mode operator installed from the
[9ddf4057 broker archive](https://github.com/mingley/partitionline/commit/9ddf405745727571305320c594d72be38e2e0abe).
The [fixed-Apache client comparison](../rf1-client-broker-20261203/README.md)
measures the Rust client separately.

| Broker | Steady acks/s | Produce p50 ms | p95 ms | p99 ms (range) | p99.9 ms | Verified scan records/s (range) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Apache Kafka 4.4.0 | 997.32 | 519 | 1,120.5 | 1,156 (1,057–1,244) | 1,161.5 | 488,934 (83,314–647,451) |
| Partitionline RF1 | 1,076.96 | 13.5 | 613.5 | 654.5 (592–748) | 662 | 95,632 (93,563–454,747) |

Each cell is the median of four run-level statistics. Orders within the four
pairs were Apache first, RF1 first, RF1 first, Apache first. RF1's Produce
p99 was lower by 543, 464, 496 and 461 ms respectively. Apache's median
complete readback rate was higher, with substantial variation on both servers.
The medians of broker process CPU during the Java invocation were 2.54 s for
Apache and 0.29 s for RF1. Median resident memory sampled immediately afterward
was 395.46 MiB and 3.88 MiB respectively. The Apache process includes the JVM
and the controller. These short runs cover one offered load on a shared VM.
The saturation, replicated durability, authenticated workload and independent
host measurements remain open.

## How to interpret the measurements

- The Java tool offered 1,000 records/s, excluded 500 warmup callbacks, then
  reported the remaining 4,000. Its latency is measured from send to callback.
  Scheduled arrival, admission delays before send and individual samples
  are unavailable. Its achieved steady rate can exceed the configured offer
  rate when outstanding requests drain. The retained Java output includes
  both whole-run and steady summaries.
- One fresh topic, one partition, RF1, min ISR 1, plaintext, one connection,
  acks=1, one in-flight request, Java `batch.size=0`, zero linger, zero
  retries, idempotence disabled, no compression. Each value is the UTF-8
  decimal representation of its zero-based sequence. Apache used
  `log.flush.interval.messages=1`. The RF1 operator syncs its journal
  before acknowledgment.
  The stored logs contained one to three records per Kafka batch.
  [Observed batch sizes](../rf1-fetch-readback-20261203/original-layout.json)
- Librdkafka checked both watermarks before starting its clock. It then
  assigned partition zero, consumed in groups of up to 256 and checked
  offsets and bytes. Scan throughput is 4,500 divided by elapsed seconds.
  This timing includes client delivery and verification. Fetch RPC latency,
  disk I/O, peak memory and production power-loss behavior need separate runs.
- The host ran Linux 6.18.64 x86_64 on AMD EPYC 9V74 with four vCPUs of quota.
  Both servers used logical CPU 3 on the same filesystem. Only the selected
  server handled test traffic. Java and the reader used CPU 4. The Java runtime
  was OpenJDK 21.0.12.1, the Rust runtime had one Tokio worker, and the Python
  binding was confluent-kafka 2.16.2. The short 300-record pilot ran before
  the measured pairs and is retained separately.

[All eight measured trials and complete Java stdout](trials.json) ·
[Pilot](pilot.json) · [Runner and verifier](run.py) ·
[Apache distribution, checksum and live wire reply](../../client/apache-4.4.0-20261203/README.md)

## Reproduce on Linux

Use a fresh directory on one filesystem, the extracted Apache 4.4.0 binary
distribution in `KAFKA_DIST`, Java 21 and two available logical CPUs.
Run from the repository root. The example uses loopback ports 28932–28934.

```bash
repo="$PWD"
work=$(mktemp -d)
evidence="$repo/docs/evidence/perf/fixed-java-rf1-20261203"
cargo install --locked --path partitionline-broker --bin operator --root "$work/install"
python3 -m venv "$work/venv"
"$work/venv/bin/pip" install confluent-kafka==2.16.2
sed "s|^log.dirs=.*|log.dirs=$work/apache-data|" \
  "$repo/docs/evidence/perf/rf1-client-broker-20261203/server.properties" > "$work/server.properties"
export KAFKA_HEAP_OPTS="-Xms192m -Xmx256m"
"$KAFKA_DIST/bin/kafka-storage.sh" format --standalone --config "$work/server.properties" \
  --cluster-id "$("$KAFKA_DIST/bin/kafka-storage.sh" random-uuid)"
taskset -c 3 "$KAFKA_DIST/bin/kafka-server-start.sh" "$work/server.properties" >"$work/apache.log" 2>&1 &
apache_pid=$!
TOKIO_WORKER_THREADS=1 taskset -c 3 "$work/install/bin/operator" serve --data "$work/rf1" \
  --listen 127.0.0.1:28934 --advertise-host 127.0.0.1 --cluster java-rf1 >"$work/rf1.log" 2>&1 &
rf1_pid=$!
trap 'kill "$apache_pid" "$rf1_pid" 2>/dev/null || true' EXIT
"$KAFKA_DIST/bin/kafka-topics.sh" --bootstrap-server 127.0.0.1:28932 --list
for profile in pilot paired; do
  extra=()
  if [[ "$profile" == pilot ]]; then extra=(--pilot --count 300 --warmup 50); fi
  taskset -c 4 "$work/venv/bin/python" "$evidence/run.py" "$KAFKA_DIST" \
    127.0.0.1:28932 127.0.0.1:28934 "$work/$profile" \
    --apache-pid "$apache_pid" --rf1-pid "$rf1_pid" "${extra[@]}"
done
```
