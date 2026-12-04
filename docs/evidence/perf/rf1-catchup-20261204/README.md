# Kafka broker restart and verified consumer catch-up

The RF1 operator opened two stopped partitions containing **311,296 acknowledged records** in 28.95 ms at the median, measured from process launch to the first byte-checked Kafka Fetch. The preceding operator took 104.65 ms and Apache Kafka 4.4.0 took 5,613.21 ms. Full recovery followed by independent consumption of both histories took 128.93 ms, 209.67 ms and 6,014.97 ms respectively. Each broker ran 24 measured restarts on the same host. [Restart times, syscall counts and paired intervals](summary.json)

## Original 69× RF1 readback target

The unchanged Java-written, Python-verified 4,500-record scan reached **1,018,091 records/s on Partitionline and 448,013 on Apache** in six freshly written pairs. The preceding RF1 build reached 1,107,695. The candidate was 10.65× the historical 95,632 RF1 baseline, 2.27× contemporary Apache and 0.92× the preceding build. The latter comparison's paired 95% interval was 0.66–1.18×. The goal is **6,598,608 records/s** and needs a further 6.48×. [Full fresh results, first delivery and producer acknowledgements](fresh.json) · [Historical acceptance clock and configuration](../fixed-java-rf1-20261203/README.md)

| Broker | Verified records/s | First delivery p50 ms | Full scan p95 / p99 ms |
| --- | ---: | ---: | ---: |
| Previous RF1 | 1,107,695 | 2.45 | 5.82 / 6.18 |
| Candidate RF1 | 1,018,091 | 2.81 | 6.80 / 7.36 |
| Apache 4.4.0 | 448,013 | 8.16 | 50.38 / 59.96 |

All 81,000 offsets and values matched. With six scans per broker the upper percentiles closely follow the slowest runs. A separate stopped-broker control took 1.610 ms to return and verify 4,500 already-queued messages. The entire original scan has a 0.682 ms budget at the target rate. [External reader controls and earlier six-pair run](../rf1-reader-queue-20261204/README.md)

## Restart and data integrity

The operator buffers consecutive journal reads and reuses one payload allocation while validating assigned Kafka records. It verifies journal headers, payload CRCs, the synchronized complete file and every Kafka record's batch range before serving. On this workload the process's median read-system-call count to the first verified Fetch fell from 213,030 to 2,192. Linux includes socket and other reads in this counter. [Source change and boundary test](https://github.com/mingley/partitionline/commit/96b3e6d62c78025d2227094ae9fb356216b585ab)

| Broker | First verified Fetch p50 / p95 / p99 ms | Both histories verified p50 / p95 / p99 ms | Launch through verification, records/s |
| --- | ---: | ---: | ---: |
| Previous RF1 | 104.65 / 138.40 / 173.55 | 209.67 / 426.50 / 550.87 | 1,484,802 |
| Candidate RF1 | 28.95 / 40.79 / 44.49 | 128.93 / 230.30 / 285.45 | 2,414,580 |
| Apache 4.4.0 | 5,613.21 / 6,053.30 / 6,352.82 | 6,014.97 / 6,487.07 / 6,672.95 | 51,755 |

First verified Fetch improved 3.61× (3.48–3.92) against previous RF1. Launch through full verification improved 1.63× (1.53–1.78). The full operation reached 4.47× its separate historical pin of 540,331 records/s. Its 69× target is 37,282,839. Each start used a fresh copy of a stopped store with a warm OS page cache. Apache includes JVM launch and single-node KRaft recovery. The first successful Fetch v6 had to match the stored batch and the partition watermarks. A fixed native consumer then checked every offset and value in both partitions. [Frozen per-scenario pins](pins.json) · [Restart collector](restart.py)

On both RF1 builds, forced process termination immediately after two successful Produce acknowledgements preserved the new offsets 49,152 and 262,144. After restart the stock Java consumer verified all 311,298 records. An incomplete four-byte header was repaired to the exact original journal. A damaged payload was rejected, and a complete record with a wrong base offset was rejected even after recomputing both journal checksums. Only the incomplete suffix was removed in that case. [Reproduction of the four process controls](recovery_checks.py) · [Checksums and results](study.json)

## Warm broker comparison with fixed external clients

Java and native C read 49,152 single-record batches or 262,144 records in batches of 64. The two stored Kafka byte streams were identical between brokers, including offsets, timestamps, CRCs and leader epochs. Each median covers 72 measured scans per broker, reader and page size. Each reader checked both watermarks before timing assignment through the final verified offset and decimal payload. The historical pins came from separate baseline-only processes before candidate timing. The interval beside each peer ratio is a paired within-phase 95% bootstrap interval on this host. [Stopped disk hashes and exact client binaries](study.json) · [Raw scans](raw.tar.gz)

| Fixed client | Records/batch | Page | Own pin, records/s | Previous RF1 | Candidate RF1 | Apache 4.4.0 | Candidate / pin | Candidate / Apache (95%) |
| --- | ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Java | 1 | 64 KiB | 20,445 | 1,685,621 | 1,732,500 | 1,365,325 | 84.74× | 1.27× (1.17–1.41) |
| librdkafka C | 1 | 64 KiB | 20,588 | 2,126,284 | 2,043,986 | 1,716,290 | 99.28× | 1.19× (1.14–1.34) |
| Java | 1 | 1 MiB | 379,252 | 2,990,473 | 3,136,237 | 3,153,346 | 8.27× | 0.99× (0.88–1.08) |
| librdkafka C | 1 | 1 MiB | 309,607 | 2,503,524 | 2,417,325 | 2,542,977 | 7.81× | 0.95× (0.90–1.00) |
| Java | 64 | 64 KiB | 109,079 | 5,292,148 | 5,832,669 | 4,275,101 | 53.47× | 1.36× (1.14–1.49) |
| librdkafka C | 64 | 64 KiB | 110,239 | 6,143,605 | 6,013,300 | 5,506,144 | 54.55× | 1.09× (1.05–1.13) |
| Java | 64 | 1 MiB | 2,026,527 | 7,296,190 | 7,506,011 | 7,177,983 | 3.70× | 1.05× (0.83–1.26) |
| librdkafka C | 64 | 1 MiB | 1,490,811 | 5,115,221 | 5,123,328 | 5,186,560 | 3.44× | 0.99× (0.94–1.03) |

The two single-record, 64 KiB cases exceeded 69× their own historical RF1 pins. Six long-history cells and the original 4,500-record target remain below 69×. All four 64 KiB comparisons favored RF1 on this host. Every 1 MiB comparison interval included a throughput tie with Apache. [Per-cell targets](pins.json)

| Client | Records/batch | Page | Previous p95 / p99 ms | Candidate p95 / p99 ms | Apache p95 / p99 ms |
| --- | ---: | --- | ---: | ---: | ---: |
| Java | 1 | 64 KiB | 60.65 / 106.76 | 64.89 / 117.03 | 59.69 / 125.40 |
| librdkafka C | 1 | 64 KiB | 61.19 / 99.21 | 66.08 / 101.31 | 53.44 / 95.10 |
| Java | 1 | 1 MiB | 30.91 / 58.33 | 37.95 / 158.74 | 41.96 / 65.59 |
| librdkafka C | 1 | 1 MiB | 38.33 / 61.58 | 35.59 / 58.52 | 36.00 / 50.62 |
| Java | 64 | 64 KiB | 129.31 / 147.84 | 130.75 / 158.81 | 124.89 / 141.16 |
| librdkafka C | 64 | 64 KiB | 77.73 / 122.10 | 92.28 / 146.25 | 87.80 / 110.19 |
| Java | 64 | 1 MiB | 84.64 / 101.83 | 96.84 / 222.99 | 122.86 / 293.90 |
| librdkafka C | 64 | 1 MiB | 89.17 / 134.38 | 90.16 / 173.61 | 80.90 / 110.40 |

## Repeat of warm latency and throughput differences

The first series had higher candidate p99 on both Java 1 MiB cells. At 64 KiB with batched records, the C consumer's median throughput was 2.1% below previous RF1 (paired interval 0.945–0.993×). We repeated these three cases, 200 measured scans per arm, with a second process running the identical candidate executable and with previous/candidate startup order reversed in the second phase. The two candidate processes appear separately. [All 2,400 measured scans, per-peer intervals and identical-binary control](repeat.json)

| Client | Records/batch | Page | Candidate / previous records/s (95%) | Previous p99 ms | Candidate p99 ms | Identical candidate p99 ms | Apache p99 ms |
| --- | ---: | --- | ---: | ---: | ---: | ---: | ---: |
| Java | 1 | 1 MiB | 1.01× (0.96–1.09) | 50.65 | 55.17 | 53.40 | 52.91 |
| Java | 64 | 1 MiB | 1.00× (0.93–1.10) | 200.36 | 158.52 | 206.21 | 117.16 |
| librdkafka C | 64 | 64 KiB | 0.99× (0.97–1.00) | 107.07 | 84.06 | 130.77 | 129.11 |

The repeat placed the batched C reader at 0.986× previous RF1 (0.967–1.003×). Two processes running the same candidate binary differed by a similar amount, 0.974× (0.959–0.994×). Both repeated Java p99 intervals against the preceding build included a tie. Process variation limits attribution of those warm-path differences.

## Identical Fetch v6 requests

The wire control hashes complete batches against the stopped log, checks the exact high and low watermarks, and sums request-to-full-reply time. Parsing and application delivery occur outside that clock. Every result represents 48 verified scans per server and cell. [Fixed-protocol results](wire.json) · [Reference Fetch v6 decoder](../rf1-fetch-readback-20261203/fetch_v6.py)

| Records/batch | Page | RF1 records/s in RPC time | Apache records/s in RPC time | RF1 / Apache (95%) |
| ---: | --- | ---: | ---: | ---: |
| 1 | 64 KiB | 4,996,202 | 2,092,833 | 2.39× (2.00–2.82) |
| 1 | 1 MiB | 10,637,361 | 11,695,213 | 0.91× (0.77–1.26) |
| 64 | 64 KiB | 50,207,380 | 11,437,885 | 4.39× (3.68–4.84) |
| 64 | 1 MiB | 85,969,064 | 79,484,708 | 1.08× (0.94–1.38) |

The standalone RF1 operator advertised Produce v3–13, Fetch v4–6, ListOffsets v1–3, Metadata v0–13, ApiVersions v0–4, CreateTopics v2–4 and DeleteTopics v1–6. Apache 4.4.0 advertised 77 API keys including Fetch v4–18. The ordinary consumers negotiated with each broker. The v6 control fixes the protocol version on both. Next investigate 1 MiB transfer and application delivery with identical native readers on independent hardware. Cold storage, concurrent writers, authenticated traffic and replicated failover need their own measurements. [Apache protocol](https://kafka.apache.org/44/design/protocol/) · [Client and server support matrix](../../../support.md)

## Reproduce

The root of this directory contains the per-cell reports, [raw per-scan receipts](raw.tar.gz) and [stopped partition files from both brokers](stopped-partitions.tar.gz). Regenerating the reports requires Python 3 and the standard library. Run these commands from the repository root.

```sh
d=docs/evidence/perf/rf1-catchup-20261204
raw=$(mktemp -d)
tar -xzf "$d/raw.tar.gz" -C "$raw"
python3 "$d/report.py" "$raw" --pins | diff -u "$d/pins.json" -
python3 "$d/report.py" "$raw" | diff -u "$d/summary.json" -
for name in fresh wire repeat; do
  python3 "$d/report.py" "$raw" "--$name" | diff -u "$d/$name.json" -
done
```

For a live run use Kafka 4.4.0, JDK 21, Rust 1.100.1, confluent-kafka 2.16.2 and librdkafka 2.16.0. Install each operator from its locked crate archive outside any enclosing Cargo workspace. The historical, preceding-broker and new source revisions are listed below. The fixed external drivers and library hashes are recorded in [study.json](study.json). The commands use logical CPUs 3/4 and 0/1. Select two available broker/reader pairs on your host.

```bash
d=docs/evidence/perf/rf1-catchup-20261204
work=$(mktemp -d)
for revision in 5fcc09fdd05e295a56ce4a63e551071cfeca8a20 ec3b0a0441b062c4d00922d1ce605b50cb271c83 96b3e6d62c78025d2227094ae9fb356216b585ab; do
  git worktree add --detach "$work/src-$revision" "$revision"
  cargo package --locked --manifest-path "$work/src-$revision/partitionline-broker/Cargo.toml" --target-dir "$work/pkg-$revision"
  mkdir "$work/crate-$revision"
  tar -xzf "$work/pkg-$revision/package/partitionline-broker-0.1.0.crate" -C "$work/crate-$revision"
  cargo install --locked --path "$work/crate-$revision/partitionline-broker-0.1.0" --bin operator --root "$work/install-$revision"
done
drivers=docs/evidence/perf/client-fetch-pages-20261203
mkdir -p "$work/readers/java" "$work/readers/bin"
java -m jdk.compiler/com.sun.tools.javac.Main -cp "$KAFKA_DIST/libs/kafka-clients-4.4.0.jar" -d "$work/readers/java" "$drivers/Readback.java"
cc -std=c11 -O3 -Wall -Wextra -Werror -isystem "$RDKAFKA_INCLUDE" "$drivers/readback.c" "$RDKAFKA_LIBRARY" \
  "-Wl,-rpath,$(dirname "$RDKAFKA_LIBRARY")" -o "$work/readers/bin/librdkafka"
bash "$d/run.sh" "$KAFKA_DIST" "$work/install-5fcc09fdd05e295a56ce4a63e551071cfeca8a20/bin/operator" \
  "$work/install-ec3b0a0441b062c4d00922d1ce605b50cb271c83/bin/operator" "$work/install-96b3e6d62c78025d2227094ae9fb356216b585ab/bin/operator" \
  "$work/readers" "$work/results" 3 4 0 1
```

The long-history producer used explicit timestamps, acks=1, no retries, one in-flight request, no compression and disabled idempotence. Both servers used RF1 and minimum ISR 1. RF1 synchronized before acknowledgement and Apache used `log.flush.interval.messages=1`. Readers disabled auto-commit, enabled CRC checks and used 256 records per poll, 10 ms maximum wait and minimum Fetch size one. All rounds were local to one Linux host. [Apache consumer configuration](https://kafka.apache.org/44/configuration/consumer-configs/) · [librdkafka 2.16.0 configuration](https://github.com/confluentinc/librdkafka/blob/v2.16.0/CONFIGURATION.md)
