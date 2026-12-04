# Kafka Fetch latency from request to verified records

Partitionline RF1 returned its first complete Fetch reply in **0.374 ms** at the median. The next **1.611 ms** elapsed between receipt of that reply and the first return from Python's `consume`. The application then spent **1.579 ms** verifying that batch, consuming subsequent batches and checking the final offset and value. These are 240 instrumented replays on one host. The unchanged control, with the probe disabled, verified 1,251,918 records/s on RF1 and 959,907 on Apache Kafka 4.4.0. [Raw trials](scans.jsonl.gz) · [Latency distributions and overhead](summary.json)

## Original RF1 readback target

The original Java-written, Python-verified run measured **95,632 records/s on RF1 and 488,934 on Apache**. The 69× target allows **0.682 ms** to assign a partition, consume 4,500 records and verify every offset and value. The latest fresh six-round result remains **1,121,588 on RF1 and 516,383 on Apache**, or **11.73× the pinned RF1 baseline**. The replay below uses those stopped histories to locate the remaining time. [Original benchmark](../fixed-java-rf1-20261203/README.md) · [Fresh comparison and complete client and broker matrix](../rf1-journal-readback-20261204/README.md)

| Elapsed time on the instrumented reader | RF1 p50 / p95 / p99, ms | Apache p50 / p95 / p99, ms |
| --- | ---: | ---: |
| Assignment to Fetch sent | 0.083 / 0.131 / 0.181 | 0.094 / 0.239 / 0.541 |
| Fetch sent to full reply at librdkafka | 0.374 / 0.581 / 1.134 | 1.151 / 4.235 / 10.232 |
| Full reply to first application delivery | 1.611 / 1.954 / 2.885 | 1.599 / 2.576 / 6.869 |
| First delivery to final verification | 1.579 / 1.866 / 2.456 | 1.605 / 2.448 / 3.547 |
| Complete instrumented scan | 3.694 / 4.446 / 7.251 | 4.683 / 8.818 / 19.195 |
| Complete unmodified control | 3.595 / 4.434 / 7.797 | 4.688 / 7.965 / 9.207 |

Each interval is measured on each individual scan. Percentiles across intervals are computed independently. The round trip includes broker processing, loopback transport and native client scheduling. Time after receipt includes native parsing, queuing, binding and application scheduling. The final interval also includes subsequent polls and Python offset and payload checks. The callbacks alone cannot attribute time to one of those operations. On the RF1 instrumented reader, the median share of the full clock spent in the round trip was 10.0%. Each application-side interval alone exceeded the full 0.682 ms budget. [Callback definitions in librdkafka 2.16.0](https://github.com/confluentinc/librdkafka/blob/v2.16.0/src/rdkafka.h)

The study completed **960/960 measured scans**, verifying **4,320,000** offsets and payloads. It alternated the unmodified and instrumented reader on both servers, using two opposite broker startup orders and six Java-produced histories per server. Each history appeared equally often in each trial position. Each scan started a fresh consumer with the original watermark check, poll cap of 256 and byte-for-byte decimal-value assertions. A raw Fetch digest for each stored history matched the stopped RF1 journals or Apache segments. Java's natural Produce batching yielded different on-disk layouts across peers. [Build and history identities](identity.json) · [Original client code](../fixed-java-rf1-20261203/run.py)

On RF1 the probe increased the median full-scan latency by **2.8%** (paired 95% interval **1.7–4.5%**). On Apache the ratio was **0.999** (interval **0.966–1.035**). The upper tails moved as well. Rates from the unmodified control are the appropriate throughput comparison. In all 480 instrumented measurements, the complete first data response followed a single outstanding Fetch before first delivery. All 480 first-to-final intervals completed before a second Fetch reply arrived. RF1 negotiated v6 and returned 192,535–202,783 bytes. Apache negotiated v16 and returned 185,650–199,069 bytes. The native response hook returned a zero correlation field on this build. The analyzer checks the sole preceding send, broker ID, negotiated version, reply size, errors and timestamp order. The native RTT medians were 0.373 and 1.149 ms. [Probe source](probe.c) · [Verifier and paired-block bootstrap](report.py)

## Rust consumer on a fixed broker

The public Rust consumer in `3c10f71f` uses the verified Kafka frame as the backing storage for short-key, headerless, uncompressed records on ordinary read-uncommitted Fetch. It advances one cursor through the frame and applies each batch's timestamp semantics and leader epoch when it creates the fetched record. The previous path copied references, materialized records and walked them again to fill in that metadata. Read-committed visibility, compressed batches, header-bearing records and control records keep their existing handling. Fallback discards partial output, and the cooperative visitor still yields partway through long batches. [Client implementation](https://github.com/mingley/partitionline/commit/3c10f71fe3a46c0a314dddbb47ebf9418424e0b4) · [Package and executable receipts](builds.json)

The two-reader comparison held each broker fixed. Each scan consumed 4,500 decimal values, checked every offset, used a 256-record poll limit and included assignment, first Fetch and final verification. There were 200 measured rounds and ten warmups in each of two process orders per workload. The second run reversed the old and new client labels, changing process order. Each client/server order appeared equally often. The reader built from the committed 0.2.2 archive was byte-identical to the selected prototype. Earlier experiments applied batch metadata during the first pass and tried a borrowed subslice for each value. The latter improved some single-record workloads and lost 1.8% on RF1 batched 1 MiB. We selected the absolute frame cursor and repeated the comparisons with the packaged binary. [Exploratory variant results](selection.json) · [Paired raw data, first](client-first.jsonl.gz) · [Reversed](client-reversed.jsonl.gz)

The independent archive repeat verified **6,400/6,400 measured scans** (28,800,000 offset and value pairs). Each row below includes 400 attempts per client. The rate ratio compares the two medians. P99 covers the complete scan. [All rates, p95, p99 and paired intervals](confirm-summary.json) · [First process order](confirm-first.jsonl.gz) · [Reversed process order](confirm-reversed.jsonl.gz)

| Server | Records/batch | Fetch cap | Previous records/s | Candidate records/s | Rate ratio [95% interval] | Previous / candidate p99, ms |
| --- | ---: | ---: | ---: | ---: | --- | ---: |
| Apache | 1 | 64 KiB | 1,611,255 | 1,626,264 | 1.009× [0.962, 1.044] | 22.792 / 19.470 |
| Apache | 1 | 1 MiB | 2,407,477 | 2,527,481 | 1.050× [1.016, 1.077] | 10.971 / 10.006 |
| Apache | 64 | 64 KiB | 4,068,763 | 4,155,499 | 1.021× [0.991, 1.054] | 11.834 / 8.939 |
| Apache | 64 | 1 MiB | 3,275,396 | 3,259,336 | 0.995× [0.975, 1.024] | 7.473 / 6.876 |
| RF1 | 1 | 64 KiB | 2,274,572 | 2,389,186 | 1.050× [1.029, 1.074] | 5.554 / 6.001 |
| RF1 | 1 | 1 MiB | 2,296,380 | 2,467,404 | 1.075× [1.060, 1.091] | 9.015 / 7.322 |
| RF1 | 64 | 64 KiB | 5,332,458 | 5,503,118 | 1.032× [1.009, 1.052] | 6.269 / 6.201 |
| RF1 | 64 | 1 MiB | 3,828,990 | 3,876,035 | 1.012× [0.997, 1.028] | 4.676 / 4.478 |

Four of eight throughput intervals excluded a tie. The only higher candidate p99 was RF1 single-record 64 KiB at 6.00 ms versus 5.55 ms. Its paired latency interval was 0.77–1.41×. Apache batched 1 MiB throughput was 0.5% lower, with an interval spanning a tie. All intervals describe resampling on this host. [Exploratory eight-cell results before the repeat](client-summary.json)

## Rust, Java and librdkafka on the same server

The published 0.2.0 crate, preceding main, candidate archive, Apache Java 4.4.0 and native librdkafka 2.16.0 each had 30 attempts in each cell. The table shows median verified records/s, giving a timed-out attempt zero throughput. Parentheses give completed attempts for incomplete cells. The last column compares the candidate with the **originally pinned** published 0.2.0 median for that workload. One original median was zero. [All participants’ rates and latency percentiles](five-summary.json) · [All attempts and warmups](five-scans.jsonl.gz) · [Stored layouts, producer receipts and exact binaries](five-context.json) · [Immutable client baselines](../client-fetch-pages-20261203/summary.json)

| Server | Records/batch | Fetch cap | Published 0.2.0 | Prior main | Candidate 0.2.2 | Java | Native C | Candidate / Java | Candidate / pinned |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Apache | 1 | 64 KiB | 40,518 | 1,564,557 | 1,404,467 | 628,830 | 1,375,632 | 2.23× | 46.35× |
| Apache | 1 | 1 MiB | 1,550,802 | 2,369,670 | 2,189,810 | 982,618 | 1,593,290 | 2.23× | 1.37× |
| Apache | 64 | 64 KiB | 2,047,140 | 3,453,781 | 3,704,088 | 1,865,477 | 1,988,930 | 1.99× | 1.62× |
| Apache | 64 | 1 MiB | 1,958,887 | 2,629,631 | 2,933,971 | 1,541,380 | 2,092,299 | 1.90× | 1.42× |
| RF1 | 1 | 64 KiB | 14,017 (21/30) | 1,997,261 | 2,288,250 | 577,546 | 1,915,675 | 3.96× | 302.72× |
| RF1 | 1 | 1 MiB | 0 (13/30) | 2,078,392 | 2,218,297 | 1,276,590 | 1,739,492 | 1.74× | unscored |
| RF1 | 64 | 64 KiB | 41,466 | 5,047,332 | 5,096,550 | 1,796,120 | 3,252,844 | 2.84× | 121.44× |
| RF1 | 64 | 1 MiB | 41,955 | 3,370,359 | 3,666,148 | 2,229,253 | 3,619,895 | 1.64× | 17.91× |

The candidate, prior main, Java and native C each verified 240/240 scans. Published 0.2.0 verified 214/240. Candidate median throughput was **1.64–3.96× Java** across these eight cells. On Apache single-record scans the smaller five-client study measured lower candidate medians than prior main, at 0.90× (64 KiB) and 0.92× (1 MiB). Both paired intervals included a tie. The 400-attempt repeat above measured 1.01× and 1.05× respectively. These runs used different process mixes and fresh controlled histories. Two positive pinned baselines exceeded 69×, five remain below target and one workload has a zero pinned median. [Per-cell outcomes and intervals](five-summary.json)

## Time spent verifying delivered records

The original 69× broker goal allows **0.682 ms** to read and verify 4,500 records. On this host, the original Python offset and value assertions took **0.645 ms** at the median when every message was already in memory. The p95 was 0.969 ms and the p99 was 1.496 ms. Of 2,880 warm scans, 1,864 completed the assertions inside the entire target budget. These timings depend on the binding, hardware, and cache state. The broker acceptance measurement still runs from assignment through the last verified byte. [Per-process observations and raw controls](verifier/README.md)

## Reproduce the readback and timings

Python 3 regenerates the phase, release-repeat and five-client tables from the retained measurements.

```sh
D=docs/evidence/perf/fetch-delivery-20261204
python3 "$D/report.py" "$D" > /tmp/partitionline-fetch-phases.json
diff -u "$D/summary.json" /tmp/partitionline-fetch-phases.json
python3 "$D/client_report.py" "$D/confirm-first.jsonl.gz" "$D/confirm-reversed.jsonl.gz" \
  | diff - "$D/confirm-summary.json"
python3 docs/evidence/perf/client-fetch-pages-20261203/summarize.py "$D/five-scans.jsonl.gz" \
  | diff - "$D/five-summary.json"
```

To repeat the live experiment on Linux, use Apache Kafka 4.4.0, JDK 21, Python with `confluent-kafka==2.16.2` and its matching librdkafka 2.16.0 header and shared library. Set `KAFKA_DIST`, `RDKAFKA_INCLUDE`, `RDKAFKA_LIB` (the exact shared object), `OPERATOR` (the archive-installed RF1 executable) and `WORK` (an existing scratch directory). Use separate available CPUs for client and broker. The retained runs used CPU 4 and CPU 3 respectively, one RF1 worker, plaintext loopback and the prior single-replica flush settings. The seed collector creates six fresh Java-written topics per server and leaves stopped histories. Keep the generated server configuration and seed at their original absolute paths. [Pinned binaries and broker configurations](../rf1-journal-readback-20261204/README.md#reproduce-from-the-repository-root)

```sh
D=docs/evidence/perf/fetch-delivery-20261204
python3 docs/evidence/perf/rf1-release-profile-20261204/fresh.py \
  --kafka "$KAFKA_DIST" --before "$OPERATOR" --candidate "$OPERATOR" \
  --output "$WORK/seed" --broker-cpu 3 --client-cpu 4
cc -std=c11 -O2 -shared -fPIC -Wall -Wextra -Werror -Wl,-z,defs \
  -isystem "$RDKAFKA_INCLUDE" "$D/probe.c" "$RDKAFKA_LIB" \
  "-Wl,-rpath,$(dirname "$RDKAFKA_LIB")" -o "$WORK/probe.so"
python3 "$D/phases.py" run --repo "$PWD" --plugin "$WORK/probe.so" \
  --kafka "$KAFKA_DIST" --operator "$OPERATOR" --seed "$WORK/seed" \
  --output "$WORK/phase-run" --broker-cpu 3 --client-cpu 4
python3 "$D/report.py" "$WORK/phase-run"
```

## Reproduce the Rust client comparison

Use the existing comparison driver, the published 0.2.0 archive and candidate 0.2.2 built from `3c10f71f`. Set `PUBLISHED_CRATE` to the published archive, `READERS` to a new absolute build path, and `HISTORIES` to the stopped two-topic seed described in the capped consumer study. `BEFORE_REV` selects the exact preceding main revision. The seed contains single-record and 64-record batches of identical verified application data. The Java class, librdkafka shared library, binaries and candidate archive are identified by SHA-256. [Build receipts](builds.json) · [Seed preparation](../capped-consumer-20261204/README.md#reproduce-the-comparison)

```sh
D=docs/evidence/perf/fetch-delivery-20261204
F=docs/evidence/perf/client-fetch-pages-20261203
C=docs/evidence/perf/capped-consumer-20261204
git worktree add --detach "$WORK/client-source" 3c10f71fe3a46c0a314dddbb47ebf9418424e0b4
cargo package --locked --no-verify --manifest-path "$WORK/client-source/Cargo.toml" \
  --target-dir "$WORK/package-target"
BEFORE_REV=52a93d30442cab362258e96c8c1670de581bb08d bash "$F/build.sh" "$READERS" \
  "$PUBLISHED_CRATE" "$WORK/package-target/package/partitionline-0.2.2.crate" \
  "$KAFKA_DIST" "$RDKAFKA_INCLUDE" "$RDKAFKA_LIB"
mkdir -p "$WORK/reverse/bin"
ln -s "$READERS/bin/candidate" "$WORK/reverse/bin/before"
ln -s "$READERS/bin/before" "$WORK/reverse/bin/candidate"
python3 "$C/tails.py" "$KAFKA_DIST" "$OPERATOR" "$HISTORIES" "$READERS" \
  "$WORK/first" --broker-cpu 3 --client-cpu 4
python3 "$C/tails.py" "$KAFKA_DIST" "$OPERATOR" "$HISTORIES" "$WORK/reverse" \
  "$WORK/reversed" --broker-cpu 3 --client-cpu 4
python3 "$D/client_report.py" "$WORK/first/tails.jsonl.gz" "$WORK/reversed/tails.jsonl.gz"
python3 "$F/run.py" "$KAFKA_DIST" "$READERS" "$OPERATOR" "$WORK/five" \
  --rounds 30 --warmups 10 --broker-cpu 3 --client-cpu 4
python3 "$F/summarize.py" "$WORK/five/scans.jsonl.gz"
```

The two-reader report assigns zero throughput credit to timeouts. It estimates intervals from 2,000 paired, four-round block resamples, stratified by process order, and reports empirical p95 and p99 for completed scans. The five-client report uses its existing five-round blocks. Keep both collectors in the foreground and run each to completion on otherwise idle benchmark CPUs. These are short, single-partition, plaintext, read-uncommitted, uncompressed scans on one host. Sustained reads, compression, groups, authenticated listeners, replicated durability, mixed Produce/Fetch traffic and independent hardware require separate measurements. [Performance plan](../../../plan/next-work.md)
