# Kafka readback and Fetch framing on 16 December 2026

**Partitionline RF1 read back 1,053,662 verified records/s at the median.
Apache Kafka 4.4.0 read back 507,927.** This is a broker comparison with
the same external Java writer and librdkafka reader. The [Rust consumer
measurement](client/README.md) and [RF1 wire measurement](broker/README.md)
isolate the two code changes using different clocks.

## Original 4,500-record scan

Each of three fresh starts ran six balanced orders. Each service served 18
new one-partition histories. The [reader](../fixed-java-rf1-20261203/run.py)
checked the high watermark, then timed explicit assignment through the
last value and offset verification. **All 54 scans verified 243,000 records.**

| Server | Median records/s | Full scan p50 / p95 / p99 (ms) | First delivery p50 (ms) | Later scans, median records/s |
| --- | ---: | ---: | ---: | ---: |
| [Previous RF1](https://github.com/mingley/partitionline/commit/9c5262d0c4a7176f41a9eb6111906a1923fd8b41) | 929,178 | 4.84 / 8.34 / 9.88 | 2.61 | 931,773 |
| [Updated RF1](https://github.com/mingley/partitionline/commit/8308ef5ad08adb291f419e81c8b2de81fbeb87ae) | 1,053,662 | 4.28 / 12.13 / 13.68 | 2.40 | 1,090,744 |
| Apache Kafka 4.4.0 | 507,927 | 8.86 / 195.10 / 601.57 | 6.95 | 553,701 |

The updated RF1 median was **2.07× Apache** (paired 95% interval 1.46–3.21)
and **1.13× previous RF1** (0.85–1.44). The second interval includes a tie.
The three first scans after startup were slower on current RF1 than previous
RF1 at the median, 381,934 versus 634,022 records/s. Apache's slowest first
scan took 703 ms. Across 15 later scans per server, full p99 was 5.94 ms
for current RF1, 7.91 ms for previous RF1 and 18.51 ms for Apache. With 18
samples, interpolated p99 is sensitive to a single slow run. Replicate the
cold-start comparison before attributing the tail to code.

This run reached 11.02× the [historical 95,632 records/s](../fixed-java-rf1-20261203/README.md).
Reaching the 69× goal of 6,598,608 verified records/s needs another **6.26×**
on this run. The [7 December result](../rf1-release-readback-20261207/README.md)
was 1,265,277 records/s on its host. Compare the two Rust revisions **within**
the current run for a code delta.

## What the experiment covers

- The Java 4.4.0 producer wrote 4,500 decimal values with `acks=1`, RF1,
  minimum ISR 1, no compression, no retries or idempotence, one in-flight
  request, zero linger and `batch.size=0`. Actual batch layouts differed.
  Apache flushed every message and RF1 synchronized local journals. This
  does not compare replicated durability or transactional behavior.
- Python confluent-kafka 2.16.2 with librdkafka 2.16.0 read up to 256
  records at a time with auto-commit off, 1 MiB per partition, a one-byte
  fetch minimum and 10 ms maximum wait. The reader has no group assignment
  or offset-commit work. The clock excludes process launch and writing.
- The binaries used locked release profiles (thin LTO, one codegen unit),
  Rust 1.100.1, OpenJDK 21 and a 256 MiB Kafka heap on x86-64 Linux.
  Brokers ran on CPU 3 and the external tools on CPU 4. The shared
  AMD EPYC VM had five logical CPUs and a four-CPU quota. Other builds
  and tests used CPUs 0–2. These are local measurements on temporary
  storage. Independent hardware and sustained tail measurements remain open.
- The [analysis](../group-subscription-20261204/acceptance.py) resamples
  paired scan rates within startup phase 2,000 times. It reports ratios
  of medians. There is only one first scan per phase, so no interval
  is estimated for the first-scan subset.

## Recompute from retained measurements

The [raw archive](readback.tar.gz) contains both operator digests, broker
configuration, actual batch layouts, Java output and per-scan measurements.
The [summary](summary.json) reports all, first and later scans separately.

```bash
E=docs/evidence/perf/fetch-framing-20261216
W=$(mktemp -d)
tar -xzf "$E/readback.tar.gz" -C "$W"
python3 -B - "$W" "$E/summary.json" <<'PY'
import json, runpy, sys
from pathlib import Path
analyze = runpy.run_path("docs/evidence/perf/group-subscription-20261204/acceptance.py")["broker"]
assert analyze(Path(sys.argv[1])) == json.loads(Path(sys.argv[2]).read_text())
PY
```

## Repeat the live comparison

Use a checkout containing both commits. Set `KAFKA_HOME` to the extracted
[Apache 4.4.0 distribution](../../client/apache-4.4.0-20261203/README.md).
Use a Python environment with `confluent-kafka==2.16.2`. Adjust CPU IDs
to the host. The [runner](../rf1-release-profile-20261204/fresh.py)
starts each broker on loopback with fresh data and stops it after the phase.

```bash
set -eu
W=$(mktemp -d)
export CARGO_TARGET_DIR="$W/target" CARGO_BUILD_JOBS=1
for slot in before candidate; do
  if [ "$slot" = before ]; then rev=9c5262d0; else rev=8308ef5a; fi
  git archive "$rev" partitionline-broker | tar -xf - -C "$W"
  touch "$W/partitionline-broker/src/lib.rs"
  cargo build --locked --release --manifest-path "$W/partitionline-broker/Cargo.toml" --bin operator
  cp "$W/target/release/operator" "$W/$slot"
done
mkdir "$W/broker"
(cd "$W" && sha256sum candidate before > broker/operator.sha256)
for phase in 0 1 2; do
  python3 -B docs/evidence/perf/rf1-release-profile-20261204/fresh.py \
    --kafka "$KAFKA_HOME" --before "$W/before" --candidate "$W/candidate" \
    --output "$W/broker/$phase/fresh" --broker-cpu 3 --client-cpu 4 --order-phase "$phase"
done
python3 -B - "$W" <<'PY'
import json, runpy, sys
from pathlib import Path
analyze = runpy.run_path("docs/evidence/perf/group-subscription-20261204/acceptance.py")["broker"]
print(json.dumps(analyze(Path(sys.argv[1])), indent=2))
PY
```
