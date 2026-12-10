# Partitionline RF1 and Apache Kafka 4.4.0 readback

On 7 December 2026 the default RF1 operator installed from the broker archive at `bad32522` verified **1,265,277 records/s** on the original 4,500-record scan. Apache Kafka 4.4.0 verified **655,849 records/s**. A second process of the identical RF1 executable verified **1,237,146 records/s**. This is a single-host broker comparison using the same Apache Java writer and Python/librdkafka reader for all three services. [Tested source](https://github.com/mingley/partitionline/commit/bad32522ed1b4a48d880d56ed3fb1fdadf56b0e5) · [Original workload and historical baselines](../fixed-java-rf1-20261203/README.md)

| Service | Median verified records/s | Complete scan p95 | Complete scan p99 | Later scans, median records/s |
| --- | ---: | ---: | ---: | ---: |
| Partitionline RF1 | 1,265,277 | 4.52 ms | 7.00 ms | 1,291,300 |
| Second process of the same RF1 binary | 1,237,146 | 4.10 ms | 4.22 ms | 1,301,761 |
| Apache Kafka 4.4.0 | 655,849 | 72.96 ms | 82.46 ms | 680,531 |

Each service performed 18 verified scans across three starts. Execution order rotated. The first Apache scan after each start accounts for much of its aggregate tail. The 15 later Apache scans had a 9.38 ms p99. Across all starts RF1 reached **1.93× Apache** (paired 95% interval 1.68–2.13) and 1.02× its identical-binary control (0.93–1.07). The result is **13.23× the historical 95,632 records/s**. The 69× target of 6,598,608 records/s requires a further **5.22×**. [All rates, first-batch latencies and intervals](summary.json)

The Java producer used one plaintext partition, RF1, minimum ISR 1, `acks=1`, one in-flight request, zero linger and no compression. Apache flushed every message. RF1 synchronized the journal before acknowledgement. The reader checked both watermarks, then timed assignment through verification of the final offset and value. The 54 scans verified 243,000 records. The broker ran on logical CPU 2 and the verifier on CPU 0. A second host, authenticated traffic and replicated writes remain separate measurements. [Writer, reader and settings](../rf1-release-profile-20261204/fresh.py) · [Rust client benchmarks](../poll-window-20261204/README.md)

## Recompute from the recorded scans

From the repository root, the existing verifier checks every expected peer, round, order and record count, then recomputes the reported rates and tails.

```bash
study=docs/evidence/perf/rf1-release-readback-20261207
work=$(mktemp -d)
tar -xzf "$study/raw.tar.gz" -C "$work"
python3 -B - "$work" "$study/summary.json" <<'PY'
import json, runpy, sys
from pathlib import Path

analyze = runpy.run_path("docs/evidence/perf/group-subscription-20261204/acceptance.py")["broker"]
observed = analyze(Path(sys.argv[1]))
assert observed == json.loads(Path(sys.argv[2]).read_text())
print(observed["scans"], "scans,", observed["verified_records"], "verified records")
PY
```

The archive contains the three sets of per-scan results, Java output, broker configurations, batch layouts and the operator SHA-256. Use the same installed RF1 binary for both Rust arguments when repeating the live study. [Download the 10 original measurement files](raw.tar.gz) · [Live build and run commands](../group-subscription-20261204/README.md#reproduce)
