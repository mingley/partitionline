# Cost of checking 4,500 delivered Kafka records

Four processes each captured six fresh, genuine Java-written histories through confluent-kafka 2.16.2 and librdkafka 2.16.0 on Linux x86-64. The raw Fetch digest matched the reference for each history. A consumer retained the binding's real message objects and the original batches of up to 256 records. After the broker stopped, each process ran both timed controls in rotating order, with 12 warmup and 120 measured scans per history. Both controls rejected deliberately reordered records. [Original client and byte checks](../../fixed-java-rf1-20261203/run.py) · [Source and history identities](../identity.json)

| In-memory operation, 2,880 scans each | Median ms | p95 ms | p99 ms |
| --- | ---: | ---: | ---: |
| Original reader using the captured batches | 0.643 | 0.973 | 1.867 |
| Original per-message offset and decimal-value assertions | 0.645 | 0.969 | 1.496 |

The whole RF1 goal is 6,598,608 verified records/s, or 0.682 ms for 4,500 records. The second control's process medians ranged from 0.631 to 0.712 ms. Warm message objects exclude network and native delivery work. The original end-to-end broker series and the independent Rust reader series keep their own clocks. [Complete statistics](verifier-only-summary.json) · [Real-client Fetch and wire timings](../README.md)

## Reproduce

To regenerate the retained summary, run from the repository root. The historical binding field in the four metadata files contains only the major digit because the original collector indexed the version string. The experiments used Python package 2.16.2. The collector here records its full version.

```sh
D=docs/evidence/perf/fetch-delivery-20261204/verifier
OUT=$(mktemp -d)
cp "$D"/verifier-only-[0-3].json* "$OUT/"
PARTITIONLINE_RESULTS="$OUT" python3 "$D/summarize-verifier.py"
diff -u "$D/verifier-only-summary.json" "$OUT/verifier-only-summary.json"
```

For fresh measurements, first run the parent study's seed and phase commands. Its identity file records the byte digests from the six newly generated histories. Use the same operator, Python binding, CPUs and stopped seed. The collector checks the hashes before it accepts the records. [Generate matched Java histories](../README.md#reproduce-the-readback-and-timings)

```sh
export PARTITIONLINE_REPO="$PWD" PARTITIONLINE_OPERATOR="$OPERATOR"
export PARTITIONLINE_SEED="$WORK/seed" PARTITIONLINE_RESULTS="$WORK/verifier"
export PARTITIONLINE_HISTORY_IDENTITY="$WORK/phase-run/identity.json"
for run in 0 1 2 3
do
    taskset -c 4 python3 "$D/verifier-only.py" "$run"
done
python3 "$D/summarize-verifier.py"
```
