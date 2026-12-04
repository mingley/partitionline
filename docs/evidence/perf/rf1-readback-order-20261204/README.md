# RF1 readback across fresh broker starts

Across three campaigns with the same Partitionline executable, the original Java writer and Python/librdkafka verifier measured **1,150,560 records/s on RF1 and 532,599 on Apache Kafka 4.4.0**. The RF1 result is **12.03×** the 95,632 records/s historical pin. The 69× target of 6,598,608 requires a further **5.74×**. None of the 18 designated RF1 scans reached the target. A second process running the identical RF1 binary reached 998,843 records/s. These are repeat measurements from one shared Linux host. [Machine-readable results](summary.json) · [Original settings and acceptance clock](../fixed-java-rf1-20261203/README.md)

Apache ran first in the first round of all three campaigns. It took 55.39–70.65 ms to finish those three scans. Its median time to the first returned batch was 59.12 ms. In the following 15 rounds that median was 5.52 ms. RF1 finished ahead of Apache in all 15 of those pairs. The median paired throughput lead was **1.72×**. The historical data cannot distinguish process warm-up, fixed first position, newly written batch layout and other time-varying host effects. [First-delivery campaign](../first-delivery-20261204/broker.json) · [Stable-fetch campaign](../stable-fetch-20261204/broker.json) · [Poll-window campaign](../poll-window-20261204/broker.json)

| Rounds per broker | RF1 records/s | Apache records/s | RF1 full scan p50 / p95 / p99, ms | Apache full scan p50 / p95 / p99, ms | Median paired RF1 / Apache |
| --- | ---: | ---: | ---: | ---: | ---: |
| All 18 | 1,150,560 | 532,599 | 3.91 / 6.37 / 7.19 | 8.49 / 62.31 / 68.98 | 1.77× |
| First history in each campaign, 3 | 1,179,341 | 73,968 | 3.82 / 3.92 / 3.93 | 60.84 / 69.67 / 70.45 | 18.03× |
| Subsequent histories, 15 | 1,093,708 | 610,428 | 4.11 / 6.55 / 7.23 | 7.37 / 12.92 / 14.93 | 1.72× |

Each rate is the median of the individual scan rates. Each paired ratio divides the two rates for the same campaign and round before taking the median. The designated RF1 process had a 1.10× median paired advantage over its identical-binary control across all rounds. Percentiles use linear interpolation. With three first-history observations, the upper percentiles are close to the maximum. Use all rounds for the primary result and keep the first-history breakdown alongside it. [Individual scan archives and hashes](report.py)

The three servers used local durable writes, RF1, `acks=1`, one in-flight request, zero retries, no compression and disabled producer idempotence. The original reader checked low and high watermarks before starting its clock. It timed assignment through verification of the last offset and decimal payload. There were 54 complete scans and 243,000 verified records. Brokers were already serving before their first measured read. The Java producer wrote a new topic before every scan. The stopped-broker control took 1.610 ms at the median to deliver and verify records already queued in the original reader. The full 69× clock allows 0.682 ms. The separate native-reader and Rust-vs-Java client measurements have their own clocks. [Java producer and original verifier](../fixed-java-rf1-20261203/run.py) · [Queued verifier control](../rf1-reader-queue-20261204/README.md) · [Fixed native reader and client matrix](../poll-window-20261204/README.md)

## Reproduce the report

From a checkout, Python 3.11 or later can read the three existing archives without starting servers. The script checks archive and receipt digests, operator identity, group sizes, peer order, record counts and recorded clock bounds.

```sh
D=docs/evidence/perf/rf1-readback-order-20261204
report=$(mktemp)
python3 "$D/report.py" >"$report"
cmp "$D/summary.json" "$report"
```

## Rotate the first peer in new measurements

The fresh comparison accepts `--order-phase 0`, `1` and `2`. Each fresh start runs all six permutations. Across the three phases, each server occupies each position once at every round number, including the first history. The default phase 0 reproduces the historical order. Receipts record the phase, round, position, peer and topic. Process launch order and each broker's configuration stay fixed across phases.

Use the same two CPU IDs in all three phases of one block. Set `KAFKA_DIST`, `BEFORE` and `CANDIDATE` to the Apache 4.4.0 distribution and the two release-built RF1 executables. First run with identical executables to measure process-to-process variation. For a candidate comparison, repeat all phases with its executable in the candidate slot. Use a fresh output directory for each block. [Pinned inputs, CPU placement and local durability](../rf1-release-profile-20261204/README.md#reproduce-on-linux)

```bash
W=$(mktemp -d)
for phase in 0 1 2; do
  python3 -B docs/evidence/perf/rf1-release-profile-20261204/fresh.py \
    --kafka "$KAFKA_DIST" --before "$BEFORE" --candidate "$CANDIDATE" \
    --output "$W/phase-$phase/fresh" --broker-cpu "$BROKER_CPU" --client-cpu "$CLIENT_CPU" \
    --order-phase "$phase"
  python3 -B docs/evidence/perf/rf1-catchup-20261204/report.py "$W/phase-$phase" --fresh \
    >"$W/phase-$phase/summary.json"
done
```

All measurements in this report used phase 0. A live three-phase comparison and an independent-host repeat remain open. The RF1 release gate also needs verified recovery, corruption refusal and the existing API compatibility checks on the exact candidate. [Current broker and client priorities](../../../plan/next-work.md)
