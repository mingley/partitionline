# Kafka RF1 readback and the cost of delivering records already queued

The fixed Java producer and external Python reader ran six fresh histories on each of three brokers, with matched acknowledgments and local durability. The current RF1 broker delivered **1,097,984 verified records/s** and Apache Kafka 4.4.0 delivered **494,681**, a **2.22×** ratio (paired 95% interval 1.67–4.42×). The prior public series measured 1,121,588 and 516,383 on another pair of logical CPUs. [Earlier RF1 comparison and fixed-reader matrix](../rf1-journal-readback-20261204/README.md) · [New rates, tails, Java producer timings and binary hashes](broker-repeat-summary.json)

| Broker | Median verified records/s | First batch p50 ms | Full scan p50 / p95 / p99 ms |
| --- | ---: | ---: | --- |
| Historical Partitionline RF1 at `5fcc09fd` | 372,411 | 24.91 | 27.00 / 51.38 / 51.48 |
| Current RF1 operator at `ec3b0a04` | 1,097,984 | 2.19 | 4.10 / 5.51 / 5.85 |
| Apache Kafka 4.4.0 | 494,681 | 6.32 | 9.20 / 61.82 / 75.58 |

The 69× target is **6,598,608 records/s**. Current RF1 reached **11.48×** the fixed historical result of 95,632. The contemporary historical binary ranged from 87,366 to 848,680 on this shared machine. The candidate was 2.95× its contemporary median (paired interval 1.09–12.50×). Every one of the 81,000 records passed its sequential offset and exact decimal-value checks. Each peer's upper tails summarize only six scans. [Original performance target](../fixed-java-rf1-20261203/README.md) · [New raw trials and recomputation script](fresh-rf1-readback.tar.gz)

## Time inside the external reader

At the target rate, the entire 4,500-record scan has **0.682 ms** from assignment through the final assertion. The same external reader took **1.610 ms** at the median to deliver and verify records already queued by librdkafka. Its fastest uninstrumented scan took **1.473 ms**. All 768 measured diagnostic scans verified every offset and payload. None of the 384 interleaved scans met the full end-to-end budget.

| Operation on 4,500 prequeued records | Native statistics | Scans | p50 ms | p95 ms | p99 ms |
| --- | --- | ---: | ---: | ---: | ---: |
| Original interleaved delivery and assertions | Off | 192 | 1.610 | 2.076 | 2.737 |
| Original interleaved delivery and assertions | On | 192 | 1.623 | 2.035 | 3.678 |
| Drain into Python and retain the message objects | Off | 192 | 1.188 | 1.701 | 5.624 |
| Check those retained messages | Off | 192 | 0.642 | 1.102 | 4.776 |
| Drain into Python and retain the message objects | On | 192 | 1.226 | 5.371 | 10.739 |
| Check those retained messages | On | 192 | 0.640 | 0.921 | 2.649 |

Two independent processes rotated four configurations across six Java-written histories. Each reader checked both watermarks, assigned offset zero and allowed 75 ms for prefetch. Linux confirmed that the owned RF1 broker had stopped before the timed drain began. Every instrumented trial had a time-stamped native queue snapshot from before the first measured poll, with all 4,500 records received and all 16,890 payload bytes present. The ordinary arm kept the original reader settings. The staged controls retain message objects for a separate pass and therefore have a different allocation lifetime. Warmup controls rejected deliberately reordered records. The end-to-end and queued-reader clocks are reported separately. [Native queue counters, raw hashes and per-process statistics](queue-summary.json) · [Earlier warm-object verifier study](../fetch-delivery-20261204/verifier/README.md)

## Reproduce

Use Apache Kafka 4.4.0, Java 21, confluent-kafka 2.16.2 and librdkafka 2.16.0 on Linux. The unchanged operator, historical operator and reader are identified by SHA-256 in the summaries. Each server used CPU 0 and the external producer and reader used CPU 1. Each fresh topic had one partition, RF1, minimum ISR 1 and per-message local sync. The Java producer used acks=1, one in-flight request, zero retries, no compression, no idempotence and an offered seed rate of 1,000 records/s. The readback used the same payload verifier and Fetch settings for each broker. Independent hardware, sustained production and replicated broker behavior need separate measurements. [Fresh-history workload](../rf1-release-profile-20261204/fresh.py)

To reproduce the retained reports directly, run from the repository root.

```sh
D=docs/evidence/perf/rf1-reader-queue-20261204
F=$(mktemp -d)
Q=$(mktemp -d)
tar -xzf "$D/fresh-rf1-readback.tar.gz" -C "$F"
python3 "$F/report-fresh.py" --input "$F" --output "$F"
diff -u "$D/broker-repeat-summary.json" "$F/broker-repeat-summary.json"
tar -xzf "$D/queued-reader-evidence.tar.gz" -C "$Q"
python3 "$Q/summarize-queue.py" --base "$Q"
diff -u "$D/queue-summary.json" "$Q/queue-summary.json"
```

For new measurements, supply the identified binaries and Kafka distribution. Use new output directories for each run. The queue bundle also includes the exact stopped copies of the six original RF1 histories.

```sh
WORK=$(mktemp -d)
python3 docs/evidence/perf/rf1-release-profile-20261204/fresh.py \
  --kafka "$KAFKA_DIST" --before "$HISTORICAL_OPERATOR" --candidate "$CURRENT_OPERATOR" \
  --output "$WORK/fresh" --broker-cpu 0 --client-cpu 1
for phase in 0 1
do
  python3 "$Q/queued-reader.py" --operator "$CURRENT_OPERATOR" \
    --seed-data "$WORK/fresh/candidate-data" --out "$WORK/queue-$phase" \
    --phase "$phase" --rounds 16
done
python3 "$Q/summarize-queue.py" --base "$WORK"
```
