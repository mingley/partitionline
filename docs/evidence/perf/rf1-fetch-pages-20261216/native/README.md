# RF1 readback with librdkafka Fetch timings

[Native scans on CPUs 3/4](native-4/scans.jsonl.gz) · [CPUs 0/1](native-1/scans.jsonl.gz) ·
[Replay](#reproduce) · [Earlier loss](../../short-records-20261216/README.md#broker-comparisons)

A fixed **librdkafka 2.16.0** reader fetched the same 49,152 one-record
batches from `operator serve` at `9173559b` and Apache Kafka 4.4.0.
Each scan used one assigned partition, `read_committed`, 1 MiB pages and
CRC checks. It verified every offset and decimal value. These are broker
comparisons. They don't measure Partitionline's Rust consumer.

## End-to-end scan time

The uninstrumented reader created a new consumer and checked the watermarks
before each scan. Timing starts before assignment and ends after verifying
the last record. Setup and close are outside this clock. The two brokers
ran on one shared Linux host, on the same logical CPU, serving one scan at
a time from separate copies of the [verified histories](../README.md#four-matching-requests-per-scan).
The reader ran on the other CPU in each pair.

| Server / reader CPUs | Poll cap | RF1 median / max ms | Apache median / max ms | Apache / RF1 median time [95% interval] |
| --- | ---: | ---: | ---: | ---: |
| 3/4 | 256 | 21.224 / 36.059 | 25.094 / 37.802 | 1.182 [1.054, 1.260] |
| 0/1 | 256 | 19.544 / 29.149 | 24.448 / 37.901 | 1.251 [1.155, 1.344] |
| 3/4 | 8,192 | 22.452 / 73.703 | 26.917 / 35.970 | 1.199 [1.121, 1.348] |
| 0/1 | 8,192 | 20.218 / 64.827 | 24.784 / 43.754 | 1.226 [1.093, 1.306] |

Each cell has 24 measured scans per broker and two excluded warmups.
Nearest-rank p99 equals the maximum. RF1 had the slower tail on both
large-poll runs. No median interval reached 2×. The earlier 0.77×
rate at cap 256 remains a separate observation. The operator version,
scan order and surrounding workloads changed. No causal speedup follows
from comparing these studies.

## Where the time went

A [second build of the reader](reader.patch) recorded monotonic timestamps
at the public request-sent and response-received callbacks, before parsing
the response. All 208 traced scans including warmups used **Fetch v6 on
RF1 and v16 on Apache**. All four data replies succeeded on every scan.
The library supplied zero response correlation IDs. The [checker](native_report.py)
requires strict send/receive alternation, one broker and exact page sizes.
Some scans also started a fifth Fetch that was cancelled on client
destruction (`RD_KAFKA_RESP_ERR__DESTROY`). The trace preserves those events.

| CPUs | Poll cap | RF1 / Apache exchange sum ms | RF1 / Apache gap sum ms | RF1 / Apache traced scan ms |
| --- | ---: | ---: | ---: | ---: |
| 3/4 | 256 | 5.317 / 8.845 | 12.295 / 14.240 | 19.734 / 24.102 |
| 0/1 | 256 | 5.645 / 8.029 | 12.537 / 13.486 | 20.490 / 25.931 |
| 3/4 | 8,192 | 5.283 / 7.381 | 12.653 / 13.644 | 19.775 / 23.976 |
| 0/1 | 8,192 | 5.581 / 7.633 | 12.676 / 14.203 | 21.245 / 24.658 |

The exchange sum covers four sends through their respective replies.
The gap sum covers three replies through the following sends. Scan time
also includes assignment through the first send and final receipt through
verification. Columns are independent medians. The gaps include reader
work and scheduling. Even exchange times can include scheduler delay.
Callbacks can change timing. These traces cannot isolate the effect of
protocol version, and v16 alone has no demonstrated speed advantage here.

## Rejected broker change

The [trial](dispatch.patch) replaced dynamic dispatch on the journal
read-ahead cancellation callback with static dispatch. It retained every
cancellation check. In the [fixed v6 page control](../pages.py), median
baseline/trial time ratios for 1 and 64 records per batch were 0.982
[0.909, 1.042] and 1.010 [0.930, 1.088] on [3/4](dispatch-4/scans.jsonl.gz).
They were 1.038 [0.996, 1.089] and 1.011 [0.964, 1.053] on
[0/1](dispatch-1/scans.jsonl.gz). All intervals include one. The trial
remains outside the broker. Two processes of the trial build and Apache
were included as controls. Each had 96 measured scans per topic and CPU
placement. See the [fixed-page method](../README.md#four-matching-requests-per-scan).

## Reproduce

Run from the repository root. Offline verification checks hashes, order,
page boundaries and timings. The [driver](native.py) balances all 24
orders of the two brokers and two readers. The report resamples paired
blocks 5,000 times per cell. Confidence intervals are individual percentile
intervals. These short serial runs leave matched-load latency, throughput
at a common tail budget, other brokers and independent hosts open.

```bash
D=docs/evidence/perf/rf1-fetch-pages-20261216/native
bash "$D/replay.sh" verify
```

The live replay requires the [parent study prerequisites](../README.md),
a C compiler, and librdkafka 2.16.0. Set `K` to the Kafka 4.4.0 directory,
`RDKAFKA_INCLUDE` to the directory containing `rdkafka.h`, and
`RDKAFKA_LIBRARY` to the shared object. Run `bash "$D/replay.sh" live` to
create fresh private histories and rebuild both readers and operators.
The recorded [identities](native-4/identity.json) include library and
executable digests. New timestamps, paths and build environments can
change hashes.
