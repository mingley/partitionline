# Kafka Fetch v6 long polls and page timing on RF1

**16 December 2026.** The updated RF1 listener answered a 31-second empty
Fetch and accepted the next request on the same connection. It answered
about two seconds earlier than Apache Kafka 4.4.0. In a separate readback
check, sending both brokers identical Fetch v6 requests did not reproduce
the earlier librdkafka slowdown. The 2× target remains open.

## Long polls on operator serve

[Kafka's Fetch request](https://github.com/apache/kafka/blob/4.4.0/clients/src/main/resources/common/message/FetchRequest.json#L74-L75)
defines `MaxWaitMs` as an upper bound. RF1 previously allowed up to 60 s
for the read while its 30 s handler deadline closed the connection.
[The fix](https://github.com/mingley/partitionline/commit/70d2f15c52a525c60e17759d0713c38774b15c09)
uses the absolute deadline, including any time spent waiting for a handler.
When a read wakes it needs another snapshot. RF1 sets aside one quarter of
the remaining budget, capped at one second, for that work. Notifications
cannot restart the budget. Short waits still end on data or their own
deadline. A slow final read can still exhaust the handler deadline.

| Listener | 150 ms request | 31,000 ms request | Immediate follow-up after the long request |
| --- | --- | --- | --- |
| [Previous RF1](before.json) | 152.51 ms | EOF at 30,001.78 ms | Connection closed |
| [Apache 4.4.0](apache.json) | 157.97 ms | 31,004.16 ms | Same reply |
| [Updated RF1](after.json) | 152.06 ms | 29,001.16 ms | Same reply |

The [wire probe](wait.py) used one empty partition, v6, `min_bytes=1`
and read uncommitted. Each wait used its own TCP stream. An immediate
read on the stream first verified readiness. The five successful waits
returned the same response bytes as that read and the follow-up. Each
timing is a single observation. The [TCP tests](../../../../partitionline-broker/tests/fetch.rs)
also check the shorter two-second handler budget and the unchanged
cancellation contract for `open_with_read_store`. Direct router calls do
not acquire a transport budget.

## Why check identical pages

In the [short-records comparison](../short-records-20261216/README.md#broker-comparisons),
librdkafka read single-record batches with `read_committed` and a
256-record cap at 0.77× the Apache rate on RF1. Each broker won 12 of 24
paired scans. The [poll breakdown](diagnose.py) shows where to investigate.
Polls 0, 56, 112 and 168 contain the first offsets of the four v6 pages.

| Median per scan in ms | Four polls | Other 188 polls | Scan | Full lifecycle |
| --- | --- | --- | --- | --- |
| RF1 | 26.480 | 1.359 | 29.971 | 34.217 |
| Apache | 18.635 | 1.534 | 23.111 | 33.992 |

The medians are independent. Scan time also includes work between polls.
Those polls include reader buffering and decoding. Their negotiated Fetch
versions and request times were not captured. Record actual versions and
socket timings with each native reader before attributing the difference
to server I/O.

## Four matching requests per scan

The [wire driver](pages.py) sends a single read-committed partition per
request with a 1 MiB page, minimum 1 byte and maximum wait 10 ms. It uses a
fresh loopback socket per scan. Each scan sums four send-to-complete-reply
times. Connection and byte checks are outside that clock. It checks the
entire reply against the stopped log, including any Apache partial trailing
batch. The next request restarts at the first incomplete offset.

The two warm, uncompressed histories have 49,152 or 262,144 records. The
immutable inputs have matching batch digests on both brokers. [CPU 3/4](final-4/identity.json)
and [CPU 0/1](final-1/identity.json) name server and driver CPUs on the same
shared host. RF1 used one Tokio worker. Apache ran a combined KRaft node.
The fixed-protocol comparison measures the previous and updated RF1
executables, a second process of the updated binary, and Apache. Raw scans
are available for [3/4](final-4/scans.jsonl.gz) and [0/1](final-1/scans.jsonl.gz).

| CPUs | Records per batch | Previous RF1 p50 ms | Updated RF1 p50 / p99 ms | Apache p50 / p99 ms | Updated / Apache p50 time [95% interval] |
| --- | --- | --- | --- | --- | --- |
| 3/4 | 1 | 5.199 | 5.163 / 16.488 | 6.961 / 45.574 | 0.742 [0.653, 0.863] |
| 3/4 | 64 | 3.661 | 3.662 / 17.721 | 6.807 / 47.855 | 0.538 [0.467, 0.695] |
| 0/1 | 1 | 5.087 | 5.052 / 21.888 | 7.334 / 44.537 | 0.689 [0.604, 0.796] |
| 0/1 | 64 | 3.451 | 3.445 / 22.869 | 6.817 / 59.437 | 0.505 [0.438, 0.632] |

Lower is better. No upper bound reached 0.5. Every previous/updated
interval included 1. Each cell uses 24 balanced blocks × 4 scans per
process following eight warmup scans. The [report](report.py) resamples
whole blocks together 5,000 times per placement. Nearest-rank p99 is
the sample maximum. The second updated process reached 66.53 ms on
single-record batches on 3/4. These serial scans cover neither matched
offered load nor throughput at matched p99. They do not qualify other
brokers, durability settings, authentication, replication or sustained load.

### Rejected cache experiment

A [trial patch](borrow.patch) checked Kafka assignment on the cached bytes
before copying them into the response. This separate run used the previous
RF1 as its base. Previous/trial median time ratios on 3/4 and 0/1 were
1.003 and 1.042 for single-record batches, 0.972 and 0.985 for 64-record
batches. The one apparent gain, 1.042 [1.003, 1.093], coincided with
a trial/copy ratio of 0.957 [0.925, 0.997] between identical binaries.
The patch was dropped. [3/4 trial](cpu-4/scans.jsonl.gz) and
[0/1 trial](cpu-1/scans.jsonl.gz) remain available. Other checks ran
concurrently on the shared host during the trial.

## Reproduce

Run from the repository root. Verification uses Python 3.12 and
`sha256sum`. It checks the [raw files](sha256.txt), the earlier archived
polls, both sets of page measurements and [client offset results](../consumer-leader-lookups-20261216/README.md).
The [build record](builds.json) includes the revisions and binary digests.

```bash
D=docs/evidence/perf/rf1-fetch-pages-20261216
bash "$D/replay.sh" verify
cargo test --manifest-path partitionline-broker/Cargo.toml --locked --test fetch -- rf1_long_poll_replies transport_deadline_cancels_wait
```

The [live replay](replay.sh) needs Linux CPUs 0–4, a checkout with the
listed commits, stable Rust, JDK 21 and Apache Kafka 4.4.0. The pages mode
also needs `confluent-kafka==2.16.2` to create new [paired histories](../rf1-catchup-20261204/prepare.py).
The recorded scans used copies of the verified December 4 histories with
retention disabled. New runs will have different timestamps and hashes.
Both modes leave the output in a fresh directory.

```bash
export K=/path/to/kafka_2.13-4.4.0
bash docs/evidence/perf/rf1-fetch-pages-20261216/replay.sh limits
bash docs/evidence/perf/rf1-fetch-pages-20261216/replay.sh pages
```
