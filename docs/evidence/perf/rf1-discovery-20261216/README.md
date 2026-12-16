# Kafka 4.4.0 discovery and classic group startup

On 16 December 2026, Java Admin, Producer and Consumer sent **six
ApiVersions requests instead of twelve** to `operator serve`. This removed
one fallback exchange per connection. The number of connections stayed
at six. The [new RF1 broker](https://github.com/mingley/partitionline/commit/12d342a28a9de8ba7702b25e2eb8dfaa46fc9961)
and Apache both answered v5 on the first try. The
[previous broker](https://github.com/mingley/partitionline/commit/1bb04b878a91dd68c4a0e036a8061c1067a21cb3)
returned error 35 with its v4 ceiling. The Rust client starts with v4.

## What went over the wire

[Discovery.java](Discovery.java) calls `Admin.describeCluster`, checks the
cluster ID, controller, node ID 7 and endpoint, then creates a one-partition
RF1 topic. A non-idempotent Java producer with `acks=1` writes four binary
bytes. An assigned consumer verifies the partition, offset 0, null key and
payload. On the second connection the producer and consumer sent their
learned cluster and node IDs. Admin omitted both each time. The Java
[network client](https://github.com/apache/kafka/blob/4.4.0/clients/src/main/java/org/apache/kafka/clients/NetworkClient.java#L1145-L1155)
can log a populated request object even when v4 omits the IDs on the wire.
See the compressed traces for [old RF1](before.trace.gz), [new RF1](after.trace.gz)
and [Apache](apache.trace.gz).

[ApiVersionsProbe.java](ApiVersionsProbe.java) uses Apache's generated codecs,
the [v5 request schema](https://github.com/apache/kafka/blob/4.4.0/clients/src/main/resources/common/message/ApiVersionsRequest.json),
[request validation](https://github.com/apache/kafka/blob/4.4.0/clients/src/main/java/org/apache/kafka/common/requests/ApiVersionsRequest.java#L95-L129)
and [broker checks](https://github.com/apache/kafka/blob/4.4.0/core/src/main/scala/kafka/server/KafkaApis.scala#L1431-L1450)
as references. On one socket per broker it checks signed correlations,
frame consumption, errors, ranges and v4 recovery after an unsupported v6.

| Request | New RF1 and Apache Kafka 4.4.0 |
| --- | --- |
| No identity (null, −1), exact pair or valid unknown tag | Success with ApiVersions 0–5 |
| Only one ID, invalid software name or version | INVALID_REQUEST (42), no keys |
| Either ID wrong, including an empty cluster with a node or a node of −2 with a cluster | REBOOTSTRAP_REQUIRED (129), no keys |
| Future version | UNSUPPORTED_VERSION (35), v0 response listing only key 18 |

All 13 cases agreed on those checks. Success listed **8 keys on RF1 and
77 on Apache**. [Observed replies and public client checks](result.txt)
Identity checks do not authenticate clients. Rust v5, automatic recovery
from a stale endpoint, secured discovery and the rest of the Kafka APIs
remain separate work. The historical embedded profiles still cap at v4.

## Rust client on a cold Apache coordinator

[check_rejoin.rs](check_rejoin.rs) offers range and cooperative-sticky,
reads the Java record, commits, forces a rebalance, checks for duplicate
delivery, verifies generation 1 → 2, ownership and committed offset 1,
then leaves. Each run uses a new Kafka data directory. No other group
warms up `__consumer_offsets`.

The [initial client](https://github.com/mingley/partitionline/commit/a76af88c916fc1df459140b03c21bfc0b59c5f03)
[returned NOT_COORDINATOR](initial.txt) after immediate rediscovery.
The [fix](https://github.com/mingley/partitionline/commit/29664a7c8adf0c1f534b857fdef2cb33e1cc9281)
passed the [full flow](result.txt). In [four more runs](cold.txt) both
old clients returned code 16 and both patched clients completed the flow.
These are observations on six fresh brokers. Startup timing can vary.

Classic JoinGroup now backs off on decoded coordinator errors 14, 15 and 16
before the first generation. Each of at most eight attempts allows the
existing immediate rediscovery. The original deadline, offered protocols
and any member ID already assigned remain in force. Tests cover exhaustion,
timeouts, authorization, fencing and established-member behavior. This
does not retry arbitrary transport errors, SyncGroup or commits. See the
[separate allocation study](../join-subscription-reuse-20261216/README.md)
for the subscription reuse change.

## Broker timing through Java Admin

Each timed call creates a fresh Java Admin in a warm JVM, describes the
cluster, checks its identity and closes. Clients run one at a time.
Latency starts at the scheduled arrival and ends at successful verification.
Close time affects the next request and the completed rate. Each scheduled
block drains before switching peers. The denominator is the longer of the
scheduled window and time through the final close. This counts backlog
without crediting an early finish. There were no failed timed calls.

The first run used 30 warmups per broker, followed by 24 paired blocks
of ten calls at 25/s per broker and then 24 more blocks with no pacing.
Serial throughput including close was 445.9 calls/s on old RF1, **477.2**
on new RF1 and 297.3 on Apache. New RF1 divided by Apache was 1.61×
(95% interval 1.38–1.88). Its ratio to old RF1 was 1.07× (0.93–1.23).
Serial p99 rose from 6.97 to 8.01 ms. At 25/s, new RF1 p50 was 3.73 ms
against Apache's 6.66 ms. The p99 results were 75.23 and 79.60 ms,
with a paired ratio interval of 0.22–2.42. [Raw samples](timings.csv.gz)
and [all intervals](summary.json).

For two further runs we set a **25 ms p99 budget** and offered 100,
200, 300 and 400 calls/s. Each had 360 warmups per broker, then 12 paired
blocks of 60 arrivals per rate per broker. The second run reversed the
rate order and changed CPU placement. All runs cycle through all six
orders of the three brokers. The workload is connection discovery only.

| Order | Offered/s | Old RF1 p99 ms | New RF1 p99 ms | Apache p99 ms | New RF1 / Apache p99 (95%) | Completed/s, new RF1 / Apache |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Ascending | 100 | 101.59 | 18.67 | 20.85 | 0.90 (0.36–1.87) | 99.7 / 99.9 |
| Ascending | 200 | 23.75 | 15.12 | 32.89 | 0.46 (0.12–3.19) | 200.0 / 196.2 |
| Ascending | 300 | 35.48 | 12.76 | 30.68 | 0.42 (0.19–0.91) | 299.4 / 291.7 |
| Ascending | 400 | 20.53 | 17.40 | 71.93 | 0.24 (0.12–0.80) | 393.0 / 378.4 |
| Descending | 400 | 53.63 | 57.38 | 149.23 | 0.38 (0.16–0.47) | 370.3 / 283.1 |
| Descending | 300 | 5.94 | 6.70 | 23.67 | 0.28 (0.17–1.17) | 300.0 / 297.5 |
| Descending | 200 | 9.55 | 7.27 | 64.37 | 0.11 (0.04–1.08) | 199.7 / 200.0 |
| Descending | 100 | 45.83 | 58.91 | 65.99 | 0.89 (0.10–5.44) | 100.0 / 100.0 |

[Ascending data](grid.csv.gz) · [Ascending intervals](grid.json) ·
[Descending data](descending.csv.gz) · [Descending intervals](descending.json)

**The 2× goal remains open.** At 300/s, new RF1 p50 was 0.97 and 0.89 ms
against Apache's 1.51 and 1.43 ms. New RF1's p99 upper bounds at 200/s
and 300/s stayed below 25 ms in both runs. At 100/s and 400/s the second
run missed the budget. Apache's p99 upper bound exceeded the budget in
every cell, including 25.023 ms at 300/s descending. These nonmonotonic
results cannot establish a capacity ratio at matched latency. At 400/s
descending RF1 met the relative p99 goal but missed the absolute budget
and had a higher p99 than old RF1. Retest with long steady intervals,
isolated hosts and CPU, JVM pause and queue measurements.

[Analysis](analyze.py) uses nearest-rank latency and 4,000 resamples of
whole paired blocks with replacement (seed 1242). Each JSON array contains
the estimate and the 2.5th and 97.5th bootstrap percentiles. Tail estimates
are sensitive to a few stalls. These intervals cover within-run variation
only. Do not combine placements or extrapolate to other clients, sustained
operation, production capacity, replicated writes or the 69× readback goal.
Alternative brokers and independent hosts remain unmeasured here.

## Reproduction

This Linux x86-64 host reported AMD EPYC 9V74 and a four-CPU quota.
All three processes shared CPUs 1 and 2, with one Java driver on CPU 0.
For the descending run they used CPUs 2 and 3 with the driver on 4.
Only one broker received calls at a time. The two release-mode operators
used one Tokio worker each. Apache combined a KRaft controller and broker
with a 384 MiB heap and two network and two I/O threads. All listeners
used plaintext loopback, the same cluster and node IDs and empty data
directories. Background work, resource consumption and the extent of the
advertised API differed. See [server settings and wire checks](verify.py),
[launcher](timing.py), [driver](TimedDiscovery.java) and [binary hashes](sha256.txt).

Recheck the retained files in this directory with Python 3 and NumPy 2.3.5.
The trace check only needs the standard library.

```bash
set -euo pipefail
python3 -B analyze.py timings.csv.gz | cmp - summary.json
for order in grid descending; do
    python3 -B analyze.py "$order.csv.gz" | cmp - "$order.json"
done
E=$PWD
work=$(mktemp -d)
for peer in before after apache; do
    gzip -dc "$peer.trace.gz" > "$work/$peer.trace"
done
(cd "$work" && K=. PYTHONPATH="$E" python3 -B -c 'from verify import check_trace
for peer in ("before", "after", "apache"): check_trace(peer)')
```

To repeat from the repository root, use Rust 1.100.1 with cached locked
dependencies, OpenJDK 21.0.12.1 and the unpacked Apache Kafka 4.4.0
Scala 2.13 [distribution with this SHA-512](../../client/apache-4.4.0-20261203/receipt.json).
The [replay script](replay.sh) extracts the tested Git revisions, builds
both operators and client probes in private directories, runs the live
checks and times the three schedules. It requires Linux CPUs 0–4.
Build paths can affect executable hashes.

```bash
K=/absolute/path/kafka_2.13-4.4.0 bash docs/evidence/perf/rf1-discovery-20261216/replay.sh
```
