# RF1 Fetch long polls with a missing partition

**16 December 2026.** A consumer requesting an idle partition and a
missing one could receive thousands of empty replies while waiting for
one record. [The RF1 fix](https://github.com/mingley/partitionline/commit/48d0bef5b1fdfa0b23bbd84b645cf330bdfbd82e)
keeps the missing-key error in the response and lets live partitions
satisfy `min_bytes` within the original wait. Set `max_wait_ms` to zero for
an immediate snapshot. A caller with its own deadline should allow time
for the response after the broker's wait.

For the client, see [small-poll timings](client/README.md) and
[preferred replica refresh and cancellation](preferred/README.md).

## Observed behavior

Each mixed range covers 12 empty Fetch requests per run. Fetch v4, v5
and v6 each ran with both isolation settings and both orders of partitions
0 and 1. Only partition 0 exists. The request asks for one byte and waits
up to 120 ms. The clock runs from sending the framed request through
receipt of the complete reply on a persistent loopback socket.

| Server | Mixed range, ms | Repeat, ms | Idle replies in three windows | Repeat |
| --- | ---: | ---: | ---: | ---: |
| Previous RF1 | 0.086–0.295 | 0.063–0.228 | 3,711 / 5,269 / 5,309 | 2,235 / 6,715 / 6,809 |
| Updated RF1 | 120.944–123.671 | 120.549–121.666 | 3 / 3 / 3 | 3 / 3 / 3 |
| Apache Kafka 4.4.0 | 122.300–135.103 | 121.302–125.095 | 3 / 3 / 3 | 3 / 3 / 3 |

The separate idle loop sent the next v6 Fetch after checking the last
response byte for byte, with a 100 ms maximum wait. Each window stopped
on the first completed reply at or after 300 ms. Every exchange used
94 request bytes and 103 response bytes including frame sizes. The
workload models a caller that retries immediately on an empty live
partition despite a neighboring error. Real clients may refresh metadata
or back off. A longer wait is intentional. The reply counts measure avoidable traffic.

- Across both runs, each server also handled 36 controls. A valid empty
  partition waited. A missing partition alone returned error 3 and an
  out-of-range read returned error 1, both before the wait elapsed.
- With a five-second wait, the driver requested absent `bravo/0`, live
  `alpha/0` and absent `alpha/1`. It created `bravo` after 100 ms and
  produced one 128-byte value to `alpha/0` on another connection.
  Updated RF1 and Apache returned the 198-byte batch and both original
  errors. Previous RF1 completed before the write. A fresh request saw
  the new topic on all three. The driver checked the batch, record value,
  acknowledged offset and both final offset bounds.
- The [router tests](../../../../partitionline-broker/tests/fetch.rs)
  also cover deletion during a wait and prompt completion on read errors.
  The initial missing-key flags use one byte per requested partition,
  at most 4 KiB per mixed poll under the hard partition limit. All-live,
  single-key and zero-wait requests allocate no such table. Known errors
  are encoded once. A separate writer test checks that all storage errors
  use code 6 through Fetch v5 and code 56 in v6.

Apache [filters unknown keys before the read and translates storage errors on return](https://github.com/apache/kafka/blob/4.4.0/core/src/main/scala/kafka/server/KafkaApis.scala#L568-L615).
[ReplicaManager decides whether to wait](https://github.com/apache/kafka/blob/4.4.0/core/src/main/scala/kafka/server/ReplicaManager.scala#L1573-L1591)
using the remaining keys. Compare results by topic and partition. Apache put errors
after live rows and split `alpha` across two topic blocks on the delayed
append. RF1 preserved the input layout. On error 1 Apache encoded a null
aborted-transaction list and RF1 encoded an empty list. These differences
remain visible. Read-committed here covers ordinary records only.

## Verify and repeat

[First pass](poll.jsonl) · [Repeat](repeat.jsonl) · [TCP driver](poll.py) ·
[Offline checks](check.py) · [Broker configuration](../rf1-discovery-20261216/verify.py)

The JSON lines retain elapsed nanoseconds, input order, returned keys,
readiness errors, append replies in hex and binary SHA-256 hashes. Each
decoded row contains the error, high watermark, aborted-array count and
record bytes. The first Apache run required a readiness retry after
error 6. No timed requests were retried.

Run from the repository root. Offline checks need Python 3. Live checks use
Git history, Rust 1.100.1 with locked dependencies, OpenJDK 21.0.12.1 and
the unpacked [Apache Kafka 4.4.0 Scala 2.13 distribution](../../client/apache-4.4.0-20261203/receipt.json).
The [launcher](replay.sh) builds the operators at `bd36a034` and `48d0bef5`,
and the [fixed Rust client](../cold-producer-20261216/cold_send.rs) at
`bd36a034`. The recorded baseline broker and client were reused from
`f3683621` and `ab11dd8b` respectively with identical sources and locks.
Set `BINS` to a directory containing `before`, `after` and `client` to reuse
local executables.

```bash
runner=docs/evidence/perf/rf1-fetch-poll-20261216/replay.sh
bash "$runner" verify
K=/path/to/kafka_2.13-4.4.0 bash "$runner" live
```

Both runs used fresh single-node plaintext listeners on shared Linux during
other builds. Rust used one Tokio worker. Apache used a 384 MiB JVM heap
and two active processors. Scheduling affects timers, especially the short
controls. These are behavior checks without throughput or p99 estimates.
Replication, load, TLS, transaction visibility, additional brokers and
independent hosts still need separate qualification.
