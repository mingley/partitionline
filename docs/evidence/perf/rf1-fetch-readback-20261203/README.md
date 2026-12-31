# Kafka broker Fetch throughput and the 69× readback target

The original 4,500-record librdkafka readback measured **95,632 records/s**
on Partitionline RF1 and **488,934** on Apache Kafka 4.4.0. The goal for
this exact scan is **6,598,608 verified records/s**. It includes assignment,
the first Fetch, delivery into Python, and every offset and payload check.
[Original measurement and verifier](../fixed-java-rf1-20261203/README.md)

Re-running the original Java and librdkafka tools produced **1,155,494
records/s on the archive-installed RF1 broker** (four runs, 1,134,063–1,174,024)
and **632,033 on Apache** (402,428–868,429). RF1 won all four pairs, with a
1.83× ratio of medians and a 12.08× increase over its historical median.
Median per-run Java Produce p99 was 480.5 ms on RF1 and 766 ms on Apache at
the same offered 1,000 records/s. The readback target requires another 5.71×
on this clock. Four pairs do not qualify sustained throughput or leadership.
[All eight fresh runs](fresh.json)

## What changed in the broker

1. The baseline's first 256 messages arrived after 40 ms in 20 of 32
   initial scans. On the same histories, enabling TCP_NODELAY on the
   accepted sockets reduced that to zero. A Kafka consumer needs the last
   bytes before it can decode a complete frame. Apache 4.4.0 also enables
   this option in its acceptor. The network pilot used port 29182 for
   the baseline and 29183 for TCP_NODELAY.
   [Paired pilot scans](window-only/nodelay-pilot.json) ·
   [Socket change](https://github.com/mingley/partitionline/commit/4cb71030631c5fd3b164bba4158c5738a9866ac7) ·
   [Apache acceptor](https://github.com/apache/kafka/blob/4.4.0/core/src/main/scala/kafka/network/SocketServer.scala#L640-L645) ·
   [Linux TCP socket behavior](https://man7.org/linux/man-pages/man7/tcp.7.html)
2. Flat-journal Fetch previously issued separate reads for each stored header
   and payload. A single partition scan now coalesces complete adjacent entries
   into reads of up to 32 KiB. Remaining scan entries, bytes and response
   limits bound each read. The destination sees only entries whose protected
   header, CRC32C and Kafka offsets passed verification. Large entries use
   the direct path. Each partition and each new request starts with an empty
   window. Tests cover a containing offset, exact budgets, short reads, damaged
   headers and payloads, and an oversize entry between two small ones.
   [Journal change and tests](https://github.com/mingley/partitionline/commit/2d4d925cbd4ae63f21570efcdd0bc30f602306be)
3. The four-partition control found a remaining loss with 1 MiB pages at
   that revision. Apache delivered 596,769 records/s and RF1 delivered
   543,912. In a 24-pair experiment on the same RF1 logs, moving from
   8 KiB to 64 KiB writes raised the 1 MiB-page median from 659,392 to
   797,289 records/s. Median process write calls fell from 2,090 to 285.
   The shipping implementation uses 64 KiB for nonblocking TCP and 8 KiB
   for TLS. Partial writes, per-operation deadlines and a yield between
   chunks still apply. A second 24-pair comparison using the archive-installed
   implementation measured 654,396 and 768,066 records/s at 1 MiB.
   A separate trace of the installed program recorded
   TCP_NODELAY and three 65,536-byte writes followed by a 3,452-byte tail.
   [Transport change](https://github.com/mingley/partitionline/commit/ac90a1b9855874161caa7ac977234a8ab1863f7d) ·
   [Prior four-partition trials](window-only/multipart-scans.json) ·
   [Write-size experiment](window-only/write-probe.json) · [Exact-build trials](window-only/write-confirmed.json) ·
   [Probe runner](write_probe.py) · [Socket trace](socket-trace.txt)

## End-to-end results

| Verified scan (records/s) | Previous RF1 | TCP_NODELAY only | Apache 4.4.0 | RF1 candidate | Candidate / previous | Candidate / Apache |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 4,500 decimal values, one partition | 97,314 | 1,069,401 | 1,190,724 | **1,413,787** | 14.53× | 1.19× |
| 1 KiB values, four partitions, 64 KiB pages | 1,446 | 279,737 | 141,737 | **363,902** | 251.74× | 2.57× |
| 1 KiB values, four partitions, 1 MiB pages | 169,231 | 426,906 | 641,292 | **642,053** | 3.79× | 1.00× |

Each number is the median of individual scan rates. Every row has the same
external reader and page settings on every server. The three RF1 builds
read byte-identical copies taken after the seed operator stopped. Apache's
independently produced logs can have different batch boundaries. Each scan creates a fresh reader. Its timed interval starts at assignment
after the watermark check has opened the connection. Four-round crossover blocks put each peer in
each ordering position once. Warmup rows have negative repeat numbers and
are retained separately from the estimates.
[All short scans](short-scans.json) · [All four-partition scans](multipart-scans.json)

The intervals below resample matched four-round blocks 10,000 times with
seed 69. They describe the variation on this VM. Four-partition profiles
have only four blocks and 16 samples per peer, so their p95 and p99 are
both the slowest observed scan. The short replay reduced median process
read calls from 4,851 to 18 and median time to the first 256 messages from
44.82 ms to 1.72 ms. Apache's first delivery took 2.29 ms.
[Summary and interval calculation](summarize.py)

| Scan | Candidate / previous RF1 | Candidate / Apache | Candidate scan p95 / p99 (ms) | Apache scan p95 / p99 (ms) |
| --- | ---: | ---: | ---: | ---: |
| 4,500 decimal values, one partition | 13.38–15.12 | 1.10–1.26 | 6.82 / 8.55 | 6.31 / 9.17 |
| 1 KiB values, four partitions, 64 KiB pages | 231.27–271.22 | 2.03–3.10 | 73.16 / 73.16 | 175.67 / 175.67 |
| 1 KiB values, four partitions, 1 MiB pages | 3.21–4.04 | 0.86–1.07 | 56.57 / 56.57 | 104.59 / 104.59 |

### What the timers count

- **Original Java comparison.** The original runner creates one unique topic
  per run. It executes the same 300-record pilot and four balanced pairs of
  4,500 records. Java offers 1,000 records/s with acks=1, one in-flight
  request, no compression, zero retries, zero linger and idempotence off.
  Both peers have RF1 and min ISR 1. Apache sets
  `log.flush.interval.messages=1`. The operator synchronizes its local
  journal before acknowledgment. A fresh librdkafka consumer checks the
  watermarks, then starts its clock immediately before assigning partition
  zero. Each poll returns up to 256 messages. It checks every offset and
  decimal payload through the final record. Connection setup used by the
  initial watermark check precedes the clock. The prior description called
  these single-record batches. Although the Java setting was `batch.size=0`,
  both historical brokers actually stored one to three records per batch.
  [Fresh Java output and scan times](fresh.json) · [Pilot](pilot.json) ·
  [Original stored batch counts](original-layout.json) · [New batch counts](short-layout.json)
- **Replayed short histories.** Four warmup scans and 32 measured scans per
  broker use the identical original reader, rotating over the four topics.
  This measures a new consumer on warm stored histories. Process read/write
  counts include system calls for sockets and background activity.
  Checking only the 4,500 offset/value pairs in already-delivered native
  message objects took a median 0.607 ms (7.41 million records/s). The target
  allows 0.682 ms for the whole scan. This control omits assignment, Fetch,
  queue delivery and allocation of those objects.
  [Verifier-only samples](verifier.json)
- **Delivery with the broker stopped.** After the first record, a separate
  Linux control suspended its disposable broker and confirmed the stopped
  process state. The same consumer delivered and verified the remaining
  4,499 records with zero additional broker execution. Across 32 runs its
  median was 1.541 ms (2,920,360 records/s) and its fastest was
  3,209,699 records/s. This measures librdkafka-to-Python delivery plus
  verification with response data already available. It gives the next
  optimization a client-side comparison point while preserving the original
  end-to-end target. [Delivery samples](delivery-control.json) · [Runner](delivery_control.py)
- **Four partitions.** Librdkafka writes 4,096 unique 1,024-byte messages
  per partition to four partitions, flushing after each wave of up to 64 per
  partition with acks=1 and one in-flight request. The writer checks each
  delivery receipt, partition, offset and payload. Independent manual readers
  verify all 16,384 values against precomputed expected bytes on every scan.
  Two per-partition Fetch caps (64 KiB and 1 MiB) use an aggregate response
  cap four times as large. There are four warmup scans and 16 measured scans
  per peer and cap. This profile uses the same librdkafka writer on both
  brokers. Its reader checks four watermarks before assignment.
  [Writer receipts](multipart-receipts.json) · [Stored batch counts](multipart-layout.json) ·
  [Reader and writer](multipart.py)

## Fetch RPC timing

| Response page | Broker | RPCs | Records/s in RPC time | p50 ms | p95 ms | p99 ms | p99.9 ms |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 8 KiB | Apache | 760 | 398,577 | 0.231 | 2.100 | 4.486 | 32.983 |
| 8 KiB | Previous RF1 | 784 | 4,506 | 43.912 | 47.875 | 52.413 | 68.609 |
| 8 KiB | RF1 candidate | 784 | 2,853,551 | 0.058 | 0.136 | 0.196 | 1.033 |
| 1 MiB | Apache | 32 | 8,676,792 | 0.519 | 3.780 | 4.453 | 4.453 |
| 1 MiB | Previous RF1 | 32 | 2,525,162 | 1.782 | 43.521 | 43.598 | 43.598 |
| 1 MiB | RF1 candidate | 32 | 8,833,908 | 0.509 | 0.884 | 1.077 | 1.077 |

The same plaintext Fetch v6 client requests from offset zero until the high
watermark, over a TCP connection per scan. Each sample covers sending the
request through receiving the last response byte. Parsing between requests
checks correlation, partition errors, log end and batch boundaries. A
SHA-256 over complete batch bytes must match on every replay of a history
and across all RF1 builds. Apache can return a trailing partial batch on
small pages. The runner resumes at the first incomplete batch's offset.
RPC records/s divides 4,500 by the sum of RPC times. Connection setup, client
delivery and payload verification fall outside this timer. The 1 MiB-page
case has 32 RPC samples per peer, so p99 and p99.9 both select the maximum.
[Wire reader](fetch_v6.py) · [All RPC times and digests](short-scans.json)

## Reproduce on Linux

Measured on one shared Linux 6.18.64 x86_64 host, AMD EPYC 9V74, four CPU
cores of quota. Each tested broker used logical CPU 3. The Java producer
and reader used CPU 4. Apache ran the same KRaft broker and controller on
OpenJDK 21.0.12.1 with a 192–256 MiB heap. Each RF1 operator used one Tokio
worker. Only the selected broker received test traffic. Set `KAFKA_DIST` to
the extracted Apache 4.4.0 distribution. Use two distinct available CPUs and
a filesystem that supports directory fsync.
[Apache archive and checksum](../../client/apache-4.4.0-20261203/README.md) ·
[Server configuration](../rf1-client-broker-20261203/server.properties)

From the repository root, build each operator with a separate Cargo target.
The measured final operator came from the broker crate archive at `ac90a1b9`
and was installed into an empty prefix. Its executable matched a second,
clean source build byte for byte. A preliminary run selected a prototype
from a shared target directory. We stopped that run and excluded its samples.
An early four-partition pilot also stopped before measuring scans because
librdkafka rejected its size settings. The runner sets its reader message
limit to 256 KiB for both peers in that profile.
[Binary and archive hashes](builds.json) ·
[Earlier window-only short scans](window-only/short-scans.json) ·
[Earlier fresh pairs](window-only/fresh.json)

```bash
repo=$PWD
work=$(mktemp -d)
evidence="$repo/docs/evidence/perf/rf1-fetch-readback-20261203"
python3 -m venv "$work/venv"
"$work/venv/bin/pip" install confluent-kafka==2.16.2
for rev in 5fcc09fd 4cb71030 2d4d925c ac90a1b9; do
  mkdir "$work/src-$rev"
  git archive "$rev" partitionline-broker | tar -xf - -C "$work/src-$rev"
  CARGO_TARGET_DIR="$work/target-$rev" cargo install --locked \
    --path "$work/src-$rev/partitionline-broker" --bin operator --root "$work/install-$rev"
done
for profile in short multipart; do
  blocks=8
  if [ "$profile" = multipart ]; then blocks=4; fi
  "$work/venv/bin/python" "$evidence/compare.py" "$KAFKA_DIST" \
    "$work/install-5fcc09fd/bin/operator" "$work/install-4cb71030/bin/operator" \
    "$work/install-ac90a1b9/bin/operator" "$work/$profile" \
    --broker-cpu 3 --client-cpu 4 --profile "$profile" --blocks "$blocks"
done
python3 "$evidence/summarize.py" "$work/short/scans.json" "$work/multipart/scans.json"
python3 "$evidence/batch_layout.py" "$work/short/seed" "$work/short/apache-data" pl-java-perf-
python3 "$evidence/batch_layout.py" "$work/multipart/seed" "$work/multipart/apache-data" pl-batched-readback
"$work/venv/bin/python" "$evidence/write_probe.py" "$work/install-2d4d925c/bin/operator" \
  "$work/install-ac90a1b9/bin/operator" "$work/multipart/seed" "$work/write-probe" \
  --broker-cpu 3 --client-cpu 4
"$work/venv/bin/python" "$evidence/delivery_control.py" "$work/install-ac90a1b9/bin/operator" \
  "$work/short/seed" "$work/delivery" --broker-cpu 3 --client-cpu 4
```

The four fresh pairs and warm replays measure a short RF1 loopback workload.
The next 69× milestones include sustained verified readback, mixed Produce
and Fetch, larger partition counts, compressed traffic and separate client
comparisons on a fixed Apache broker. Replicated and authenticated server
comparisons require matching operational support. Keep the client-delivery
clock and verify the data on independent hardware for a qualification claim.
[Performance goal and workload matrix](../../../plan/next-work.md#the-69-performance-goal) ·
[Benchmark contract](../../../internal/benchmark-contract.md)
