# Next work

Updated 2 December 2026. Use the latest stable Rust. The
[task registry](tasks.json) tracks status, dependencies and acceptance checks.
The [status page](../STATUS.md) records the source tested by each run.

The goal is the fastest fully featured, production-ready Kafka client **and**
broker. Track client interoperability, broker recovery and comparative
performance independently. Published client baseline: 0.2.0. Main contains
0.2.1 preparation. Qualify each small crate update on its exact candidate.

## Wire and recovery priorities

The RF1 plaintext operator advertises Produce 3–13, Fetch 4–6, ListOffsets
1–3, Metadata 0–13, ApiVersions 0–4, CreateTopics 2–4 and DeleteTopics 1–6.
The process test exercises ApiVersions v0, Metadata v1, CreateTopics v4,
Produce v3 and Fetch v4, including readback after restart. For each remaining
range, compare the minimum, maximum and unsupported versions against pinned
Apache brokers (4.1.2, 4.2.1, 4.3.1), then record negotiated versions,
per-partition errors and readback with Java and librdkafka clients. Track
Kafka 4.4 as a separate compatibility target.
[Process test](../../partitionline-broker/tests/operator_server.rs) ·
[Apache wire schemas](https://kafka.apache.org/43/design/protocol/)

1. Preserve acknowledged RF1 data during recovery. The operator now refuses
   startup before creating a replacement catalog when partition files remain.
   On Linux x86_64 the process test failed on `bbc087a` because startup
   created an empty journal. With the guard, it passed after restoring the
   original catalog and comparing the Fetch response byte for byte. A local
   librdkafka 2.16.0 peer also created a topic, produced with acks=1 and
   idempotence off, and fetched the original value at offset 0 by direct
   assignment after restoration.
   Next, exercise incomplete backups, abrupt process death and rolling upgrades.
2. Qualify replicated acknowledgments and leader failover before extending
   durability claims. Record client-visible offsets and errors alongside ISR,
   high watermark and recovery diagnostics. Follow with group rebalances,
   transaction-marker recovery, read-committed isolation and SASL renewal.
3. Triage dependency PR failures separately. PR 125's ListOffsets generator
   hit an HTTP 404. PR 126 exceeded a macOS scheduling bound in offset commit
   validation. PR 123 recorded a different macOS bound and a Windows consumer
   exit (0xc00000fd). Reproduce those failures on their respective targets.
   [PR 125](https://github.com/mingley/partitionline/pull/125) ·
   [PR 126](https://github.com/mingley/partitionline/pull/126) ·
   [PR 123](https://github.com/mingley/partitionline/pull/123)

## Client

- Kafka 4.3.1 verified mixed-topic receipts, flush, close and buffer release
  with fixed partitions on a healthy broker.
  [Live producer check](../evidence/client/producer-live-receipts-20261119/README.md)
- Extend the producer proof to sticky selection, callback outcomes, idempotent
  retry and broker faults. Ambiguous writes still need an ownership and
  producer-epoch policy. Mixed-topic
  reservation now counts partition visits toward the per-poll budget.
  Check the scheduling and throughput of wide batches against Kafka.
  [Reservation trials](../evidence/client/producer-group-reservation-20261119/slot-replacement.md)
- Producer sizing now counts bytes and finds the maximum timestamp in one
  pass. The paired request workloads verify exact wire bytes and include
  all five codecs. The speed results cover local encoding.
  [Sizing measurements](../evidence/client/producer-fused-sizing-20261119/README.md)
- Expand the registered wire and live case matrix beyond the selected Produce
  and ListOffsets bodies and the new Metadata v13 cases. Check negotiated versions,
  authentication renewal, group churn, transaction recovery and the independent
  consumer histories. The support matrix describes what is exercised today.
  [Support matrix](../support.md) · [Client capabilities](../gaps.md)
- Finish the 24-hour resource and fault campaign and seven-day continuity run.
  Keep failed attempts and actual process closure records.

## Broker

- Complete replicated partition data, high-watermark and min-ISR semantics,
  native KRaft and transaction marker propagation.
- Extend plaintext Produce pacing to authenticated quotas, Kafka quota
  administration, Fetch and replication. Verify sustained overload.
  [Produce pacing](../evidence/broker/plaintext-produce-pacing-20261119/README.md)
- The archive and installed operator passed a local admin journal round trip.
  Check installed Kafka serving and record readback, secure deployment,
  partition-data restore and upgrade workflows.
  [Broker archive](../evidence/broker/archive-20261120/README.md)
- Verify process-wide bounds with real contention, overload, graceful shutdown,
  mixed-version upgrades, backup and restore. The benchmark plan depends on the
  same durability and security behavior for each peer.
  [Broker plan](broker-implementation.md)

## Schema Registry

- Trusted HTTPS lookup and a live Avro Produce and Fetch round trip passed.
  [Round-trip check](../evidence/schema/registry-avro-roundtrip-20261119/README.md)
- Trusted HTTPS with HTTP Basic passed. The packaged crate builds and tests
  with default, all and no default features.
  [Basic auth](../evidence/schema/registry-basic-auth-20261119/README.md) ·
  [Package](../evidence/schema/companion-package-20261119/README.md)
- Qualify bearer tokens, credential rotation, Kafka TLS and the remaining
  formats. The first JSON trial kept every measurement, including slower
  small and escaped Avro bodies and higher RSS at 8 MiB.
  The ownership-only trial also had slower 1 and 8 MiB parses.
  [Combined trial](../evidence/schema/registry-json-resources-20261120/combined/README.md) ·
  [Ownership-only trial](../evidence/schema/registry-json-resources-20261120/owned-fields/README.md)
  [Companion guide](../schema-companion.md)

## Performance and release

The [x86_64 codec gate](../evidence/perf/codec-instructions-20261119/README.md)
checks ten instruction counts. Resolve the LZ4 decode instruction miss
recorded on `e7c6e3c`. The latest record parser and frame reader trials
missed the limit. Repeat the codec checks on the release candidate.
[LZ4 trace](../evidence/client/lz4-main-decode-20261119/linked-code.md) ·
[Record parser](../evidence/client/record-slice-20261120/README.md) ·
[Frame reader](../evidence/client/lz4-input-slice-20261120/README.md)

For client comparisons, hold the Apache broker fixed and vary the client.
For broker comparisons, hold the real client and offered load fixed and vary
the server. Pin records, partitions, batching, codec, acknowledgments, ISR,
fsync policy and security. Report producer throughput, consumer throughput,
open-loop p50/p95/p99/p99.9 latency, errors and resource use with repeated
paired runs and verified record histories. Keep RF1 comparisons in their own
profile until replicated behavior matches.

Run matched client and broker cases on a
controlled x86_64 host, with equal durability and security settings, raw
measurements, all failures and independent record verification. Repeat the
comparison on the same host or equivalent hardware. Use `--artifact-root` to
check the reported bundle lengths and digests. A profile claim requires
a win in every required case. Suite HOLD remains active.
[Benchmark contract](../benchmark-contract.md)

Run the applicable correctness, lint, docs, packaging and release rehearsal
checks on the exact release candidate. Preserve failed, skipped and ignored
checks in the evidence. Publish once the candidate meets its release gates.
[Release guide](../RELEASE.md)

The [previous handoff](https://github.com/mingley/partitionline/blob/2496b978fdaf0d3919b766dbe3401d6d7d3d9739/docs/plan/next-work.md)
retains the earlier experiments and detailed evidence.
