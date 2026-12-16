# Status

Updated 16 December 2026. The published client is
[partitionline 0.2.0](https://crates.io/crates/partitionline/0.2.0).
The 0.2.1 tag points to `75986193`. Main prepares client 0.2.2.
[Patch notes and registry status](RELEASE.md) The broker and Schema
Registry companion are unpublished. The standalone broker serves a plaintext,
single-node profile.

## Client

- Kafka 4.4.0 confirmed explicit `range` and `uniform`, broker default,
  property-file selection and a CLI override. The client retries transient
  coordinator errors during its initial KIP-848 join within the original
  deadline. [Live checks and scope](https://github.com/mingley/partitionline/blob/17d40c6827f60af15d4f97d305b10c032b66ff87/docs/evidence/client/discovery-assignor-20261216/README.md) · [Try it](guide.md#consumer-groups)

- At `955f695f`, the Rust client and Apache Kafka 4.4.0's Java assignor
  agreed on the 4/4 split in all 16 restricted-subscription replays.
  Across eight single-broker mixed groups and four RF2 coordinator moves,
  both client revisions and Java verified 516 records and 96 final offsets.
  The candidate's median assignment rate was 1.41× to 5.02× Java across
  five 8,192-partition inputs. Authenticated groups and abrupt loss remain
  open. [Source, rates, p99 and member receipts](https://github.com/mingley/partitionline/blob/aaaf371819b96c72d7060667de5fff94ec87b3be/docs/evidence/perf/sticky-balance-20261205/README.md)

- On Kafka 4.4.0, the current client at `61ef9753`, preceding Rust and Java
  each completed four cooperative-sticky joins, forced rebalances and
  resubscriptions. Across seven byte-verified encoding shapes Rust ranged
  from 1.30× to 2.76× Java at the median. Shuffled input lost 1.4% against
  preceding Rust and Java had the lower one-topic p99. All seven 69×
  subscription targets remain open.
  [Per-input rates, full tails, group ownership and commit evidence](https://github.com/mingley/partitionline/blob/3501f9538f9b48bf6f506fc1d3917309d44bde89/docs/evidence/perf/group-subscription-20261204/README.md)

- At `09daaa3c` the capped Rust consumer verified 10,977,142 records/s
  on committed RF1 with 64 records per batch and 8,192 per poll. Median first
  delivery fell from 16.82 to 3.01 ms. The 16-cell comparison verified
  2,048 scans. Java led on first delivery in four single-record cells.
  [Rates, p95/p99, published pins and independent repeat](https://github.com/mingley/partitionline/blob/93ed934b8bcd63b4c580763c5671abd8c36704b0/docs/evidence/perf/poll-window-20261204/README.md)

- The 0.2.2 consumer at `79221f4c` kept a compacted partition within its
  last stable offset. On Apache Kafka 4.4.0, Rust, Java and librdkafka
  agreed on open, aborted and committed transaction visibility. The
  single-partition performance study records 2,048 measured scans across
  16 cells, plus independent repeats. [Client outcomes and latency tails](https://github.com/mingley/partitionline/blob/7667de83256cbe5f68e0e18c6dfcd022ff561179/docs/evidence/perf/stable-fetch-20261204/README.md)

- The capped consumer at `2aa631ff` completed 192/192 verified catch-ups on
  fixed Apache Kafka 4.4.0 and RF1 brokers. The 32-partition RF1 cell with
  eight records per poll reached 1,125,876 records/s versus 189,584
  for Java. The public rate, poll tails and predeclared 69× targets for each
  workload are in the [buffered consumer comparison](https://github.com/mingley/partitionline/blob/bd258491e92cf4bd3304369e8ec9d4cb0dabfb0a/docs/evidence/perf/consumer-drain-20261204/README.md).

- The 0.2.2 archive's named Admin client reached 2.08–2.24× Apache Java's
  verified median on six group-offset workloads against Apache Kafka 4.4.0.
  With 64 partitions the local and remote coordinator rates were 72,443 and
  58,416 offsets/s. Five clients verified 7,200 timed calls and followed
  two planned leader moves. The archive had lower p99 in all six cases.
  A separate source comparison had two higher Rust p99 measurements.
  [Per-topology rates, tails, wire versions and the six outstanding 69× targets](https://github.com/mingley/partitionline/blob/221ccabd7cb122c2fc4ae36a560528a77d908e37/docs/evidence/perf/admin-live-coordinator-20261204/README.md)
- Over Kafka SASL_SSL/PLAIN, the renewed client reached 2.10–2.34× Java
  at the median after idle and 28.09–30.72× the separate 0.2.0 pins.
  At 16 partitions Rust took 20.97 ms at p99 and Java took 14.06 ms.
  [Session renewal, matched rates and remaining targets](https://github.com/mingley/partitionline/blob/85d1dd0c8343b47b6d527677f8b13f0457154ec3/docs/evidence/perf/admin-sasl-renewal-20261204/README.md)

- At `3c10f71f`, the archive-built Rust client verified all 6,400 attempts
  in an independent comparison with its previous build. Single-record
  1 MiB medians rose 7.45% on RF1 and 4.98% on Apache. The 64-record 1 MiB
  Apache median fell 0.5%, within the paired interval.
  [Workload, per-peer results and client release evidence](https://github.com/mingley/partitionline/blob/4e9ee62fa65b8e0895e48e01d9391253b5bd4856/docs/evidence/perf/fetch-delivery-20261204/README.md)

- The 0.2.2 candidate verified all 240 scans in the five-reader comparison
  and all 1,600 candidate scans in a separate two-reader tail run. On RF1
  with 64-record batches and 1 MiB pages, it delivered 3,741,329 records/s.
  Java delivered 2,181,691 and native librdkafka 3,468,017. On RF1 with
  single-record batches and 64 KiB pages the 200-round candidate p99 was
  higher than tagged 0.2.1 (6.582 vs 5.649 ms).
  [Consumer and broker measurements, raw trials and scope](https://github.com/mingley/partitionline/blob/32bc95ecdb3cb531541d61370a1895f5f37da410/docs/evidence/perf/capped-consumer-20261204/README.md)

- The packaged 0.2.1 consumer candidate completed 240/240 verified reads
  on Apache 4.4.0 and Partitionline RF1 after a fragmented-response fix.
  Published Rust 0.2.0 completed 211/240 and the previous main 210/240.
  The candidate's median exceeded Java's in all eight single-partition
  workloads. Three of the eight paired intervals excluded a tie. Native
  librdkafka had the highest median in seven workloads.
  [Consumer throughput, scan tails and remaining gaps](https://github.com/mingley/partitionline/blob/6f8c4bef5907ec95cc2c8dec4e1c981674d12f89/docs/evidence/perf/client-fetch-pages-20261203/README.md)

- On a fresh Apache Kafka 4.4.0 broker, Rust Admin created a topic, the
  round-trip example verified offset 0, and the transaction example committed
  offset 1. An independent librdkafka producer aborted offset 3. Readers
  reached high watermark 5 and saw offsets 0/1 with committed isolation
  and 0/1/3 with uncommitted isolation. All payloads matched.
  [4.4.0 receipt, version ranges and reproduction](https://github.com/mingley/partitionline/blob/efe52a2c0f48754e9c9b9a6a5ba463046f967474/docs/evidence/client/apache-4.4.0-20261203/README.md)

- On `e5f31225`, cancelling assignment in a large decoded queue left 4,096
  charged bytes for 2,048 live bytes. Regression checks now cancel twice,
  compare the charge with live records and fetch all 2,048 unaffected records
  in order. A separate test keeps 2,047 assigned framed queues through
  cancellation during key discovery and frame cleanup. Cancelling a public
  `assign_many` after the peer received Metadata also used to lose the prior
  assignment. Its position, leader epoch and topic identity now survive.
  [Consumer regression cases](https://github.com/mingley/partitionline/commit/35ec92b4c78782169931dcbd5220dfba313017b7)

- At `e63b8829`, the Windows caller responsiveness test measured 80.63 ms
  against an 80 ms limit on a fixture with 500,000 successful replica log
  directory rows. The revised Admin path keeps only errors and skips the
  assignment scan when the response contains none. With two RF1 partitions
  on Apache Kafka 4.3.1, Java Admin and Partitionline agreed on success for
  the configured log directory and `LOG_DIR_NOT_FOUND` (57) for an absent
  directory. Requesting the failed replica twice through Partitionline
  returned codes `[57, 0, 57]` in input order. A separate regression covers
  duplicate wire rows, missing rows, unsolicited partitions and broker isolation.
  [Windows test result](https://github.com/mingley/partitionline/actions/runs/47173929905/job/144494816894)
- Cancelling and retrying a manual assignment on `51853179` let the next
  Fetch return only 1,023 of 2,998 buffered records from unaffected
  partitions. With the revised scan, the same public calls returned all
  2,998 in their original interleaved order and released their buffer charge.
  [Regression and fix](https://github.com/mingley/partitionline/commit/98e713e1a881882701d170f433bd96a485c19b71)
- The Linux verifiable consumer reproduced a stack overflow in the interval
  auto-commit path under a 768 KiB stack limit. The revised group polling
  code passed the same end-to-end case and the existing close/commit and CLI
  suites. The native Windows default-feature run also passed at `51853179`.
  The patch release requires both native profiles on its exact candidate.
  [Windows failure](https://github.com/mingley/partitionline/actions/runs/44678700295/job/136096626936) · [Native candidate check](https://github.com/mingley/partitionline/actions/runs/47168448354/job/144474923525) · [Group change](https://github.com/mingley/partitionline/commit/37561e42b4edc91a6fe85f660b08fe17bba71880)

- Kafka 4.3.1 verified 3,072 producer receipts under each of default and all
  features. After flush and close, Apache's Java tools checked all 3,840
  stored offsets, keys and values in each lane.
  [Live delivery](https://github.com/mingley/partitionline/blob/189a35e2da9ac4aac0a2acb97f651e6434bd2213/docs/evidence/client/producer-live-receipts-20261119/README.md)
- Five pinned Apache SDKs checked 106 Produce request/response pairs in each
  direction across v3–v13 and 280 selected ListOffsets pairs across v1–v11.
  Each peer covered its shared versions. The offline corpora passed in the
  checkout and extracted crate.
  [Produce](https://github.com/mingley/partitionline/blob/774df94f41906d8b95137e050dbbe17fbf3fa3db/docs/evidence/conformance/q-conf-producewire/all-supported-versions-20261119.md) ·
  [ListOffsets](https://github.com/mingley/partitionline/blob/cb5bbece36d085de82d1ea856889a662c4aafe63/docs/evidence/conformance/q-conf-listoffsetswire/README.md)
- Producer grouping keeps accepted records across cancellation. Mixed-topic
  reservation yields after at most 8,192 partition visits. Its paired wide
  grouping median improved 3.51% and its one-record sample median rose 0.94 ns.
  [Reservation checks](https://github.com/mingley/partitionline/blob/72ffaeb7b484abe272ba512ef4b396c9c315a986/docs/evidence/client/producer-group-reservation-20261119/slot-replacement.md)

- The producer sizes each batch and computes its maximum timestamp in
  one pass. In 14 paired encoding workloads, request bytes matched.
  Throughput rose 3.33–5.10% for one uncompressed record and 4.50% for
  the 128-partition LZ4 workload. One-record gzip fell 0.09%.
  [Timing](https://github.com/mingley/partitionline/actions/runs/44639969911) · [Wire and allocation checks](https://github.com/mingley/partitionline/actions/runs/44642069000)

- Four pinned Apache SDKs matched three new Metadata v13 body pairs
  with broker, topic ID, leader and ISR fields. Both Rust feature
  profiles passed in the checkout and extracted crate. Kafka 3.9.1
  declares support through v12. [Metadata checks](https://github.com/mingley/partitionline/actions/runs/44648227549)

## Broker

- On 16 December the [original RF1 readback](https://github.com/mingley/partitionline/blob/17d40c6827f60af15d4f97d305b10c032b66ff87/docs/evidence/perf/fetch-framing-20261216/README.md)
  measured 1,053,662 verified records/s versus 507,927 for Kafka 4.4.0.
  The interval against earlier Rust included a tie. First-scan latency and
  aggregate p99 regressed on this host. The 69× goal remains open.

- The ordinary RF1 listener now answers DescribeCluster v0–2. Rust and
  four Java versions exercised v2. The [support matrix](support.md#what-the-standalone-broker-accepts)
  lists all eight advertised keys and the coordinator and authentication gaps.
- Raft catch-up checks the wire limit before copying an entry. In the
  two-record regression, a draining backlog retained four vector slots
  throughout, down from a peak of 16. This measures memory retained by a
  single request. It gives no replication throughput or durability guarantee.

- At `68eb0310`, RF1 read each of six stopped histories in nine physical
  journal reads per short Fetch, down from 18. On the original verified
  readback clock it reached 1,125,069 records/s over 18 histories. The
  preceding broker reached 1,058,561 and Apache 4.4.0 reached 548,375.
  The measured 11.76× gain over the original pin leaves another 5.87×
  to the goal. A native librdkafka trace linked one long poll to its
  one-second local queue backoff. Apache retained median throughput leads
  on three primary 1 MiB cells.
  [Broker comparison, adverse tails, wire versions and raw data](https://github.com/mingley/partitionline/blob/3e209646486ed542a5734caf332db1054331c948/docs/evidence/perf/rf1-window-reads-20261204/README.md)

- The original 4,500-record readback reached 1,221,761 records/s on RF1
  and 636,263 on Apache 4.4.0, with six fresh histories per process. RF1
  reached 12.78× its 95,632 baseline. The next 5.40× is still required
  to reach 6,598,608. A fixed native reader separately measured 2,408,528
  and 1,243,908 records/s. [Readback settings, raw data and tails](https://github.com/mingley/partitionline/blob/93ed934b8bcd63b4c580763c5671abd8c36704b0/docs/evidence/perf/poll-window-20261204/README.md#broker-readback)

- The packaged RF1 operator reopened a 311,296-record store and served its
  first verified Fetch in 28.95 ms at the median, down from 104.65 ms.
  After a separate forced exit following two further acknowledgements,
  Java verified all 311,298 offsets and values. The original fresh scan
  reached 1,018,091 records/s versus 448,013 on Apache 4.4.0. At 1 MiB
  all four warm application-throughput intervals included a tie.
  [Recovery checks, client settings, tails and remaining 69× targets](https://github.com/mingley/partitionline/blob/3a6e4f9bbdcdb56e0bea1a7787c3d75c4160e0c1/docs/evidence/perf/rf1-catchup-20261204/README.md)

- In an earlier set of six fresh Java-written histories on each server, RF1 read back
  1,097,984 verified records/s and Apache 4.4.0 read back 494,681. The
  paired rate ratio was 2.22× (95% interval 1.67–4.42×). The original
  external reader took 1.610 ms to return and verify 4,500 already-queued
  records. The full scan's 69× target allows 0.682 ms.
  [Fresh comparisons, raw evidence and remaining broker goal](https://github.com/mingley/partitionline/blob/05dcdcbbc335b07bb502e1351e7dd091e6cf8c29/docs/evidence/perf/rf1-reader-queue-20261204/README.md)

- With only one partition journal missing on `e5f31225`, librdkafka 2.16.0
  received offset 0 for a replacement value. The revised operator refused
  that copy, then returned the original value at offset 0 and acknowledged
  the next write at offset 1 after restoration. The process regression also
  covers an abrupt exit immediately after acknowledgment, legacy registration
  and an interrupted identity upgrade. The offline snapshot checksum detects
  a stale journal with the correct topic ID and a missing journal/marker pair.
  [Backup, verification and rollback](broker-operations.md#back-up-and-verify-a-stopped-kafka-server)

- With an intact catalog but a missing partition directory, the previous
  server acknowledged a different value at a previously used offset.
  Startup now refuses this layout and also refuses partition files without
  a catalog. A process-level test restores the stopped copy, fetches the
  original record and appends at the next offset. The public listener's
  advertised APIs and the current Apache baseline are in the [support matrix](support.md#what-the-standalone-broker-accepts).
  [Recovery change](https://github.com/mingley/partitionline/commit/dbe876365c21185a846216787dcb663f58998e42)
- At `e63b8829`, locked default and all-feature installations from the broker
  archive refused the incomplete restore. After restoring the directory,
  librdkafka 2.16.0 read the original value at offset zero and received
  offset one for the next Produce on both installed binaries.
  [Tested source](https://github.com/mingley/partitionline/commit/e63b882975a5331daad1daedcd301e64b63c1edb) · [Operator steps](broker-operations.md)

- The RF1 broker can pace Produce on an opt-in plaintext listener. Client
  labels share bounded buckets across connections. Stable Rust passed 826
  default and 974 all-feature tests, with four ignored per profile. The
  Apache Kafka 4.3.1 comparison checked v3/v6 wire ordering and pacing.
  [Quota checks](https://github.com/mingley/partitionline/blob/007ed3e50161a4c790205be5297941f473436e7a/docs/evidence/broker/plaintext-produce-pacing-20261119/README.md)
- Reusable journal sync workers raised median throughput 25.79–31.49% in
  three local multi-partition workloads. The single-partition result was
  inconclusive. The later pacing-disabled probe had median changes from
  −2.72% to +1.10%, and each observed paired range included zero.
  [Sync measurements](https://github.com/mingley/partitionline/blob/8977c6b986d5077c5886be75c6cc13fe99cdec5b/docs/evidence/broker/reusable-sync-20261119/README.md) ·
  [Pacing controls](https://github.com/mingley/partitionline/blob/007ed3e50161a4c790205be5297941f473436e7a/docs/evidence/broker/plaintext-produce-pacing-20261119/README.md)

- The broker crate archive passed locked release installation in both
  feature profiles. The installed operator verified byte-identical admin
  journal backup and restore and preserved the journal on a downgrade.
  [Archive checks](https://github.com/mingley/partitionline/actions/runs/44647817744)

## Schema Registry

Both Redpanda 26.2.2 lanes passed HTTP cache and verified HTTPS lookup
checks. The all-feature lane resolved an Avro schema and named reference
over HTTPS, produced with `acks=all`, and fetched and decoded the exact
frame through a plaintext Kafka listener.
[Live Registry and Kafka](https://github.com/mingley/partitionline/blob/d5d9ff7065560cb8cab2f14d1b9b18190b3d6209/docs/evidence/schema/registry-avro-roundtrip-20261119/README.md)

Both profiles also passed authenticated lookup using HTTP Basic over
HTTPS. The companion archive passed 112 default, 20 no-default and 153
all-feature checks, including doctests. The two live tests in that
archive run were ignored and ran in the separate live workflow.
[Basic auth](https://github.com/mingley/partitionline/actions/runs/44640038645) · [Companion package](https://github.com/mingley/partitionline/actions/runs/44640185362)

The first JSON parser trial cut the 64 MiB parse median from 111 to 71 ms.
Its Avro 8,192-field median rose 27.14%, and peak RSS rose 28.96% at 8 MiB.
The ownership-only trial cut the 64 MiB median from 115 to 84 ms
and raised the 1 and 8 MiB parse times by 22–23%. Both trials stayed
isolated. [Combined trial](https://github.com/mingley/partitionline/actions/runs/44647583240) ·
[Ownership-only trial](https://github.com/mingley/partitionline/actions/runs/44648404945)

## Validation

On the earlier main commit, `bbc087a0`, 26 client CI jobs passed, including
the three pinned Apache profiles, package, rehearsal, macOS, resource soak
and the codec instruction gate. Native Windows failed during the interval
auto-commit case. The optional conformance-live job was skipped. The earlier
LZ4 instruction miss and resource/schema failures remain in the historical
run. Only checks on the exact candidate qualify a release.
[Main CI](https://github.com/mingley/partitionline/actions/runs/44678700295) · [Earlier CI](https://github.com/mingley/partitionline/actions/runs/44649838144)

Three fixed-load Linux repetitions per client/server pairing measured producer
acknowledgment tails and direct-consumer throughput. All nine repeated scans
completed and passed independent Java readback. An earlier RF1 pilot scan
timed out after 21,945 of 30,000 records. The p99 ranking changed between
repetitions. The performance qualification suite remains on hold.
[Results, settings and raw samples](https://github.com/mingley/partitionline/blob/985529e72bcbb8996f1667979f77989247682bd1/docs/evidence/perf/rf1-client-broker-20261203/README.md)

Eight runs holding the Apache 4.4.0 Java producer fixed across the two brokers
verified 36,000 distinct values and offsets with librdkafka. Median per-run
Produce p99 was 1,156 ms for Apache and 654.5 ms for RF1. Median readback
throughput was 488,934 and 95,632 records/s respectively. The measurement
covers local plaintext RF1 at one offered load.
[Java tool output, settings and readback](https://github.com/mingley/partitionline/blob/e1f4177e34159f299a2697d8afc3c1f27d9bec35/docs/evidence/perf/fixed-java-rf1-20261203/README.md)

At `ac90a1b9`, the packaged RF1 operator coalesces checked journal reads and
sends bounded, larger TCP writes. The original fixed-Java comparison now
measured 1,155,494 verified records/s on RF1 versus 632,033 on Apache.
The four-partition 1 MiB-page comparison remained tied. A stopped-broker
control timed consumer delivery and payload verification at 2,920,360 records/s.
The engineering target for the original scan remains 6,598,608 records/s.
[Per-cell results, confidence intervals and controls](https://github.com/mingley/partitionline/blob/a6fad0d7825fbd9fb0c7dad94d614baae251cae3/docs/evidence/perf/rf1-fetch-readback-20261203/README.md)

With standalone release build `e1f5db14`, six rounds of fresh Java-written
readback measured 1,190,378 records/s for RF1, 1,207,950 for its predecessor
and 612,295 for Apache 4.4.0. The current result is 12.45× the original RF1
baseline. At 1 MiB with single-record batches, the fixed Rust reader still
read faster from Apache (2,057,558 versus 1,812,292). The fixed-reader and
wire matrix verified 6,480/6,480 scans. A 10,800-scan RF1 tail repeat gave
five higher candidate p99 estimates, each with an interval spanning a tie.
[Full matrix, tail repeat and archive verification](https://github.com/mingley/partitionline/blob/4a0468a042e678f885d868b085f8774ba00df82a/docs/evidence/perf/rf1-release-profile-20261204/README.md)

The journal readback change at `ec3b0a04` measured 1,121,588 records/s on the
original fresh clock, versus 1,080,841 on the preceding RF1 build and
516,383 on Apache. In the 18-cell fixed-reader study, the largest prior
application deficit closed to a statistical tie. The Rust reader reached
2,001,656 on single-record 1 MiB pages versus 1,976,795 on Apache. Raw Fetch
v6 reached 8,960,645 versus 7,643,195 on its RPC clock. See the independent
five-client comparison, repeated p99 values and seven RF1 API ranges.
[Verified journal readback and remaining gaps](https://github.com/mingley/partitionline/blob/38afbc3b0181fdb18415998cf3119eae3ae06ca6/docs/evidence/perf/rf1-journal-readback-20261204/README.md)

The producer queue selection test preserves four million records and its 80 ms
timer. Six opt-level 1 runs took 4.6–7.6 ms to split the queue. Synchronous
cleanup of the returned records on the worker took 82–346 ms and delayed the
sibling timer. The release regression now keeps the returned queue alive.
[Client scheduling measurements and reproduction](https://github.com/mingley/partitionline/blob/5ef98543e66c9f8aa405c84630cfb6b385f97c4c/docs/evidence/client/producer-queue-split-20261203/README.md)

## Release gates

**Client 0.2.2 is on hold.** On `9c5262d0` the [client run](https://github.com/mingley/partitionline/actions/runs/49325683674)
failed a macOS SASL socket assertion and a Linux dependency fetch for the
Java zstd tests. A separate [broker run](https://github.com/mingley/partitionline/actions/runs/49325683762/job/151780748220)
timed out during observer addition. A local five-peer run also returned
`NotLeader` before the first observer fixture write. Waiting for a common
committed startup barrier on the initial voters made that single-CPU
replay pass. The test now verifies the term, index and full voter set
after admission. Neither change alters election behavior.

On Linux the initial client run under concurrent builds exceeded the
80 ms limit in SCRAM decode, reassignment flattening and partition-info
copying. The overlapping integration run missed parallel leader dialing
and Fetch throttling assertions. Each case passed three focused replays.
An all-feature broker repeat also recorded 90.5 ms against 80 ms in
the transport handler deadline test. Keep the budgets intact and rerun
the full candidate on native hosts.
[Release checks](RELEASE.md)

On `be29160d` the [Apache Kafka 4.1.2 check](https://github.com/mingley/partitionline/actions/runs/48870543516/job/150285517148)
passed. In the [all-feature broker run](https://github.com/mingley/partitionline/actions/runs/48870543004/job/150285513749),
node 2 rejected the first proposal after node 1 took leadership. The test
now waits for a common committed election barrier on all initial voters
before sending that proposal once. With forced turnover, three- and
five-node local histories reproduced the rejection before the change and
passed afterward. This changes test coordination only.

At `f2d1335a` the [broker checks](https://github.com/mingley/partitionline/actions/runs/48864368535)
and [producer diagnostic](https://github.com/mingley/partitionline/actions/runs/48864368553)
passed. The latter uses a null broker. The allocation swap remains experimental.
Three [client CI](https://github.com/mingley/partitionline/actions/runs/48864368534)
jobs failed.

- [Windows](https://github.com/mingley/partitionline/actions/runs/48864368534/job/150263517196) selected OpenSSL 3.6.5 in PowerShell and failed its next version check in Git Bash. The updated driver selects OpenSSL 3 for each phase. Native verification remains open.
- [Apache 4.1.2](https://github.com/mingley/partitionline/actions/runs/48864368534/job/150263517524) stopped during prerequisites. Its exact cause remains unconfirmed. The driver now identifies image-pull failures separately. The 4.2.1 and 4.3.1 cells passed.
- [macOS ARM64](https://github.com/mingley/partitionline/actions/runs/48864368534/job/150263517605) passed 2,358 of 2,359 library tests. Decoding a million altered share offsets held the caller for 100.43 ms against the unchanged 80 ms limit. Separate decoder work, timer wakeup and cancellation cleanup on that platform.

The updated [RF1 operator](broker-operations.md#capacity) and Raft test
changes passed 837 default and 985 all-feature broker tests on Linux, with
four ignored in each profile. A forced election verified the checkpoint after
an extra barrier. A separate five-node timeout during a second partition
remains open. See the [release guide](RELEASE.md) for 0.2.2 requirements.

On Linux, the framing fix at `7b4f00a3` passed 69 transport tests and
192 Fetch, network deadline and TLS integration tests. One live
Fetch-session case requires an external fixture. The full default library
run passed 2,344 tests and missed four caller-responsiveness deadlines in
Admin reassignment results, Admin deleted-record indexing, consumer pending
runs and group topic IDs. Each passed in isolation on the candidate and the
preceding main revision. Keep the full-suite result visible when qualifying
the patch.

Open work includes broker replication, authenticated quotas and quota
administration, live bearer tokens and credential rotation, 24-hour fault qualification
and seven-day continuity. All 12 required client peer cases are still
`not_run`. Performance leadership requires matched x86_64 comparisons
and independent record checks in a separate reproduction.
[Work plan](https://github.com/mingley/partitionline/blob/7cff622cf0880d6f31ee01dd55c339b818cf41af/docs/plan/next-work.md) · [Benchmark contract](benchmark-contract.md)

Earlier desktop CI failures and resource evidence are in the
[previous status](https://github.com/mingley/partitionline/blob/b6d6d44ead84a6aacc183b570a26100f751ef77a/docs/STATUS.md).
