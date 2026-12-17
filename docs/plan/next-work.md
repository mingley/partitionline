# Next work

Updated 17 December 2026. Use the latest stable Rust. The
[task registry](tasks.json) tracks status, dependencies and acceptance checks.
The [status page](../STATUS.md) records the source tested by each run.

The goal is the world's fastest fully featured, production-ready Kafka
client **and** broker. Each must beat the fastest applicable peer by
**at least 2× in every workload**. Track both products independently.
The published client is 0.2.0. The `v0.2.2` tag points to `df7b4892`.
Publication remains [on hold](../RELEASE.md).

## The 2× competitive goal

Require at least twice the verified throughput at equal latency budgets
and at most half the latency at equal offered load. Check the confidence
bounds for each peer, workload and percentile. A missing feature, a tie or
a regression keeps the goal open. See the [measurement plan](performance-leadership.md#measuring-the-competitive-margin).

Run `python3 -B scripts/benchmark-goal.py` from the repository root for
[the short-record study’s 16 client and 16 broker comparisons](../evidence/perf/short-records-20261216/README.md).
The December 16 Rust reader cleared the 2× **serial rate** lower bound
against Java and librdkafka in two cells. RF1 cleared none against Apache.
The separate 10 scans/s test missed the 2× median target against librdkafka
and the p99 lower bound against Java. No matched-latency throughput curve
is available. Use `--study original` for the earlier 4,500-record broker
readback and December 4 consumer comparisons. Keep the 69× historical
readback goal separate.

A [second study of 32,768-record scans](../evidence/perf/consumer-deltas-20261216/README.md)
holds each broker and reader fixed in turn. It reports total records
divided by summed scan time per workload. Keep those rates separate
from the medians above. The new reader cleared both individual 2× lower
bounds for all eight 64-record batch cases and none of the eight
16,384-record batch cases. RF1 cleared none of 16 fixed external reader
comparisons. Verify the raw results offline with
`bash docs/evidence/perf/consumer-deltas-20261216/replay.sh verify`.

## TODOs before release

- [ ] Investigate `consumer::tests::prepending_many_pending_runs_does_not_hold_the_caller`.
  It failed during the interrupted Linux `cargo test --locked --offline --lib`
  run on 17 December. The elapsed time and cause remain unknown. Run
  `cargo test --locked --lib prepending_many_pending_runs -- --nocapture`,
  retain the 80 ms limit, then finish the full client suite.
- [ ] Check hosted client and broker results on the exact candidate.
  Verify the codec budgets and investigate any Raft deadline or leadership
  failures with the [wire checks](../evidence/broker/raft-delayed-append-20261217/README.md).
  Keep publication on hold.
- [ ] Repeat the [parallel lookup study](../evidence/perf/consumer-leader-lookups-20261216/parallel/README.md)
  against real peers. Investigate the 1,024-key p99 regression and report
  client and broker results separately.

## Start here on 17 December

The [support matrix](../support.md#what-the-standalone-broker-accepts)
compares the client and ordinary RF1 listener with Apache Kafka 4.3.1 and
4.4.0. [Client methods](../gaps.md) and [broker version registry](../../tests/conformance/broker/implemented-api-versions.json)
cover different products. A client method or a standalone broker module
does not establish server support. The
[qualification matrix](../../tests/conformance/broker/compatibility.json)
still marks 456 of 468 cells blocking across the three pinned releases.
This includes unrun checks. Focused live probes do not qualify the entire
profile. Recompute it with `python3 -B scripts/check-broker-compatibility.py`.

| Priority | Implemented and checked | Next evidence needed |
| --- | --- | --- |
| P0 · Release hold | At `c37018d1`, [client CI](https://github.com/mingley/partitionline/actions/runs/49930141458/job/153891465874) counted 19 allocations against 15. The local codec checks now run in a separate process with unchanged budgets. [Broker CI](https://github.com/mingley/partitionline/actions/runs/49930141529/job/153891243095) reported Deadline and NotLeader. [Release-plz](https://github.com/mingley/partitionline/actions/runs/49930141490/job/153891242833) still found the existing `v0.2.2` tag ahead of crates.io 0.2.0. | Keep 0.2.2 on hold. Require all checks on the exact candidate. Track [previous observer](https://github.com/mingley/partitionline/actions/runs/49914138795/job/153835124761), [leader](https://github.com/mingley/partitionline/actions/runs/49859933852/job/153641708726), image and [fixture download](https://github.com/mingley/partitionline/actions/runs/49920559579/job/153858012636) failures. |
| P0 · Raft delayed reply | The [three- and five-voter captures](../evidence/broker/raft-delayed-append-20261217/README.md) showed that passing restart tests could delay heartbeats. The proxy now holds the data acknowledgement for the matching RPC, term and index. Both broker configurations passed locally. | Check hosted timing and leadership changes. A local test correction cannot explain the earlier election or establish production recovery. |
| P0 · Consumer group poll | A Linux poll exceeded the 450 ms limit at 522 ms. A separate trace showed the old check could pass without a commit. The client now checks the interval once. The [regression test](../../tests/consumer_fetch_semantics.rs) requires the commit and leader handshake to overlap within the original limit. | Confirm on hosted runners. The original miss lacked a wire trace, so its cause remains open. |
| P0 · Raft observer recovery | [The fixture](../../partitionline-broker/tests/common/raft_runtime.rs) now selects the current committed leader again after checking the first write on every voter. It submits each write once. Local Linux passed all 14 runtime tests and five all-feature observer checks. | Verify three and five peers on hosted runners. Capture owner-side timing before diagnosing election churn. The sampled files cannot tell whether the rejected proposal reached storage. Preserve [the ambiguity rule](../evidence/broker/raft-stale-selection-20261103/DESIGN.md) and exact payload checks. |
| P0 · Responsiveness | [macOS at a64a2202](https://github.com/mingley/partitionline/actions/runs/49901568027/job/153790037993) took 93.05 ms collecting missing topics against 80 ms. On Linux [two separate tests](../evidence/perf/short-records-20261216/README.md#reproduce-locally) exceeded 450 ms for group poll and bootstrap reuse. Both passed ten isolated repeats and the selected suites together. A separate Linux topic invalidation check hit 115.97 ms against 80 ms during other builds, then passed alone and in the 32-test selection. | Separate poll, timer wake, scheduling and cleanup costs on both platforms. Preserve thresholds and recheck [earlier misses](../evidence/perf/admin-list-transactions-20261216/README.md#shutdown-follow-up). |
| P1 · Parallel leader lookups | [Two-leader consumer results](../evidence/perf/consumer-leader-lookups-20261216/parallel/README.md) show four fewer allocations and 641 fewer requested bytes on warm calls. Tasks queued past the deadline send no request. | The 1,024-key serial p99 rose from 1.09 to 1.39 ms on one placement. Measure matched load and throughput on real brokers against Java, librdkafka and other leading clients. |
| P1 · Large offset calls | [Consumer paging after a lost reply](../evidence/perf/consumer-leader-lookups-20261216/retry/README.md) recovered 4,096 keys at the default 1,024 cap in both RF1 modes. Both modes checked beginning, end and timestamp offsets across 2,049 partitions with five populated. Warm 1,024-key medians fell 7–9% in the serial check. P99 rose on both placements. At [200 new consumers/s](../evidence/perf/consumer-leader-lookups-20261216/retry/README.md#fixed-arrival-schedule), every scheduled command missed its 5 ms interval. | Isolate startup, preload and close time with a fixed client lifetime. Compare Java and librdkafka at sustainable rates. Test multiple leaders, smaller caps, wakeup between pages and transactional isolation across restart. |
| P1 · RF1 Fetch deadlines | [A 31 s empty Fetch](../evidence/perf/rf1-fetch-pages-20261216/README.md#long-polls-on-operator-serve) now got a reply and reused the socket at 29 s. Apache waited 31 s. The handler deadline remains 30 s. | Exercise occupied permits, slow final reads, release during shutdown and append wakeups near the cutoff. Retain cancellation coverage for embedded routers. |
| P1 · Client transaction listings | [Admin on Apache 4.4](../evidence/perf/admin-list-transactions-20261216/README.md) now uses two sockets instead of five in an authenticated retry case. A separate shutdown change cut median close from about 4.25 to 2.17 ms. At 500 requests/s the final scheduled median advantage over Java was 1.34–1.39×. | Java closed in 0.60–0.61 ms after serial calls. Investigate the CPU 0 scheduled median regression and CPU 4 p99. Add sustained, nonempty listings, remote brokers and other clients. |
| P1 · Topic creation | [CreateTopics v2–4](../evidence/perf/rf1-create-topics-20261216/README.md) matched 36 Apache 4.4.0 size-limit exchanges. After a [failed validation](../evidence/perf/rf1-create-topics-20261216/README.md#when-one-topic-fails-validation), a valid sibling can now use the same normalized name. Three Admin calls and nine wire cases matched Apache’s codes. | Retry error text still omits topic names. Check two valid colliding names against pinned releases, authorization filtering, config overrides and flexible v5–7 before expanding the advertised range. |
| P1 · RF1 mixed Fetch | [Java split blocks](../evidence/perf/rf1-split-fetch-20261216/README.md) now preserve key order, wait behavior and the first nonempty batch on RF1. All 72 v4–6 cases matched Apache 4.4.0 by key. [Mixed long polls](../evidence/perf/rf1-fetch-poll-20261216/README.md) retain initial missing-key errors. | Check true duplicates and the aborted-array encoding on error 1 against live pinned Kafka releases. Test cancellation and concurrent leader changes under load. |
| P1 · RF1 read rate | With [external readers held fixed](../evidence/perf/short-records-20261216/README.md#broker-comparisons), RF1 ranged from 0.77× to 1.80× Apache. A [separate native replay](../evidence/perf/rf1-fetch-pages-20261216/native/README.md) saw Fetch v6 on RF1 and v16 on Apache. Apache/RF1 median scan time was 1.18–1.25×. RF1 had the slower maximum on both cap 8,192 runs. The [page cache trial](../evidence/perf/rf1-fetch-pages-20261216/README.md) and static dispatch had no clear gain. [Larger direct journal reads](../evidence/perf/consumer-deltas-20261216/journal/README.md) reduced Linux read calls from six to four per 32,768-record scan. Rates varied and the Java maximum rose on one placement. Keep existing reads. | Isolate the 12–13 ms between responses and subsequent requests on RF1. Trace reader scheduling and parsing on independent hosts. Measure latency at matched load and throughput under a common tail budget. |
| P1 · Paused consumers | [The buffer tests](../../tests/fetch_buffer_budget.rs) cover a short-record overrun, an interrupted poll, same-offset seek and exact delivery after resume. With 16 blocked polls per scan the [checked batch size](../evidence/perf/consumer-paused-20261216/README.md) cut 32,768-record fixture time from about 28 to 10 ms versus corrected Rust. | Ordinary drain p99 rose in both runs on both CPUs. Identical binaries also disagreed. Repeat on dedicated hosts under fixed load with real brokers, other clients, multiple paused partitions and compressed batches. |
| P1 · Large consumer batches | [Three-byte offset deltas](../evidence/perf/consumer-deltas-20261216/README.md#client-results) keep eligible batches on the short-record path at offset delta 8,192. Against previous Rust, verified serial rates rose 1.41–2.26× across eight large-batch cases. The [50 scans/s fixture](../evidence/perf/consumer-deltas-20261216/README.md#scheduled-latency) improved median completion on both CPUs. | Investigate the repeated [small-batch slowdown](../evidence/perf/consumer-deltas-20261216/README.md#small-batch-controls) for committed reads at cap 256. Identical binaries had divergent p99s. Run on dedicated hosts with matched latency budgets, additional peers, compression and keys. |
| P1 · Client poll cost | [Guarded short-record decoding](../evidence/perf/short-records-20261216/README.md#client-comparisons) improved median first delivery on committed 64-record batches at cap 256 on both servers. Full-scan gains were mixed and eight p99s rose. [Small-table reuse](../evidence/perf/rf1-fetch-poll-20261216/client/README.md) covers cap one. | At cap 8,192 on Apache, separate setup and close from delivery on a reused consumer. Sweep offered load and include other clients, keyed records, compressed batches and a common p99 budget. |
| P1 · Producer shutdown | [Cancellation and Java readback](../evidence/perf/cold-producer-20261216/close/README.md) cover control tasks, three active sockets plus metadata, and ordinary commit and abort visibility. Cached Java peers verified 39 InitProducerId pairs per feature profile. | Check shutdown during a full queue drain, reconnects and authentication renewal. Verify cancellation before and after each shutdown phase. Repeat transaction readback after an RF3 leader change. |
| P1 · Client first send | [Concurrent cold sends](../evidence/perf/cold-producer-20261216/README.md) share one topic lookup. At 32 sends the median time through the last acknowledgement fell 80.5% and 70.7% on two placements. Java verified 17,712 records. | Per-record p99 exceeded Java's on both placements at 32 sends. Separate launch delays, metadata, batching and acknowledgements. Check warm and cold producers against Java, librdkafka and other peers under a common tail budget. |
| P1 · ListOffsets interoperability | [RF1 Kafka mode](../evidence/perf/rf1-list-offsets-20261216/README.md) matches Apache 4.4.0 on 70 selected v1–3 Java cases. Default `legacy` retains 55 intentional differences. Current Admin returns `[0, 6, 0]` on all listeners. Published 0.2.0 gets error 42 on Kafka mode and Apache when requesting both bounds. | Ship the split-capable client only after release gates clear. Test older clients and pinned Docker histories before reconsidering the default. Measure warm and cold offsets with multiple valid keys, independent load generation and a common latency budget. |
| P1 · Client ListOffsets | [Admin and Consumer response checks](../evidence/perf/rf1-list-offsets-20261216/client/README.md) reject duplicate requested results without a queue per partition. At 1,024 keys on RF1, median time fell 7–8% for Admin and 16–18% for Consumer. Consumer p99 was higher on both placements in the first run and lower in the repeat. | Trace scheduling and RPC time separately at fixed offered load, including cancellation and mixed leaders. Compare Java, native librdkafka and leading alternative clients on the same server. |
| P1 · Broker discovery | [RF1 ApiVersions v5](../evidence/perf/rf1-discovery-20261216/README.md) checks the cluster and node IDs on `operator serve`. Java 4.4 used six negotiation requests instead of twelve across six connections. | Profile startup tails. At 400 calls/s p99 was 17.4 and 57.4 ms on different placements. Keep the embedded v4 fixtures separate and test stale endpoints with authentication. |
| P1 · Broker Metadata | [An experimental RF1 shortcut](../evidence/perf/rf1-empty-metadata-20261216/README.md) reduced the median for an explicit empty topic array. It did not ship. | Avoid parsing headers twice. Check catalog failure and ordering with queued writes. Repeat named and all-topic controls with independent CPUs before reconsidering the change. |
| P1 · Client groups and discovery | [Classic JoinGroup](../evidence/perf/rf1-discovery-20261216/README.md#rust-client-on-a-cold-apache-coordinator) recovered on three cold Apache coordinators. [Subscription reuse](../evidence/perf/join-subscription-reuse-20261216/README.md) preserves the wire bodies. [Previous discovery and assignment checks](../evidence/client/discovery-assignor-20261216/README.md) cover DescribeCluster v0–2 and `group.remote.assignor`. | Rust still sends ApiVersions v4. Implement v5 and safe rebootstrap after error 129. Exercise mixed-member assignment, failover during joins and auth renewal. Benchmark group latency against Java, librdkafka and other current clients. |
| P1 · Readback and latency | The [original scan](../evidence/perf/fetch-framing-20261216/README.md) reached 1,053,662 records/s, 2.07× Apache on this host. The comparison to preceding Rust included a tie. [Client framing](../evidence/perf/fetch-framing-20261216/client/README.md) improved single-record scan medians by 1.08–1.12×. | Prioritize first-read latency. Overall broker p99 rose from 9.88 to 13.68 ms. Repeat on dedicated hosts and investigate uncommitted 256-record polls. Keep the clocks for wire, client and full readback separate. |
| P1 · Client Admin | [Multi-group OffsetFetch v10](../evidence/perf/admin-offset-batch-20261216/README.md) now reuses authenticated connections. Serial throughput rose 4.41–4.57× over the prior client. | Reproduce the scheduled p99 stalls. The two placements disagree about which client has the lower p99. |
| P1 · Broker Fetch | [RF1 Fetch v6](../evidence/perf/rf1-fetch-connection-20261216/README.md) kept all checks and improved paired warm medians by 4–7% over prior Rust. | Repeat first reads with a fixed external reader. On the second placement 1 MiB p99 rose from 3.09 to 3.19 ms. |
| P1 · Production server | RF1 synchronizes ordinary writes locally. Raft catch-up now honors wire and memory limits before copying. Replication and observer tests run separately from RF1. | Recover acknowledged data after leader loss and restart with RF3 and minimum ISR 2. Verify high watermarks, offset ownership, group failover, fencing, atomic commit and abort visibility. Exercise authenticated listeners, quotas and lag and recovery metrics under fault and soak. |

The [release guide](../RELEASE.md) keeps the server unpublished and the
client candidate on hold. For the next client update, validate the exact
archive with default, tracing, zstd and all features. Require native checks
and the pinned Apache profiles. Keep changes to dependencies in their own
reviews. The checks on [#128](https://github.com/mingley/partitionline/pull/128),
[#129](https://github.com/mingley/partitionline/pull/129) and
[#130](https://github.com/mingley/partitionline/pull/130) still have failures.

## The 69× performance goal

Increase verified throughput to 69× each pinned Partitionline baseline.
Track this historical improvement separately from the 2× margin over
current competitors. Neither target substitutes for the other.

The first target is the complete 4,500-record RF1 scan that measured 95,632
records/s. Reaching 69× requires **6,598,608 verified records/s**, or 0.682 ms
from assignment through the last byte and offset check for that history. The
historical Apache median was 488,934 records/s. Track the contemporary Apache
ratio independently each time the comparison runs.
[Original inputs and trials](../evidence/perf/fixed-java-rf1-20261203/README.md)

The latest readback reached 11.02× the historical baseline. The remaining
factor is 6.26×. Use the preceding-revision control from the same run for
a code delta. Keep the earlier package measurement separate.

### Classic sticky assignment and earlier RF1 readback

The 0.2.2 client at `955f695f` fixes a Kafka compatibility defect. With
four A and four B partitions, a Rust member subscribed to A+B and a Java
member subscribed to A can now converge at 4/4. Preceding Rust settled at
6/2 in all 16 direct replays. The candidate and Kafka 4.4.0 Java both
settled at 4/4 in all 16. Cooperative moves wait for the previous owner to
revoke. The real two-member checks cover both member arrival orders,
committed resume offsets and planned coordinator movement with two in-sync
replicas on Apache. The standalone RF1 operator still lacks group coordination.
[Membership, offset transfer and actual API versions](../evidence/perf/sticky-balance-20261205/README.md#live-ownership-and-coordinator-movement)

| What ran | Earlier evidence | Next acceptance check |
| --- | --- | --- |
| Client group leader, 8,192 partitions | The candidate led Java on median assignment throughput in 5/5 shapes. The narrowest lead was 1.41× on cold eight-topic assignment. The widest was 5.02× with restricted topic eligibility. Java still had a lower singleton maximum. | Profile the cold placement and owned topic-name copies, then repeat allocation, p99 and maximum on independent hardware. Exercise large overlapping subscriptions, static members, abrupt coordinator loss and authenticated groups with concurrent producers. |
| Broker readback, same external writer and verifier | Across 54 scans the packaged RF1 operator reached 1,265,277 records/s, Apache 655,849 and a second process of the identical RF1 binary 1,237,146. [Raw measurements and replay](../evidence/perf/rf1-release-readback-20261207/README.md) | That run was 5.22× short of 6,598,608 records/s. Repeat the original clock with the external reader on a second host. Extend fixed-reader and batch-size coverage. |
| Next crate milestone | At `f90a1737` [client CI](https://github.com/mingley/partitionline/actions/runs/48874509224) passed, including native Windows, macOS, Cargo Deny and Apache 4.1.2, 4.2.1 and 4.3.1. Two five-node [broker histories](https://github.com/mingley/partitionline/actions/runs/48874509148/job/150299547966) failed. | Keep 0.2.2 on hold. Resolve both histories below and qualify the exact candidate before publishing. [Release checks](../RELEASE.md) |

**Producer retry latency.** The [immediate-flush adapter](../../tests/conformance/librdkafka/README.md#check-producer-retries-against-the-rf1-broker)
exposed a second 10-second linger after the first connection closed. A local
trace showed the batch ready to retry at 10.11 seconds and sent at 20.11.
The worker now uses the first retried record's original enqueue time.
On the same Linux RF1 process profile with the adapter lock held fixed,
two previous runs took 20.11 and 20.03 seconds. Two updated runs took
11.05 and 10.02 seconds. All four verified 100 offsets, keys and payloads
with librdkafka. These are individual pass/fail checks with one-second
polling. Measure retry latency distributions separately on Apache and RF1,
including idempotent sends, large batches and throttled traffic.

**RF1 storage and recovery.** The [operator](../broker-operations.md#capacity)
now exposes store count and per-journal index limits. Two existing journals
left room for only 62 new ones under the default budget. Running with
`--max-stores 130 --max-index-entries 64527` admitted all 128 new partitions.
On Linux, confluent-kafka 2.16.2 with librdkafka 2.16.0 acknowledged 32,768
records. After a forced exit, Apache Java 4.3.1 verified every new value and
offset with CRC checks and both watermarks. Both previous records survived.
At 1,024 stores and 8,192 entries per journal the same check covered 65,536
records on a fresh directory. The stopped checksums matched across each
read-only restart. Both runs used local debug binaries and manual assignment.
Throughput and tails still need matched trials on Apache and RF1.
[Original workload](../evidence/perf/consumer-drain-20261204/prepare_multipart.py) · [Process regression](../../partitionline-broker/tests/operator_server.rs)

**Five-node failures on `f90a1737`.** The three-node fault history passed.
Run both timing-sensitive histories serially with
`cargo test --locked --manifest-path partitionline-broker/Cargo.toml --test raft_runtime actual_five -- --test-threads=1 --nocapture`.

- After the partition, node 2 rejected the majority proposal with
  `NotLeader`. The diagnostic sampled node 0 as leader in term 5. Trace the
  surviving voters' terms between selection and submission. Preserve the
  single write and the existing election deadline.
- The observer checkpoint contained 41,469 bytes. Index 3 held a term 8
  election barrier where the fixture expected its second 40 KiB data
  proposal from term 2. Matching committed indexes across voters can miss
  that substitution. The fixture now checks the term, index, entry kind
  and payload on every initial voter after each commit wait. The new
  negative case rejects the term 8 barrier before checkpointing. Keep
  the image requirement above 64 KiB. A [local proposal position](../../partitionline-broker/src/raft/runtime.rs)
  alone cannot establish that a committed write was lost.

The 13 default-feature integration tests passed locally on Linux with
Rust 1.100.1. This strengthens the test only. Capture the election and
commit sequence on a failing run before changing replication behavior.

**Broker failover.** The [TCP histories](../../partitionline-broker/tests/common/raft_runtime.rs)
check leadership after process exit and restart. Forcing a change between
initial selection and the first proposal reproduced `NotLeader` with three
and five voters. Both histories passed after requiring all startup voters to
publish the same committed election barrier before the first write. The
proposal is still sent once. A forced election after two
writes reproduced a checkpoint at index 4 with the second write at index 3.
The updated test verifies the committed term and index, both 40 KiB values,
empty election barriers and the observer's checkpoint after restart. The
separate five-node timeout on a second partition remains open. Reproduce it
with the restarted peer elected first and trace quorum contact and commit
progress. The standalone RF1 operator remains single-node.

**Producer drain.** The [refreshed diagnostic](https://github.com/mingley/partitionline/actions/runs/48864368553/job/150263516165)
passed on the pinned `bc8f150c` client. Inspect the [raw trials and eligibility counts](https://github.com/mingley/partitionline/actions/runs/48864368553/artifacts/16564954801)
before deciding on the allocation swap. The experiment uses a validating null
broker. Verify delivery and p99 separately against real Kafka.
[Commands, source pins and failure logs](../evidence/perf/producer-full-drain-20261103/hosted/README.md)

The earlier sticky assignment candidate passed 2,358 of 2,359 no-default unit tests locally. Matching
two million producer acknowledgements exceeded the 80 ms caller budget in
the full run and once in eight isolated preceding-client runs. The candidate
passed all eight isolated producer checks and eight aborted-transaction Fetch
checks. Preserve the deadline and profile both paths on native CI.
[Source qualification and red dependency PR signals](../evidence/perf/sticky-balance-20261205/qualification.json)

[Per-input rates, independent broker control and replay commands](../evidence/perf/sticky-balance-20261205/README.md) · [Protocol/API and operations matrix](../support.md#what-the-standalone-broker-accepts) · [Release qualification](../RELEASE.md)

**Current Rust consumer candidate.** At `09daaa3c`, a capped, single-partition
consumer checks every batch CRC and validates the ordinary contiguous records
before delivering the first poll. On eligible multi-record pages it constructs
two polls of records at a time and retains the remaining frames. Pause, seek,
cancelled replay, byte limits and the last stable offset have regression tests.
Rust, Java and librdkafka also agreed on live open, aborted and committed
transaction visibility in the preceding Apache 4.4.0 study.
[Consumer resource contract](../resource-contract.md#consumer) · [Transaction receipts](../evidence/perf/stable-fetch-20261204/transaction-receipt.json)

On RF1 with 64 records per batch and an 8,192-record committed poll, throughput
rose from 6,974,641 to **10,977,142 records/s**. Java reached 4,958,213. Rust
first delivery fell from 16.82 to **3.01 ms**, with a 4.17 ms p99. The complete
262,144-record scan had a 39.05 ms p99. All 2,048 primary scans verified
each offset and value. Rust led Java on median throughput in 16/16 cells
and on median first delivery in 12/16. The uncommitted, 8,192-cap, single-record
Apache workload reached 105.41× its prospective published 0.2.0 pin and 31.19×
concurrent 0.2.0. Eight RF1 published pin series remain incomplete. An
independent 48-round repeat on batched RF1 with a cap of 256 gave 1.62×
preceding Rust (1.58–1.65). Identical candidate processes differed by 5% in
that cell. These results cover one Linux x86_64 host.
[Per-cell rates, tails, pins, rejected pilot and repeat](../evidence/perf/poll-window-20261204/README.md)

**Next client acceptance.** Java delivered the first 256 records sooner on
the single-record layout on both servers at both isolation levels. The first
implementation slowed whole scans on that layout, so it uses the preceding
decoder. Profile first delivery there, including batch framing and CRC, and
repeat on independent hardware. Keep both isolations, failed attempts, offset
and byte verification, first and complete p95/p99, and the 32-partition
pause/seek case. Exercise compression, group assignment, TLS/SASL and live
transactional throughput as separate workloads with their own pins.
[Primary raw data and controls](../evidence/perf/poll-window-20261204/summary.json) · [32-partition comparison](../evidence/perf/consumer-drain-20261204/README.md)

**Classic group joins.** At `61ef9753`, building the ordering index and
writing a large partition array permit other tasks to run in bounded steps.
The release first poll for two million owned partitions fell from 0.379 to
0.063 ms. Median complete encoding was 1.89× preceding Rust on one ordered
topic and 1.47× on descending ownership. Shuffled input was 0.986×
(0.973–0.998) and its p99 rose from 12.92 to 21.47 ms. The identical
candidate process reached 18.97 ms. Java had the lower one-topic p99.
Keep the seven prospective per-input pins and their 69× targets distinct
from record throughput. Next, measure per-partition topic clones and
per-assignor metadata copies before JoinGroup, profile shuffled ownership,
and repeat those tails on independent hosts. The mixed-member study above
extends the one-member rejoin check through planned coordinator elections.
Next exercise repeated abrupt coordinator loss and ambiguous commits under load.
Both full no-default client runs passed the changed group checks. Elsewhere,
the runs exceeded the 80 ms budget in four paths and one path respectively.
The five affected tests passed all 80 isolated before/current replays. Trace
their executor polls and cancellation in a whole-suite run, preserving the
original deadlines. [Rates, raw samples, pacing and real group behavior](../evidence/perf/group-subscription-20261204/README.md) · [Release-test failures](../evidence/perf/group-subscription-20261204/qualification.json)

**Earlier 4 December broker repeat.** The unchanged installed RF1 operator and a second
process of that executable reached 1,169,331 and 1,273,431 records/s. Apache 4.4.0
reached 642,111 with the same Java producer and Python/librdkafka verifier.
Each process read 18 fresh histories across three starts. That is
12.23× the original 95,632 RF1 pin, with
5.64× left to 6,598,608. Keep the 0.682 ms total scan budget
visible alongside the earlier 1.610 ms median for an already-queued reader.
Measure the verifier on a second host and preserve the original external
clock. [Original readback repeat](../evidence/perf/group-subscription-20261204/README.md#original-rf1-readback) · [Stopped-broker reader control](../evidence/perf/rf1-reader-queue-20261204/README.md)

**Current RF1 broker checkpoint.** At `68eb0310`, a known-size journal window
uses one read when storage can fill it. Short and interrupted reads still
retry. Across six stopped Java-written histories, each short Kafka Fetch
went from 18 physical reads to 9, with every verified batch and offset
unchanged. The original complete-scan clock measured **1,125,069 records/s
on RF1**, 1,058,561 previously and **548,375 on Apache 4.4.0** over three
fresh starts and 18 histories per broker. That reaches **11.76×** the RF1
pin with **5.87×** left. RF1 / Apache was 2.05× (1.42–2.23), falling to
1.63× (1.30–2.18) on later histories. RF1 / preceding was 1.06× (0.74–1.25).
[Fixed-reader rates, first delivery, full-scan tails and runnable inputs](../evidence/perf/rf1-window-reads-20261204/README.md)

**Next broker acceptance.** All eight primary client/batch/page intervals
included a tie against preceding RF1. Apache had higher median throughput
on three 1 MiB cells. The short Fetch p99 rose from 2.50 to 6.21 ms. An
identical candidate process reached 2.09 ms. Instrument dispatch through the
first response write on those histories and repeat across independent hosts.
In native batched 1 MiB reads, three one-second polls began at offset
158,208 across preceding and candidate RF1 processes. A separate logged
reader waited 1,000 ms for its full local queue to become fetchable again.
Preserve the default external settings and distinguish the next wire request
from reader backoff when diagnosing these tails.
Keep the external acceptance clock, both initial and later histories, the
768 primary scans, the 512-scan repeat and errors visible.
[Reader intervals and controls](../evidence/perf/rf1-window-reads-20261204/README.md#batched-1-mib-tail-repeat) · [Socket-stage distributions](../evidence/perf/rf1-window-reads-20261204/summary.json)

**Earlier broker checkpoint.** With the original Java writer and
Python/librdkafka verifier, RF1 reached **1,221,761 records/s** and Apache
4.4.0 reached 636,263 over six fresh 4,500-record histories per process.
That is 12.78× the RF1 pin, with **5.40×** left to the target. The identical
second RF1 process measured 1,173,544. A separate native librdkafka reader
verified all 384 scans of the same histories. RF1 / Apache was 1.77×
(1.58–2.06). Both clocks include client work. Profile the RF1 path from
request read through the first socket write and repeat on independent hardware. A previous verifier-only control took 1.610 ms at the
median against a 0.682 ms budget for the full original scan.
[External-reader results and tails](../evidence/perf/poll-window-20261204/README.md#broker-readback) · [Original verifier-only control](../evidence/perf/rf1-reader-queue-20261204/README.md)

Three same-binary campaigns provide 18 matched RF1/Apache pairs on the original
clock. RF1 reached **1,150,560 records/s** and Apache reached **532,599**.
Apache ran first in the opening round of every campaign. Across the 15 later
pairs RF1 still led each time, with a median paired rate ratio of **1.72×**.
The identical RF1 process slots differed by 1.10× across all rounds. The fresh
benchmark now rotates the first peer with `--order-phase 0/1/2`. The current
checkpoint above exercised all three phases for both identical-binary controls
and the changed broker. Each original-clock result, first-history breakdown
and stopped layout is retained.
[Raw inputs, first and subsequent latency tails, and reproduction](../evidence/perf/rf1-readback-order-20261204/README.md)

**32-partition client measurement.** The 0.2.2 candidate at `2aa631ff` stops scanning
buffered partition runs when one poll is full and allocates once for the
records it can deliver. On RF1 with 32 assigned partitions and eight records
per poll, the candidate inspected 4,096 runs across a 32,768-record replay.
The preceding client inspected 67,584. Median throughput was 1,125,876
records/s versus 1,323,022 for preceding main and 189,584 for Java.
The candidate completed 192/192 measured scans in twelve cells. 4 published
0.2.0 cells lack a complete pinned series. The closest Apache client cell
reached 62.70× its fixed published pin in the primary comparison and 74.80×
in a two-reader confirmation. The same confirmation gave 30.13× against
concurrent 0.2.0. Each cell remains below 69× its preceding-main pin.
On RF1 with a cap of eight the larger repeat gave 1.01× previous main
(0.99–1.04×). Next, qualify multi-partition tails on a second host and exercise consumer
groups, TLS and concurrent writers. The [RF1 storage controls](../broker-operations.md#capacity)
now cover the 128-partition setup. Repeat the timed client comparison with
the larger history, keeping the original 32-partition baseline separate.
[Verified client rates, p99, failures and reproduction](../evidence/perf/consumer-drain-20261204/README.md)

**RF1 journal change.** At `ec3b0a04`, bounded reads verify each journal
entry and keep complete visible spans together. The original clock measured
**1,121,588 records/s on RF1 and 516,383 on Apache** in six matched rounds.
That is **11.73×** the pinned RF1 rate and leaves another **5.88×** to the goal.
Four independent fresh pairs gave 1,160,137 and 504,041.
On single-record 1 MiB pages, the fixed Rust reader rose from 1,708,719 to
2,001,656. Apache reached 1,976,795. The 18-cell matrix and the separate
five-client comparison include throughput, p95, p99 and failing attempts.
[Latest fixed-reader and fixed-broker measurements](../evidence/perf/rf1-journal-readback-20261204/README.md)

The unchanged external reader then replayed those six histories in 960
verified scans. On RF1 the median first Fetch round trip took **0.374 ms**.
A further **1.611 ms** elapsed before Python returned its first batch and
**1.579 ms** from that delivery to final verification. The instrumented
RF1 scan was 2.8% slower than its unmodified control. On Apache the
corresponding three stages took 1.151, 1.599 and 1.605 ms. Use the fresh
series above for the 69× broker target. Track the Rust client's own
single-pass decoding at `3c10f71f` on both fixed brokers.
[Socket timing, controls and native Rust reader comparisons](../evidence/perf/fetch-delivery-20261204/README.md)

Six fresh histories per server on another CPU pair yielded **1,097,984
verified records/s on RF1 and 494,681 on Apache 4.4.0**. That is **2.22×
Apache**, **11.48×** the 95,632 pin and **6.01×** short of the 69× target.
Every offset and payload matched across 81,000 records. With the broker
stopped and all 4,500 records already queued, the original Python reader
still took **1.610 ms** at the median to deliver and verify them. The budget
for the full scan is 0.682 ms. Keep the external acceptance clock. Repeat
the complete scan and queued control on independent hardware, and measure
sustained catch-up separately with fixed native and Java readers.
[Fresh broker rates, tails and 768 queued-reader trials](../evidence/perf/rf1-reader-queue-20261204/README.md)

At `96b3e6d6` buffered RF1 recovery cut median launch to the first verified
Fetch from **104.65 to 28.95 ms** on 311,296 acknowledged records. Launch
through complete independent consumption fell from **209.67 to 128.93 ms**.
The original 4,500-record scan measured **1,018,091 RF1 vs 448,013 Apache**,
**10.65×** the original pin and **6.48×** short of the target. RF1 reached
0.92× the preceding build on this short scan (paired 95% interval 0.66–1.18×).
Of eight warm broker workloads with fixed Java and C readers, the two
single-record, 64 KiB cases reached 84.74× and 99.28× their own pins. All
four 1 MiB intervals overlapped a tie with Apache. Two Java p99 increases
and a 2.1% C throughput loss in the primary series have balanced repeats
and an identical-binary control. Next profile 1 MiB response transfer and
client delivery on another host. Verify cold storage and concurrent writes
as independent recovery workloads.
[Per-workload results, tails, matched durability and reproduction](../evidence/perf/rf1-catchup-20261204/README.md)

**Kafka share delivery.** At `f73f32ba`, indexed acknowledgement routing covers
the last signed offset and yields between long disjoint acquisition ranges.
On Apache 4.4.0, eight public windows verified 8,200 original records and
4,104 redeliveries. Java recovered the group through the final offset after
restart. On ordinary 1,024-record windows candidate / previous / Java were
199,798 / 210,723 / 101,786 records/s. Candidate p99 was 30.96 ms versus
22.21 ms previously. In a 2,048-call repeat it was 11.50 ms versus 13.22 ms,
with the prior-build interval spanning a tie. Across 1, 64 and 1,024 records
the primary candidate reached 0.88–1.03× the three published-only pins and
1.96–2.03× Java. Each 69× target remains open. Next measure competing
members, lock expiry, RF2 failure and authenticated acknowledgements.
[Public matrix, pins, recovery checks and private routing latency](../evidence/perf/share-ack-routing-20261204/README.md)

**Consumer group Admin.** With a 64-partition group on Apache 4.4.0,
the packaged 0.2.2 client verified **72,443 offsets/s** on its bootstrap
coordinator and **58,416** with a remote RF2 coordinator. Java measured
**32,286** and **27,065**. Each warm Rust listing now resolves the current
topic UUID and coordinator over authenticated connections that can be reused.
All 7,200 measured public calls from five clients passed. Across six cells,
the candidate reached **2.08–2.24× Java** and **9.01–15.88×** the pinned
0.2.0 baselines. Archive p99 was lower in all six cells. The independent
source series had higher Rust p99 locally at 64 partitions and remotely
at 16. Same-process clients also verified two planned coordinator moves.
Add many-group contention, large catalogs and forced disconnects. Repeat
median and tail comparisons on another host.
[Six-cell matrix, unachieved targets, actual wire requests and reproducer](../evidence/perf/admin-live-coordinator-20261204/README.md)

**Authenticated Admin after idle.** On two Apache 4.4.0 brokers with TLS
and SASL/PLAIN, 30 calls on the preceding main opened 60 additional
bootstrap sockets after session expiry. The candidate reused both
authenticated sockets for those 30 calls. Its measured medians at 1, 16
and 64 partitions were **642, 10,032 and 39,866 verified offsets/s**.
That is **9.97–10.32×** previous main, **2.10–2.34×** Java and
**28.09–30.72×** the separate 0.2.0 pins. Another **2.25–2.46×**
is needed per cell. All 2,400 measured calls succeeded. At 16 partitions
candidate p99 was 20.97 ms versus Java's 14.06 ms. With healthy remote
plaintext sessions the candidate had higher p99 than previous main at all
three group sizes. Reproduce tails on independent hardware, then test
credential rotation and abrupt coordinator loss with concurrent groups.
[Raw authenticated calls, traces and controlled plaintext repeats](../evidence/perf/admin-sasl-renewal-20261204/README.md)

On RF1 single-record batches the archive-built Rust client improved from
**2,296,380 to 2,467,404 records/s** with 1 MiB Fetch pages in a separate
repeat (+7.45%, paired 95% interval +5.95–9.10%). At 64 KiB its median
rose 5.04%, while p99 increased from 5.55 to 6.00 ms and its interval
included a tie. Across eight server/workload combinations, four intervals
excluded a throughput tie. Apache batched 1 MiB reads measured 0.5% lower;
repeat that cell and RF1's 64 KiB tail on independent hardware.
[All eight client results and reproducible commands](../evidence/perf/fetch-delivery-20261204/README.md#rust-consumer-on-a-fixed-broker)

The independent five-client run at `3c10f71f` verified 240/240 scans on
the candidate, previous main, Java and native C. Published 0.2.0 completed
214/240. The candidate reached 1.64–3.96× the Java client's median.
Two pinned RF1 client baselines exceeded 69×, five positive baselines
remain below target and one pinned median is zero. The smaller five-client
study gave lower candidate medians on both Apache single-record histories,
with both intervals including a tie.
[Five-client rates, tails, failures and pinned targets](../evidence/perf/fetch-delivery-20261204/README.md#rust-java-and-librdkafka-on-the-same-server)

The archive-installed broker at `ac90a1b9` reached **1,155,494 records/s**
against Apache’s **632,033** on the original four pairs. On 32 matched
replays of the same stored RF1 logs, the previous build, candidate and Apache
delivered 97,314, 1,413,787 and 1,190,724 records/s respectively. For 1 KiB
values across four partitions, the candidate was 2.57× Apache with 64 KiB
Fetch pages. At 1 MiB they were tied within the observed variation. With
the broker suspended after first delivery, the reader and verifier drained
the remaining 4,499 records at a median 2,920,360 records/s. Prioritize
delivery and verification alongside broker work. Keep the existing end-to-end
clock, and report an independent native reader as a separate series.
[Per-workload results, raw data and reproduction](../evidence/perf/rf1-fetch-readback-20261203/README.md)

The archive-installed broker at `e1f5db14` uses ThinLTO and one codegen unit.
The four fresh Java-written readbacks measured 1,031,651 records/s on RF1
and 630,915 on Apache. Across six fresh rounds with all three servers, the
candidate measured 1,190,378, previous RF1 1,207,950 and Apache 612,295.
That is 12.45× the pinned RF1 baseline and leaves another 5.54× to the goal.
In the 32-replay control the candidate/previous interval was 0.87–1.05×.
The release profile improved the fixed Java reader's single-record 1 MiB
median by 12.1% and Rust's single-record 64 KiB median by 10.2%. It also
reduced the default executable from 3,664,304 to 2,648,184 bytes. The
matrix includes all 18 fixed-reader cells. In 10,800 more scans, five of
nine higher p99 estimates persisted. All five intervals included a tie.
The earlier campaign flagged both batched Fetch tails for an independent-host repeat.
[Candidate, previous and Apache rates, tails and build commands](../evidence/perf/rf1-release-profile-20261204/README.md)

The Rust consumer's idle socket reader could close a healthy connection
mid-Fetch. After fixing it, the candidate verified 240/240 scans across
Apache 4.4.0 and RF1. Published 0.2.0 completed 211/240 and the previous
main completed 210/240 under the same five-second limit. On Apache with
single-record batches and 64 KiB pages, throughput rose from 40,102 on
the previous main to 1,248,791 records/s. Scan p99 fell from 1,046 to
9.13 ms. The candidate's medians were 1.05–1.90× Java's. Three of eight
paired intervals excluded a tie. Native librdkafka led in seven of eight.
[Five readers, two brokers, verified bytes and latency tails](../evidence/perf/client-fetch-pages-20261203/README.md)

The packaged 0.2.2 candidate now delivers capped consumer polls by partition
run. On RF1 with 64-record batches and 1 MiB pages, tagged 0.2.1 delivered
2,216,063 verified records/s and 0.2.2 delivered 3,741,329. Subsequent
polls took 0.081 ms inside Fetch, down from 0.468 ms. The candidate's
median exceeded Java's and native C's in all eight matched cases on one VM.
All eight paired intervals against Java and six against native C excluded
a tie. A further 3,200 Rust scans found one remaining higher candidate
p99, on RF1 single-record batches at 64 KiB (6.582 vs 5.649 ms).
[Rates, tails, raw attempts and reproduction](../evidence/perf/capped-consumer-20261204/README.md)

The RF1 batched 1 MiB client cell measured 89.24× the concurrently tested
0.2.0 median (7.35–92.45×), or 18.28× its earlier numerical baseline.
Read the two series separately when qualifying the 69× objective. The
broker target remains 6,598,608 on the original fixed external reader.

1. Repeat the six fresh histories and the queued-reader control on another
   host. Time socket delivery, native queueing, Python delivery and the
   original offset/payload assertions with the 256-record poll cap. Use
   the same machine and clocks for each broker. The first long-history
   Java and native comparisons now cover two batch layouts, two page sizes
   and two CPU pairs on one host. Repeat the 1 MiB wire transfer and consumer
   profiles on independent hardware, recording socket I/O, CPU, first
   delivery and p99. [Original readback and prequeued controls](../evidence/perf/rf1-reader-queue-20261204/README.md)
2. Repeat single-record Java and batched raw Fetch at 1 MiB on independent
   hardware. Their p99 point estimates stayed higher in 10,800 follow-up
   scans and all nine repeat intervals crossed 1. Measure sustained
   multi-partition catch-up alongside tailing and open-loop Produce, then
   expand to grouped, replicated and authenticated profiles as their serving
   contracts pass. Pair startup orders, limits, codecs, durability and
   validation before publishing broader claims.
   [Paired p99 follow-up and four-partition results](../evidence/perf/rf1-journal-readback-20261204/README.md#dedicated-rf1-tail-follow-up)

| Next measurements | Keep equal and report |
| --- | --- |
| RF1 Fetch and readback | Published short scan, fresh consumer versus established connection, small and large Fetch pages, one versus many partitions and payload sizes. Record first delivery, complete verified throughput, p50/p95/p99/p99.9 RPC latency, server CPU, I/O and RSS. |
| Client Produce and Fetch | Hold Apache fixed. Compare Rust, Java and librdkafka across batch size, count, codec, concurrency and offered load to saturation. Count acknowledged or independently consumed records. |
| Client group Admin | Keep Apache, warm clients, timeouts and exact offset/epoch/metadata checks fixed. Local RF1 and remote RF2 are measured with warm clients and planned elections. Next compare filtered offsets, concurrent groups on distinct coordinators, large catalogs, absent commits, cold starts, forced failover and authenticated connections. |
| Broker Produce and mixed traffic | Hold producer and reader fixed. Measure acknowledged throughput and open-loop tail latency during concurrent catch-up, tail reads, restart and backlog. Match fsync, acks, ISR and hardware. |
| Production profiles | Measure replicated, transactional, grouped and authenticated workloads as server support lands. Publish gaps, losses and inconclusive cells alongside wins. Repeat on independent hardware with paired confidence intervals before a profile claim. |

[Client claim contract](../benchmark-contract.md) ·
[Broker and client qualification tasks](tasks.json)

## Wire and recovery priorities

Two exact installed RF1 build profiles recovered acknowledged offsets after
forced termination, repaired a torn header and rejected corrupt histories.
Both returned all 262,144 expected records to the packaged Rust consumer at
each isolation level. The independent experimental five-voter test observed
a 41,469-byte checkpoint where its multi-chunk scenario requires more than
65,536 bytes. A later term held a no-op at the second proposed command's
index. All 24 focused replays of the identical integration executable and
the two-CPU full broker suite passed. The [observer regression](../../partitionline-broker/tests/common/raft_runtime.rs)
now checks the term, index, record type and payload before checkpointing.
It also verifies the exact added voter configuration after reopening. The
hosted admission timeout still needs a matching failure trace.
[Failure receipt and repeated checks](../evidence/perf/rf1-window-reads-20261204/qualification.json)

On `d3a496a9`, the separate five-voter job returned `Node(NotLeader)`
during a majority proposal. Three of 24 local histories also failed with
byte-identical preceding and candidate test executables. A leader transition
can invalidate the selected destination before the proposal. Qualify command
ownership by term and committed index before promoting the broker companion.
[Hosted broker check](https://github.com/mingley/partitionline/actions/runs/47432151433)

The registry has 202 cases, including 182 required and 75 independently
qualified. Another 107 required cases and 145 features still need independent
qualification. The backlog audit accepts the planner's blocked arm64 hardware
card while still requiring a pending or in-progress owner for every open
case binding. Run `python3 -B scripts/check-protocol-coverage.py --mode backlog`
to audit those links and `--mode full` for the qualification verdict.
[Conformance case registry](../../tests/conformance/cases.json) · [Feature registry](../../tests/conformance/features.json)

Fresh Apache Kafka 4.4.0 advertised 77 API keys on a live plaintext listener.
Apache 4.3.1 advertised 75 and the RF1 operator advertised seven on
3 December. The 16 December profile adds DescribeCluster v0–2. The
support matrix records every shared API
range, client-side version support and the real peer checks. Compare each
minimum, maximum and unsupported version, including per-partition errors and
verified side effects. Use the pinned 4.1.2, 4.2.1 and 4.3.1 profiles for
regressions. The new 4.4.0 smoke verified Rust Admin, Produce, Fetch and a
committed transaction. Independent librdkafka readers reached offset 5 with
the expected committed and aborted histories. Add a digest-pinned 4.4.0
profile for groups, multi-member share delivery and the full transaction suite.
Public single-member share delivery and clean restart are measured on stock
4.4.0. The RF1 server still needs group and transaction coordinator APIs.
[ShareFetch v2, ShareAcknowledge v2 and durable group progress](../evidence/perf/share-ack-routing-20261204/README.md)
[4.4.0 live results and 77-key comparison](../evidence/client/apache-4.4.0-20261203/README.md) ·
[Wire matrix](../support.md#what-the-standalone-broker-accepts) ·
[Raw ApiVersions replies](../evidence/perf/rf1-client-broker-20261203/api-versions.json) ·
[Machine-readable Apache message inventory](../../tests/conformance/broker/api-matrix.json) ·
[Local handler profiles and fixture hashes](../../tests/conformance/broker/implemented-api-versions.json) ·
[Apache protocol](https://kafka.apache.org/43/design/protocol/)

| Priority | Implemented or observed | Next behavioral milestone |
| --- | --- | --- |
| Acknowledged RF1 recovery | At `e5f31225`, removing one journal from a stopped server allowed librdkafka to receive offset 0 twice for different payloads. The operator registers materialized journals before ack and refuses single-file loss. The process test covers empty journals, catalog loss, migration, abrupt exit after ack, and continued offsets. An offline snapshot checksum detects an older valid journal or loss of both journal and marker. | Qualify copy/restore on independent filesystems, power loss and upgrade/rollback across versions. Verify topic IDs and independent histories under injected sync failures. |
| Client group reliability | Native Windows failed during interval auto-commit on `bbc087a0`. Linux reproduced the subprocess overflow with a 768 KiB stack. The new polling future passed there and on [native Windows with default features](https://github.com/mingley/partitionline/actions/runs/47168448354/job/144474923525) at `51853179`. | Require the exact candidate’s native default and tracing runs. Keep cancellation and failed-commit offset cases. |
| Manual consumer cancellation | A 4,096-record reassignment on `e5f31225` charged 4,096 bytes after only 2,048 remained. Repeated cancellation now preserves record order and live byte charges. Retained frames survive interrupted pruning, and a bulk Metadata wait preserves the old position and topic identity. | Exercise cancellation with broker disconnects, coordinator failover and ambiguous offset commits against Apache. Verify delivered positions, group epochs and read-committed visibility after restart. |
| Admin response latency | The [native Windows check](https://github.com/mingley/partitionline/actions/runs/47173929905/job/144494816894) at `e63b8829` exceeded its 80 ms bound on 500,000 successful replica directory rows. The client now indexes only failures. Java and Rust Admin agreed on success and `LOG_DIR_NOT_FOUND` against Apache 4.3.1. | Keep the native bound. Measure responsiveness on a wide error-heavy response with a recorded error fraction. |
| Committed offsets | The prior main exceeded 80 ms on a 1.5-million-row macOS cancellation test. The new borrowed index cut the Linux median for indexing and dropping that response from 315 to 157 ms. One of 128 release-mode candidate cancellations still took 134 ms. | Retain the native bound. Profile hash-table growth and scheduling in the long poll, repeat on arm64, and exercise late errors and duplicates on real coordinators. |
| Replication and durability | The standalone operator serves synchronized local RF1 journals. Replication and controller components have separate tests. | Check RF3, min ISR 2, `acks=all`, leader loss, under-replication, and recovery of the committed high watermark with an independent reader. |
| Groups and transactions | Pinned Apache profiles exercise client classic/cooperative/KIP-848/share groups and commit/abort visibility. The RF1 operator omits the coordinator APIs. | Serve coordinator requests, persist offsets and epochs, then verify restart, rebalance/fencing and read-committed isolation from Java and librdkafka. |
| Authentication and observability | The operator uses plaintext. Separate client auth and embedded listener tests exist. Client snapshots expose request, byte and throttle counts and optional tracing. | Exercise TLS/SASL identity and credential renewal on the serving path. Correlate ack offsets, high watermark/ISR, recovery refusals and group lag with bounded-label diagnostics during faults. |

On `478e4e43`, the standalone broker workflow passed. The client workflow
failed its native macOS responsiveness tests for large feature results,
Produce assembly and transactional offset encoding. The six open dependency
heads still have failing workflows, including a similar offset-validation
deadline and separate Raft admission and Windows handshake failures.
Keep the native gate and deadlines on the exact release head.
[Previous root CI](https://github.com/mingley/partitionline/actions/runs/47377107363) · [Previous broker CI](https://github.com/mingley/partitionline/actions/runs/47377107292) · [macOS job](https://github.com/mingley/partitionline/actions/runs/47377107363/job/145195028663)

On `88b3fb4f`, all 27 client workflow jobs passed. The standalone broker
workflow failed the three- and five-node process cases. A local six-run
replay of the two cases passed 11/12. The remaining observer-add request
reached a node that was no longer leader. Capture the observed leader,
term, destination and committed membership at submission, then verify
redirect/retry and exactly one membership change across leadership transfer.
[Client CI](https://github.com/mingley/partitionline/actions/runs/47363816022) · [Broker CI](https://github.com/mingley/partitionline/actions/runs/47363816057)

The previous main at `f1d2f299` passed the root client workflow. Its
unchanged broker failed the five-node test when the node receiving a
proposal had lost leadership. Both the three- and five-node tests later
passed 12/12 local repetitions. PR 115 showed a similar rejection in the
five-node test. Qualify the client and broker on their own exact source
and reproduce the proposal/election boundary before closing this gate.
[Previous client CI](https://github.com/mingley/partitionline/actions/runs/47301950417) ·
[Broker failure](https://github.com/mingley/partitionline/actions/runs/47301950441/job/144935409757) ·
[Related dependency PR](https://github.com/mingley/partitionline/actions/runs/43683823871/job/132731957002)

At `6d8c04fd` the broker workflow passed. The root workflow's sole failed
job was macOS arm64, on the committed-offset cancellation test described
above. The six open dependency PRs also had red tests. Compare each
failure's exact test and revision before attributing it to an upgrade.
[Main CI](https://github.com/mingley/partitionline/actions/runs/47289753353) ·
[Native failure](https://github.com/mingley/partitionline/actions/runs/47289753353/job/144895032614) ·
[Broker CI](https://github.com/mingley/partitionline/actions/runs/47289753300)

An earlier revision passed the root CI matrix, but its all-feature
broker job failed the five-peer observer test. The expected multi-chunk
image was only 41,469 bytes. The captured committed prefix showed a leader
barrier at the second proposal's index with a later term. Confirm the
committed term, index and payload before preparing the checkpoint, retain
the image-size and reopen assertions, and requalify the TCP process test.
The older Tokio dependency PR also failed this five-peer test. The latest
ctutils PR failed different checks for Raft write admission and Windows
producer handshakes. [Tokio PR broker job](https://github.com/mingley/partitionline/actions/runs/43683856882/job/132731978311) ·
[ctutils PR broker job](https://github.com/mingley/partitionline/actions/runs/47257861200/job/144789626227) ·
[ctutils PR Windows job](https://github.com/mingley/partitionline/actions/runs/47257861223/job/144789626294) ·
[Previous root CI](https://github.com/mingley/partitionline/actions/runs/47278828435) ·
[Broker failure and captured prefix](https://github.com/mingley/partitionline/actions/runs/47278828592/job/144859122444)

[Independent RF1 recovery probe](../evidence/broker/rf1-snapshot-20261203/README.md) ·
[Operator process test](../../partitionline-broker/tests/operator_server.rs) ·
[Broker operations](../broker-operations.md) · [Client capabilities](../gaps.md)

A local release run at `9ddf4057` took 156 ms to yield during a 200,000-match
DeleteAcls response and 122 ms when splitting a 4-million-record producer
queue. Both exceeded 80 ms. DeleteAcls now yields every 1,024 rows. The
producer reuses uniform queues and directly splits mixed queues in bounded
steps. Regression tests check the wire cursor, allocation reuse, visit order
and the original timing limit. The broker test workspace now locks the
snapshot hash dependencies. The release rehearsal checks both required CLI
builds before running their corresponding tests.
[Client changes](https://github.com/mingley/partitionline/commit/e1f4177e34159f299a2697d8afc3c1f27d9bec35)

At `5d3acc76`, 26 of 27 required jobs passed, including native Windows,
the three pinned Apache distributions and 2,347 Linux library tests. GitHub
cancelled macOS after no hosted arm64 runner acquired the job. Both isolated
broker archive installations passed restoration and readback. Four actual
client archive profiles and a Cargo publication dry run passed. Local full
test runs exceeded 80 ms on different Admin, consumer, network and Share
operations. Keep those observations when qualifying the next patch.
[CI](https://github.com/mingley/partitionline/actions/runs/47201113153) ·
[macOS runner result](https://github.com/mingley/partitionline/actions/runs/47201113153/job/144592964991)

One producer check reproduced at opt-level 1 in isolation. Six trials timed
the same four-million-record split at 4.6–7.6 ms. Dropping its result
immediately on the worker stretched the 30 ms sibling timer to 87–354 ms.
Returning the queue to its owner kept that timer at 30.7–31.7 ms. The
regression now retains and verifies the whole queue, checks the first yield
deterministically, and preserves the 80 ms limit. Measure bulk teardown as
its own workload when evaluating producer shutdown.
[Probe, all trials and commands](../evidence/client/producer-queue-split-20261203/README.md)

Previous main `df3de643` passed all 27 required CI jobs, including native
platforms and the three Apache profiles. Local default and all-feature
qualification on that revision hit 80 ms responsiveness limits. One
200,000-run share acknowledgement lookup also reproduced in isolation at
93.77 ms. Its replacement yields during long index scans. Qualify this
candidate against the full release profile and retain every timing failure.
The release script builds the two executable fixtures required by its CLI
tests and uses the native CI test-thread setting by default. The coordinator
refusal and timeout cases now reserve and order both loopback sockets.
[Qualified previous CI](https://github.com/mingley/partitionline/actions/runs/47322714742)

On 4 December the issue list was empty and six dependency PRs had failing
jobs. The retained job logs include an 87.93 ms macOS offset-validation
test on PR 126 and an unexpected extra Windows coordinator socket on
PR 125. Check those paths when updating the dependencies. The share-range
fix addresses a separate failure reproduced on main.
[Previous main CI](https://github.com/mingley/partitionline/actions/runs/44678700295) ·
[PR 123](https://github.com/mingley/partitionline/pull/123) ·
[PR 125](https://github.com/mingley/partitionline/pull/125) ·
[PR 126](https://github.com/mingley/partitionline/pull/126)

Historical broker job logs on the earlier dependency PRs also show an expired
Raft leader-write budget on PR 125, five-peer TCP observer/snapshot failures
on PR 117, and minority-partition and observer/reopen failures on PR 115.
Track these as separate quorum and timing work. The RF1 journal recovery
change covers an independent standalone serving path.
[PR 115](https://github.com/mingley/partitionline/pull/115) ·
[PR 117](https://github.com/mingley/partitionline/pull/117) ·
[PR 125](https://github.com/mingley/partitionline/pull/125)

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
  At `51853179`, an operator installed from the default archive refused an
  incomplete RF1 restore. librdkafka verified the restored value at offset 0
  and the next write at offset 1. Both installed feature profiles passed single-journal refusal, checksum
  mismatch and restored offset 0/1 readback at `9ddf4057`. Repeat under
  security and mixed-version upgrades. Run the stopped-snapshot checksum on
  the source and on a restored copy, including deliberately mixed journal
  generations. [Restore and rollback procedure](../broker-operations.md#back-up-and-verify-a-stopped-kafka-server)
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

The x86_64 codec instruction gate passed on `bbc087a0`, after the earlier
LZ4 misses. Keep the gate on each candidate.
[CI result](https://github.com/mingley/partitionline/actions/runs/44678700295) ·
[Earlier LZ4 trace](../evidence/client/lz4-main-decode-20261119/linked-code.md)

The first three-repetition RF1 study held Apache 4.3.1 fixed for the client
comparison, and held the candidate Rust client fixed for the server
comparison. It records an open-loop Produce workload, all acknowledgment
percentiles through p99.9, a direct Fetch scan and independent Java readback.
At 1,000 offers/s, median client p99 on Apache was 9.333 ms for 0.2.0 and
44.980 ms for the candidate. The candidate's median on the RF1 server was
15.315 ms. The paired ordering reversed in the third run. One earlier Rust
Fetch timed out after 21,945 of 30,000 records, while Java verified every
offset. Capture Fetch request and response timing and position on recurrence.
[Results, raw samples and reproduction](../evidence/perf/rf1-client-broker-20261203/README.md)

A second comparison held the Java 4.4.0 performance tool fixed across Apache
4.4.0 and the packaged RF1 operator. Across four balanced pairs, median
Produce p99 was 1,156 ms on Apache and 654.5 ms on RF1. Median verified
readback was 488,934 and 95,632 records/s respectively. Librdkafka verified
all 36,000 unique values and offsets. Java reports send-to-callback latency.
[Broker measurements, raw Java output and verifier](../evidence/perf/fixed-java-rf1-20261203/README.md)

Next, compare client peers (Java and librdkafka) against one fixed Apache
distribution. Repeat the fixed-Java broker comparison on independent hardware.
Sweep offered load to saturation, batch size, partition count and
codec. Record achieved throughput, errors, CPU/I/O, process memory and
open-loop p50/p95/p99/p99.9 for Produce and Fetch. Verify unique record
histories and match ISR, fsync and security. Add RF3 only once the server
has the necessary behavior.

Run matched client and broker cases on a
controlled x86_64 host, with equal durability and security settings, raw
measurements, all failures and independent record verification. Repeat the
comparison on the same host or equivalent hardware. Use `--artifact-root` to
check the reported bundle lengths and digests. A profile claim requires
a win in every required case. Suite HOLD remains active.
[Benchmark contract](../benchmark-contract.md)

For frequent client patches, keep each independently useful fix small and
cut from the first exact candidate that satisfies format/lint, default and
all-feature correctness, native platforms, Apache profiles, packaged consumers
and the release rehearsal. The 0.2.2 notes are prepared. Both installed
broker feature profiles passed incomplete-restore refusal, mixed-snapshot
verification and real-client readback at `9ddf4057`. Its first crate release still needs a defined support
scope and publication workflow. The schema companion separately needs its
archive, registry/auth profiles and a defined publishing workflow. Track
long-running production evidence and performance qualification beyond these
crate milestones. [Release notes and checks](../RELEASE.md)

The [previous handoff](https://github.com/mingley/partitionline/blob/2496b978fdaf0d3919b766dbe3401d6d7d3d9739/docs/plan/next-work.md)
retains the earlier experiments and detailed evidence.
