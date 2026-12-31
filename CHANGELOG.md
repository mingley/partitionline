# Changelog

All notable changes to this project are documented here.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to the 0.x policy in [`docs/RELEASE.md`](docs/RELEASE.md).

## [Unreleased]

## [0.3.0](https://github.com/mingley/partitionline/compare/v0.2.0...v0.3.0) - 2026-12-31

### Other

- Send owned request types from the admin client
- Rewrite the docs and benchmark page for readability
- Remove hand-written size calculations from the protocol encoders
- Set the client version to 0.3.0
- Wait for the first request in the pipelined produce tests
- Settle each pipelined produce batch on its own response
- Stop the producer visiting its whole queue for every batch
- Retry produce requests when the idle watch sees a disconnect first
- Share one disk sync across pipelined Produce requests
- Read broker request bodies in larger steps
- Send produce requests without waiting for the previous ack
- Fix Rust 1.101 lints in the broker and a broken rustdoc link
- Remove duplicate cooperative codecs and yield bookkeeping from the client
- Decide whether interval commits are due only once per poll
- Share consumer dial settings and stop offset scans at unresolved keys
- Keep the original consumer deadline across queued offset exchanges
- Document offset recovery, latency limits and the broker read decision
- Reuse per-topic epochs and validate refreshed leaders once per offset batch
- Page unresolved single-leader ListOffsets queries after a large I/O failure
- Link Fetch comparisons and mixed CreateTopics results from the guides and plan
- Keep Fetch on the short-record path through three-byte offset deltas
- Document consumer backpressure, native reader timings and remaining release gates
- Skip repeated decoding of a checked batch blocked by paused records
- Count paused records when a consumer revisits a short Fetch batch
- Document RF1 request sizing, Fetch deadlines and the remaining performance gaps
- Skip duplicate leader misses and back off unresolved consumer ListOffsets retries
- Link the current RF1 guide and comparison data from the crate documentation
- Document interleaved Fetch behavior, measured gaps and release blockers
- Replay Java split Fetch requests and measure the client and broker independently
- Decode short null-key Kafka records without reparsing each small field
- Link engineers and agents to the current broker guide, benchmarks and active plan
- Explain RF1 creation limits, transaction retries and shutdown in release notes and guides
- Retain paired Admin timings and live CreateTopics frames with release gaps
- Signal every Admin socket before waiting and share the final shutdown wait
- Reuse negotiated ListTransactions sockets until transport failure or address change
- Document mixed Fetch waits, consumer tradeoffs and outstanding reliability gates
- Store a single preferred replica epoch inline during consumer metadata refresh
- Keep small topic metrics tables across consumer polls
- Document offset response validation and the mixed client tail results
- Reject duplicate ListOffsets replies and index each result without a queue
- Link RF1 offset migration, release notes and measured latency gaps from the guides and roadmap
- Explain how to migrate repeated offset queries and configure the RF1 listener
- Cancel pending heartbeat discovery when a share consumer leaves
- Explain bounded producer shutdown, cancellation and measured latency gaps
- Cancel producer tasks before waiting and settle sockets once per shutdown phase
- Document cold send results, repeated offset selection and remaining broker gaps
- Split repeated ListOffsets keys into ordered requests within one deadline
- Reuse fresh topic metadata across concurrent cold producer sends
- Document RF1 identity negotiation, cold group recovery and discovery latency gaps
- Retry transient cold classic JoinGroup responses within the initial deadline
- Share the classic JoinGroup subscription across assignors and member-ID retries
- Link the Admin and Fetch results and track unresolved tails and release checks
- Reuse live Admin connections for batched Kafka v10 offset reads
- Make the 2× target and its measured gaps discoverable from the repository and packaged guides
- Cancel pending heartbeat discovery when a consumer leaves
- Fix CI responsiveness, leave/heartbeat race, quorum PositionMismatch, and Maven retries
- Publish reproducible local setup instructions and prepare the 0.2.2 release notes
- Map current Kafka APIs, operator discovery, assignor usage and release priorities
- Serve Kafka DescribeCluster v0–2 on RF1 and verify the advertised profile
- Reuse checked Fetch headers and fast-path single-batch RF1 journal reads
- Honor KIP-848 assignors, retry cold coordinator joins and retire cancelled handshakes
- Record the retry regression, failover evidence and 0.2.2 qualification gates
- Count elapsed queue time toward linger when a retry starts a producer batch
- Link operator sizing guidance from the quickstart and refresh release notes
- Document RF1 capacity planning, verified recoveries and remaining release checks
- Select OpenSSL 3 in every Git Bash phase and identify broker image pull failures
- Point packaged guides to current producer evidence and 0.2.2 release gates
- Sync getrandom 0.4.4 across the client, broker and companion lockfiles
- combine and sync all open Dependabot dependency updates ([#127](https://github.com/mingley/partitionline/pull/127))
- Link the verified RF1 readback and track the exact release blockers
- Report failing capability suites, case identities and commands in CI
- Document tested group ownership, performance targets and 0.2.2 release gates
- Keep balanced ownership and distribute equal loads without repeated lookups
- Balance classic sticky assignments across eligible topics
- Point packaged guides to the verified comparison replay commands
- Link client and broker comparison matrices, release evidence and open gates
- Copy disjoint reverse runs in order and write bounded partition slices
- Bound cooperative subscription indexing and skip already ordered merges
- Update broker performance goal, public status and release qualification
- Document capped consumer gains, remaining Java leads and separate RF1 target
- Bound record construction before capped polls on checked Kafka batches
- Refresh the Kafka client and broker guides and 0.2.2 release notes
- Measure both Kafka isolation levels and publish the separate broker and transaction evidence
- Use the stable record visitor within the default consumer retention budget
- Read stable Kafka batches without an intermediate record vector and bound committed cursors
- Publish the separate Kafka client and broker benchmarks and prepare 0.2.2 release notes
- Recognize blocked planner tasks in the Kafka conformance backlog audit
- Keep the Kafka high watermark when a consumer resumes buffered batches
- Transfer single-partition Fetch pages into the consumer queue without copying records
- Document current Kafka readback targets, operator capacity and 0.2.2 release evidence
- Bound buffered consumer scans by poll size and avoid copying large drains
- Document Kafka broker restart performance and remaining release milestones
- Document Kafka share consumer recovery, performance pins and 0.2.2 release scope
- Route share acknowledgements across indexed acquisition runs without allocating key buffers
- Clarify name resolution and v10 negotiation in the public Kafka API reference
- Document authenticated offset monitoring in the 0.2.2 release and adoption guides
- Keep the newly negotiated Kafka Admin bootstrap after SASL or idle expiry
- Publish the client and RF1 performance evidence in the 0.2.2 release notes and user guides
- Hand off a complete bootstrap address to the Kafka SDK conformance clients
- Exclude local Python conformance caches from the client crate
- Keep one verified remote Kafka offset coordinator per Admin client
- Reuse the authenticated Admin bootstrap for named Kafka offset reads
- Link the 0.2.2 release notes to verified Admin and broker comparisons
- Finish successful OffsetFetch without repeating socket cleanup
- Move decoded Kafka offset metadata into group Admin results
- Link consumer selection, release notes and performance goals to measured workloads
- Decode short-key consumer Fetch records in a single pass
- Update Kafka client and broker performance goals and release notes
- Document RF1 broker gains, tail uncertainty and remaining release gates
- Publish 0.2.2 preparation notes and verified Kafka benchmark entry points
- Prepare client 0.2.2 after the independent 0.2.1 release tag
- Deliver capped consumer polls by contiguous partition run
- Make the verified Kafka consumer comparison and patch notes discoverable
- Track Kafka response framing across foreground and idle socket reads
- Track the 69x Kafka performance goal and link the verified RF1 results
- Link engineers to the producer scheduling evidence and current release status
- Measure producer queue selection independently of returned-record cleanup
- Pin packaged roadmap links to the measured RF1 and client results
- Publish reproducible workload comparisons and release qualification milestones
- Bound ACL decoding and producer queue scans, and measure RF1 with a fixed Java peer
- Close locked broker build and CLI prerequisite release checks
- Link packaged readers to the current recovery and qualification guides
- Document verified recovery, cancellation, Apache 4.4 and the remaining production milestones
- Make coordinator fixtures and release test prerequisites deterministic
- Preserve consumer assignments and live byte charges across cancellation
- Point engineers and coding agents to the qualified work plan
- Keep only failed partitions when mapping replica log directory changes
- Make Kafka use cases, supported behavior and active work easy to find
- Record consumer cancellation evidence and installed broker qualification
- Preserve buffered Fetch order when a consumer assignment is cancelled
- Add a tested two-terminal quickstart and clarify published client status
- Map negotiated Kafka coverage, production gaps and patch release milestones
- Prepare crate lockfiles with the supported pin-project-lite patch
- Reduce group poll stack usage during interval commits
- Preserve RF1 offsets when the partition directory is missing
- Refuse RF1 startup with partition data but no catalog
- Yield every 2048 partitions in AckIndex::fill and accept_solicited_acks
- Fix warmup timeout race in bench_latency_open_loop test
- Prepare partitionline 0.2.1 release, LZ4 decode fast path, and CI fixes
- Verify nested Metadata replies and retain Registry resource trials
- Qualify the broker archive and keep decode measurements
- Measure producer batch size and timestamps in one pass
- Verify the Schema Registry package and HTTPS Basic auth
- Restore the status validation anchor used in the crate
- Summarize current production and performance qualification
- Check every supported Produce body version against Apache SDKs
- Verify Avro framing through a live Registry and Kafka
- Record live Registry TLS verification
- Verify Schema Registry lookup over trusted HTTPS
- Update live qualification status
- Check producer acknowledgments and close on Kafka 4.3.1
- Record the producer work budget and remaining release gates
- Bound partition reservation work in mixed Produce batches
- Update release checks and benchmark blockers
- Summarize production and performance qualification
- Keep staged producer groups owned across yielding work
- Verify schema lookup against a pinned live Redpanda Registry
- Record broker inventory and artifact checks
- Verify retained benchmark artifact bytes on request
- Verify both Produce source files in the broker inventory
- Record paired broker throughput and restart checks
- Record ListOffsets wire coverage
- Verify ListOffsets bodies against five Apache SDKs
- Update the November qualification status
- Record Produce wire coverage and paired drain results
- Update release regression tests for the expanded rehearsal
- Add Apache Produce wire fixtures and record drain timings
- Record drain cancellation coverage and release rehearsal
- Keep queued producer records across drain cancellation and bind releases to tags
- Document the published 0.2.0 release and current validation
- Merge pull request #122 from mingley/dependabot/cargo/crc32c-0.6.9
- Merge current main into dependency update for fresh CI
- Bump sha2 from 0.11.0 to 0.11.1
- Bump crc32c from 0.6.8 to 0.6.9

### Removed

- The public `*_cooperative` functions in `partitionline::protocol` and
  `partitionline::group`. Each one duplicated a synchronous function and
  paused inside loops that only matter past thousands of topics or
  partitions. Call the function without the suffix. The cooperative
  record-batch encoders in `protocol::records` are unchanged.

### Fixed

- A broker rejection for one partition no longer fails the other produce
  requests in flight on that connection. Those records could be reported as
  failed although the broker had stored them.
- With idempotence on, a batch rejected with `OUT_OF_ORDER_SEQUENCE_NUMBER`
  because an earlier batch is still being retried is now retried too. It also
  retries when the producer epoch was bumped after the batch was sent.
- A producer record whose broker disconnected while its reply was due is
  retried even when the connection's background watcher sees the disconnect
  first. It could fail with `Error::Closed` instead.
- `Producer::metrics_async` no longer takes the live topic map. An
  acknowledgement that landed during a snapshot could replace a topic's
  running totals.

- A producer sends new records while an earlier request is unacknowledged.
  A worker with an empty queue used to wait for the previous ack before
  reading more records, so `max_in_flight` had no effect below saturation.
  Request timeouts now run from each send.
- A connection lost during linger retries the requests already sent on it
  instead of failing them.

### Changed

- The producer no longer visits every queued record each time it sends a
  batch. With a full 32 MiB buffer against the experimental broker, 3 million
  100-byte records went from about 420,000 to 1,070,000 records per second.
  When the broker replies at once and the queue stays short, worker CPU falls
  about 20%, while a single sending thread that is already saturated is about
  5% slower.
- The experimental broker runs Produce requests that one connection has
  pipelined together, so they share a disk sync. Replies keep request order.
  With 16 one-record requests outstanding, one connection went from about
  5,900 to 22,000 requests per second and median latency from 2.8 to 0.7 ms.
  Eight connections with eight outstanding each went from about 10,300 to
  18,900. Unpipelined, authenticated and quota-limited connections are
  unchanged. Custom transport handlers opt in with
  `Handler::PIPELINED_PRODUCE`.
- The experimental broker reads request bodies in 256 KiB steps instead of
  8 KiB. One connection sending 770 KB Produce requests one at a time went
  from about 600 to 700 requests per second, with 12% less broker CPU.
- Consumer groups check the auto-commit interval once per poll so a
  classic commit coming due between clock reads cannot delay Fetch.
  OffsetCommit v10 and interceptors retain their ordering.
- Parallel Consumer offset lookups now count time spent preparing and
  queueing leader requests against the original deadline. When a queued
  request expires before it starts, the consumer keeps the socket open
  and sends nothing. Parallel Fetch and ListOffsets connections share
  settings and still negotiate API versions on each new socket.
- Batched Consumer ListOffsets lookups can recover from a dropped
  single-leader exchange above 1,024 keys. Retries page unresolved
  keys within the original deadline. The consumer also reuses leader
  epochs while building requests. [Recovery checks and latency results](https://github.com/mingley/partitionline/blob/5f757e97780b9b4f486c6924c3ddd9c7be6bda5f/docs/evidence/perf/consumer-leader-lookups-20261216/retry/README.md)
- The consumer continues decoding eligible uncompressed batches when
  offset deltas reach 8,192. It avoids decoding the first 8,192 records
  again in a contiguous batch. [Live consumer comparisons and tail latency](https://github.com/mingley/partitionline/blob/811e2699407881b0ef609425ee56a0c509653746/docs/evidence/perf/consumer-deltas-20261216/README.md)
- The consumer skips duplicate leader lookups on metadata misses and
  applies configured retry backoff to unresolved ListOffsets batches and
  scalar transport retries. Completed partitions keep their results.
- RF1 `operator serve` now accepts `--max-request-partitions` from 1 to
  4,096 for Produce, Fetch and ListOffsets. The default remains 1,024.
  [Retry counts and large offset lookups](https://github.com/mingley/partitionline/blob/f2fa8f0d5592ce66572667c0eaac3d3b0adaabe0/docs/evidence/perf/consumer-leader-lookups-20261216/README.md)
- RF1 reserves time for a final Fetch snapshot before the handler deadline.
  In a local check, a 31-second empty Fetch returned after 29 seconds
  and kept the TCP connection open. [Wire replies and comparison with Kafka 4.4.0](https://github.com/mingley/partitionline/blob/f2fa8f0d5592ce66572667c0eaac3d3b0adaabe0/docs/evidence/perf/rf1-fetch-pages-20261216/README.md)

- The experimental RF1 server accepts interleaved topic blocks in Kafka
  Fetch v4–6. Distinct partitions keep request order and byte priority.
  True duplicate keys still get error 42.
  [Java and RF1 compatibility checks](https://github.com/mingley/partitionline/blob/0429837cff4cef8408db4f1c7af3e2312666b7bf/docs/evidence/perf/rf1-split-fetch-20261216/README.md)
- The consumer validates the two lengths together for small null-key
  records and keeps the existing timestamp, offset and framing checks. First delivery
  improved on some batched workloads. Full-scan and p99 results varied.
  [Raw results, comparisons and replay](https://github.com/mingley/partitionline/blob/0429837cff4cef8408db4f1c7af3e2312666b7bf/docs/evidence/perf/short-records-20261216/README.md)
- Admin transaction listings reuse authenticated connections while a
  coordinator loads and reconnect when a broker moves. Each listing
  still refreshes broker membership. Admin shutdown signals all sockets
  before waiting for any one of them. [Routing checks and timings](https://github.com/mingley/partitionline/blob/26116e72e4819679a431a8bdd1a18e41002b3a5f/docs/evidence/perf/admin-list-transactions-20261216/README.md)
- The experimental RF1 server now rejects oversized CreateTopics v2–4
  batches with policy error 44 before writing any topic. Both Kafka's
  partition and metadata record limits apply to validation and creation.
  [Batch sizing and wire checks](https://github.com/mingley/partitionline/blob/26116e72e4819679a431a8bdd1a18e41002b3a5f/docs/evidence/perf/rf1-create-topics-20261216/README.md)
- Consumer polls now reuse small per-topic metrics tables. Metadata
  refreshes keep a single preferred partition inline and look up leader
  epochs once per topic in each pass. [Fetch timings and limits](https://github.com/mingley/partitionline/blob/5a226a04b907aa3e8509705c2a50a03be586865b/docs/evidence/perf/rf1-fetch-poll-20261216/client/README.md)

- RF1 operators can opt into Apache Kafka's ListOffsets v1–3 handling
  with `--list-offsets-mode kafka`. Fragmented topics share one response
  and each repeated partition returns error 42 once. Embedded routers
  offer `with_list_offsets_mode`. Both default to `legacy` to preserve
  0.2.0 clients that request two bounds together.
  [Migration guide](docs/broker-operations.md#listoffsets-mode)

- Concurrent first sends on one producer now share fresh topic metadata.
  The wait still counts against the original deadline. On Apache 4.4.0,
  bursts of 32 sends finished sooner at the median. Per-record p99 still
  exceeded Java's in both runs. [Results and replay](https://github.com/mingley/partitionline/blob/159b9583e49ce7aaad6912e177581c6d853a738a/docs/evidence/perf/cold-producer-20261216/README.md)
- The classic group client [shares one encoded subscription](https://github.com/mingley/partitionline/blob/6bd64bfbc2c482301518436ff4c0e6590d639b75/docs/evidence/perf/join-subscription-reuse-20261216/README.md)
  across assignors and member-ID retries. The JoinGroup wire format is unchanged.
- The experimental RF1 `operator serve` listener now handles ApiVersions
  v5. Kafka 4.4 clients can check the cluster and broker IDs without
  retrying v4. Embedded profiles retain their existing versions.
  [Java compatibility checks and discovery timings](https://github.com/mingley/partitionline/blob/6bd64bfbc2c482301518436ff4c0e6590d639b75/docs/evidence/perf/rf1-discovery-20261216/README.md)
- Multi-group Admin offset listings now reuse live connections with
  OffsetFetch v10. Each call still resolves current topic IDs and group
  coordinators. A split batch releases the cached remote connection so it
  can reach the other brokers.
  [Four-group benchmark and routing tests](https://github.com/mingley/partitionline/blob/8e8d9abf62e831562ab3a927e9e096b40eb27e81/docs/evidence/perf/admin-offset-batch-20261216/README.md)
- The experimental RF1 broker inlines two per-entry checks when serving
  Fetch. Warm reads improved on the tested histories. First reads were
  inconclusive and one 1 MiB p99 increased.
  [Fetch timings and controls](https://github.com/mingley/partitionline/blob/8e8d9abf62e831562ab3a927e9e096b40eb27e81/docs/evidence/perf/rf1-fetch-connection-20261216/README.md)
- The source checkout now locks `getrandom` 0.4.4 consistently across the
  client, broker, schema companion, benchmarks, fuzz and interoperability
  projects. The public API and minimum Rust version are unchanged.
- The broker, schema, benchmark and interoperability lockfiles that used
  yanked Serde 1.0.229 packages now select 1.0.230.

### Fixed

- RF1 CreateTopics v2–4 now reserves a normalized topic name only when
  that topic succeeds. An invalid `a.b` with zero partitions no longer
  blocks a valid `a_b` in the same request. [Apache comparison and restart checks](https://github.com/mingley/partitionline/blob/8b843388b7fb70ef8215346cc5775ad51e4da217/docs/evidence/perf/rf1-create-topics-20261216/README.md#when-one-topic-fails-validation)
- `Consumer::fetch` now counts paused records against `buffer_memory`
  when decoding short, uncompressed records in `read_uncommitted`.
  A batch that would exceed the remaining budget waits for space without
  advancing its fetch cursor. Repeated polls can skip decoding a checked
  batch while the same cursor is blocked. [Pause and resume checks, timings and ordinary drain tails](https://github.com/mingley/partitionline/blob/c0fe274e1b6b849236033ab1829a5a4af2fdf162/docs/evidence/perf/consumer-paused-20261216/README.md)
- RF1 Fetch v4–6 now honors the requested wait on live partitions when
  other keys are missing. Requests with only missing keys still return
  immediately. Storage errors consistently map to error 6 through v5.
  [Apache Kafka comparison](https://github.com/mingley/partitionline/blob/5a226a04b907aa3e8509705c2a50a03be586865b/docs/evidence/perf/rf1-fetch-poll-20261216/README.md)
- Cancelling a producer close after it took ownership of the control tasks
  could leave some of them running. Shutdown now signals every task in a
  phase before waiting. In two 32-send runs, the median time from the last
  acknowledgement through close fell from about 12.7 to 6.4 ms.
  [Socket checks, transaction readback and timings](https://github.com/mingley/partitionline/blob/32d7aecdabc3e7757c4b6b4123acbf2c12fc0c81/docs/evidence/perf/cold-producer-20261216/close/README.md)
- `Admin::list_offsets` rejects duplicate results for a requested partition
  before retrying or sending the next selector. Admin and Consumer now
  track a single result per key without allocating a queue for each one.
  With 1,024 keys on RF1, both medians fell. Tail results varied.
  [Client controls and repeat](https://github.com/mingley/partitionline/blob/f6f44cb84dd9bfe51b1553e03da4db09b9312169/docs/evidence/perf/rf1-list-offsets-20261216/client/README.md)
- `Admin::list_offsets` can now ask for multiple offsets on one partition
  without triggering Kafka error 42. The client splits repeated keys across
  requests, preserves input order and shares one timeout across all rounds.
  [Apache and RF1 results](https://github.com/mingley/partitionline/blob/159b9583e49ce7aaad6912e177581c6d853a738a/docs/evidence/perf/cold-producer-20261216/README.md#repeated-offset-queries)
- A classic consumer can now finish joining while Kafka loads its group
  coordinator. During initial JoinGroup, errors 14–16 trigger bounded
  backoff within the original request timeout. The client keeps any
  assigned member ID. Authorization and fencing errors still stop the join.
- Consumer group `leave` and `unsubscribe` now cancel a pending background
  coordinator lookup. This avoids spending up to 250 ms waiting for a
  handshake during shutdown. A heartbeat already sent to Kafka still has
  time to return a new member ID before the client leaves.
- The experimental RF1 broker refuses startup if partition files remain
  without their catalog, or a catalog remains without its partition directory.
  The latter case previously let a producer receive an already acknowledged
  offset for a different record. The operator now also registers each partition
  journal before its first acknowledged write and refuses missing registered
  journals on restart. Keep a stopped pre-upgrade copy for rollback.

### Added

- The experimental RF1 server supports Kafka DescribeCluster v0–2.
  Check the cluster ID, controller and advertised broker with the new
  [read-only example](examples/describe_cluster.rs). The RF1 listener still
  has no separate controller endpoint, group coordinator or transactions.
- The experimental RF1 server accepts `--max-stores` and
  `--max-index-entries` to size partition storage within the existing disk
  and index limits. Defaults remain unchanged. The offline checksum command
  now supports larger directories. [Capacity and restart guidance](docs/broker-operations.md#limits)

- The experimental broker's `operator snapshot-checksum` reads stopped RF1
  serving data and verifies a restored copy against its original SHA-256
  digest. This detects mixed generations and a journal lost along with its
  registration.

### Performance

- RF1 reads check single-batch journal entries directly and retain the
  existing payload checksum and record-count checks. Raft catch-up now
  checks both the wire and in-memory limits before copying records.
  [Fetch measurements and limits](https://github.com/mingley/partitionline/blob/17d40c6827f60af15d4f97d305b10c032b66ff87/docs/evidence/perf/fetch-framing-20261216/README.md)

- Classic group joins now yield while building their subscription indexes and
  writing large partition arrays. In a two-million-partition release build,
  median first-poll time fell from 0.379 to 0.063 ms. For 65,536 owned
  partitions on one topic, complete encoding reached 82.23M entries/s
  versus 43.40M on the preceding client and 56.30M on Java. Java had the
  lower p99 on this input. Shuffled ownership was 1.4% slower than preceding Rust.
  [Kafka 4.4.0 rebalance checks, per-input rates and tails](https://github.com/mingley/partitionline/blob/3501f9538f9b48bf6f506fc1d3917309d44bde89/docs/evidence/perf/group-subscription-20261204/README.md)

- RF1 Fetch reads indexed journal windows at their known length and reuses
  initialized memory between refills. Each full Fetch of six Java-written
  histories needed nine physical reads, down from 18, with identical response
  bytes and offsets. The fresh-history median reached 1,125,069 verified
  records/s versus 548,375 on Apache Kafka 4.4.0. The interval against
  preceding RF1 included a tie.
  [External readers, latency tails, recovery and raw observations](https://github.com/mingley/partitionline/blob/3e209646486ed542a5734caf332db1054331c948/docs/evidence/perf/rf1-window-reads-20261204/README.md)

- The experimental broker buffers RF1 journal recovery and reuses the record
  payload allocation. On two partitions containing 311,296 records, median
  launch to the first verified Fetch fell from 104.65 to 28.95 ms. End-to-end
  restart and consumption of every record fell from 209.67 to 128.93 ms.
  Forced process termination after acknowledgement preserved both new offsets.
  [Measured tails, corruption checks and reproduction](https://github.com/mingley/partitionline/blob/3a6e4f9bbdcdb56e0bea1a7787c3d75c4160e0c1/docs/evidence/perf/rf1-catchup-20261204/README.md)

- Ordinary RF1 Fetch keeps complete verified journal entries together within
  the page and watermark. With a fixed Rust consumer on single-record 1 MiB
  pages, the median rose from 1,708,719 to 2,001,656 records/s. Apache
  measured 1,976,795, within the comparison's uncertainty. The original
  fresh Java-written/Python-verified scan reached 1,121,588 records/s on
  the current broker and 516,383 on Apache in six matched rounds.
  [Complete throughput, latency and verification results](https://github.com/mingley/partitionline/blob/38afbc3b0181fdb18415998cf3119eae3ae06ca6/docs/evidence/perf/rf1-journal-readback-20261204/README.md)

- The broker sends short Kafka response tails immediately on accepted TCP
  connections. Ordinary RF1 Fetch coalesces small, adjacent flat-journal
  entries into reads of up to 32 KiB. Each returned entry still passes its
  on-disk header, checksum and Kafka offset checks. The plaintext TCP
  listener writes large responses in bounded 64 KiB chunks.
- Standalone release builds of the experimental RF1 broker use ThinLTO and
  one codegen unit. The Linux x86-64 operator shrank from 3,664,304 to
  2,648,184 bytes. On a fixed 4,500-record single-record-batch history, the
  Java reader's median with 1 MiB pages rose from 1,715,674 to 1,923,345
  verified records/s. In six balanced rounds of fresh Java-written readback,
  the median was within 2% of the previous build.
  [All throughputs, tail latencies and reproduction](https://github.com/mingley/partitionline/blob/4a0468a042e678f885d868b085f8774ba00df82a/docs/evidence/perf/rf1-release-profile-20261204/README.md)

## [0.2.2] - 2026-12-16

### Added

- `ConsumerGroup::join_consumer_with_assignor` selects a server-side
  assignor for KIP-848 groups on joins and rejoins. The verifiable
  consumer accepts `--group-remote-assignor` and `group.remote.assignor`.
  [Rust and CLI guidance](docs/guide.md#consumer-groups)

### Fixed

- Initial KIP-848 joins retry transient coordinator errors 14–16 within
  the original deadline, preserving the member identity and assignor.
- Failed or cancelled consumer handshakes request immediate socket
  retirement, even if the async runtime stops polling the idle watcher.
- `ConsumerGroup::leave` and `ConsumerGroup::unsubscribe` stop the background
  heartbeat task before adopting a rotated member ID or sending the leave
  request, preventing an in-flight heartbeat from racing past leave on the
  coordinator. JoinGroup member decoding and share acquisition range scans
  yield at finer strides to stay within the 80 ms responsiveness budget.

- Producer retries that start a new batch now count time since the original
  enqueue toward `linger`. A retriable error after a full linger could
  previously make the record wait through a second interval. Retry backoff,
  throttling and delivery deadlines still apply.

- Classic sticky and cooperative-sticky groups balance eligible owners
  across topics. A mixed Rust/Java group that previously settled at 6/2
  now settles at 4/4 while preserving revocation and committed resume offsets.
  [Kafka 4.4.0 assignment, wire and coordinator-move checks](https://github.com/mingley/partitionline/blob/aaaf371819b96c72d7060667de5fff94ec87b3be/docs/evidence/perf/sticky-balance-20261205/README.md)

### Performance

- Consumer Fetch reuses checked batch headers. On a loopback Fetch v12
  fixture, median verified scans improved 1.08–1.12× with one record per
  batch. Larger batches showed no clear scan gain and p99 varied.
  [Workloads and tail measurements](https://github.com/mingley/partitionline/blob/17d40c6827f60af15d4f97d305b10c032b66ff87/docs/evidence/perf/fetch-framing-20261216/client/README.md)
- Capped single-partition consumers validate eligible contiguous multi-record
  Fetch pages before first delivery and construct records in smaller windows.
  On a committed RF1 scan with 64 records per batch and 8,192 per poll, first
  delivery fell from 16.82 to 3.01 ms. The full scan rose from 6.97M to 10.98M
  verified records/s. Both isolation levels are covered.
  [Workload, latency tails, peer comparisons and controls](https://github.com/mingley/partitionline/blob/93ed934b8bcd63b4c580763c5671abd8c36704b0/docs/evidence/perf/poll-window-20261204/README.md)

- A committed consumer can read an ordinary, wholly stable uncompressed
  batch directly when its payload fits the retention budget. This removes
  an intermediate record vector for eligible short-key, headerless batches.
  [Fixed-broker measurements against previous Rust, Java and librdkafka](https://github.com/mingley/partitionline/blob/7667de83256cbe5f68e0e18c6dfcd022ff561179/docs/evidence/perf/stable-fetch-20261204/README.md)

- The Rust consumer moves a single assigned partition's decoded page into
  its empty queue and uses the byte count from decoding. On the RF1 batched
  1 MiB workload with an 8,192-record cap, median first delivery fell from
  21.93 to 16.81 ms. [Throughput, first-delivery and tail measurements](https://github.com/mingley/partitionline/blob/737b8a7cd9c3f83da456900f44efebc29191d042/docs/evidence/perf/first-delivery-20261204/README.md)

- Bound the buffered Rust consumer's partition-run scan by `max_poll_records`
  and allocate once for the records a poll can return. A 32-partition RF1
  catch-up with the cap set to eight inspected 4,096 queued runs versus 67,584
  on the preceding client. The public consumer verified each offset and value.
  [Capped consumer throughput, p99 and pause/resume checks](https://github.com/mingley/partitionline/blob/bd258491e92cf4bd3304369e8ec9d4cb0dabfb0a/docs/evidence/perf/consumer-drain-20261204/README.md)

- A long-lived `Admin` reuses its authenticated bootstrap and up to one remote
  coordinator when reading named consumer-group offsets with OffsetFetch v10.
  Each listing resolves fresh topic IDs and coordinator placement. Listing
  all offsets moves selected decoded metadata into the result and preserves
  partition errors, last-entry handling and leader epochs. On a 64-partition
  Apache Kafka 4.4.0 group the packaged client rose from 16,752 to 72,443
  verified offsets/s locally and from 9,407 to 58,416 on a remote RF2
  coordinator. Java reached 32,286 and 27,065 in the same comparisons.
  [Public API throughput, p99, coordinator moves and actual wire requests](https://github.com/mingley/partitionline/blob/221ccabd7cb122c2fc4ae36a560528a77d908e37/docs/evidence/perf/admin-live-coordinator-20261204/README.md)
- Keep the freshly authenticated bootstrap connection and its negotiated API
  versions after an idle or SASL session expires during a named v10 offset
  listing. Later calls reuse it while continuing to resolve current metadata.
  On Apache 4.4.0 RF2 the 64-partition median rose from 3,861 to 39,866
  verified offsets/s. Java reached 17,017.
  [SASL_SSL reproduction, throughput and tails](https://github.com/mingley/partitionline/blob/85d1dd0c8343b47b6d527677f8b13f0457154ec3/docs/evidence/perf/admin-sasl-renewal-20261204/README.md)

- Ordinary read-uncommitted Fetch applies the Kafka timestamp type and leader
  epoch as it delivers short-key records. It reads the checked batch in place
  and retains shared values. Header-bearing and compressed batches continue
  through the full decoder. The 400-round matched comparison on RF1 with
  single-record batches and 1 MiB pages measured 2,467,404 records/s, up
  from 2,296,380 on the preceding build.
  [All eight workloads, tail latency and real-client results](https://github.com/mingley/partitionline/blob/4e9ee62fa65b8e0895e48e01d9391253b5bd4856/docs/evidence/perf/fetch-delivery-20261204/README.md)

- Consumers with `max.poll.records` move consecutive records from a
  partition together. Buffered polls account for delivered payload bytes by
  topic as they drain the queue. Poll limits, arrival order, paused
  partitions and header-inclusive buffer charges are preserved.

## [0.2.1] - 2026-11-20

### Fixed

- Read-committed consumers respect the last stable offset when compaction
  preserves a batch end above its remaining data. An explicit seek beyond
  that boundary waits for the broker. The consumer also handles record
  offsets that extend past their batch’s declared end.

- Retained consumer batches keep the Fetch response's high watermark. After
  a memory-limited poll, a subsequent poll delivers offsets below that
  watermark. Offsets at or above it become eligible when a new broker response
  advances the watermark.

- Kafka share acknowledgements now include the final offset when an indexed
  acquisition range ends at `i64::MAX` on a scan boundary. The client yields
  during large disjoint range scans and walks the ordered index without
  allocating temporary key buffers. A live Apache 4.4.0 history verified
  8,200 records, 4,104 redeliveries and group progress after broker restart.
  [Share acknowledgement tests and measurements](https://github.com/mingley/partitionline/blob/229a76756ea710c2ea3fe955ed192d70e7e67d9d/docs/evidence/perf/share-ack-routing-20261204/README.md)

- A fragmented Kafka response can pass between the foreground reader and the
  idle socket watcher. Both now follow the same length prefix across reads.
  This prevents healthy TCP and TLS connections from closing and retrying
  when Fetch responses arrive in several pieces.

- Cancelling a manual consumer assignment while it scans a large buffered
  delivery queue preserves the order and availability of records for other
  partitions. Retrying the assignment and fetching returns those records.
  Repeated cancellation now keeps decoded and framed byte charges consistent.
  Cancelling `assign_many` during Metadata keeps the previous assignment,
  position, topic ID and leader epoch.
- Group polling uses less stack when a Fetch overlaps a periodic offset
  commit. Both requests still run concurrently. The change preserves manual
  commits, timeout behavior and which delivered offsets are eligible.
- Producer batch selection preserves queued records, their order, and their
  accounting when canceled during the queue scan, and retains staged partition
  groups across cooperative yields.
- Producer partition reservation yields after at most 8,192 partition visits in
  mixed-topic batches so sibling tasks stay responsive.
- Produce acknowledgment indexing and response validation yield after 2,048
  partitions during wide requests.
- TLS connections use any already-installed process `CryptoProvider` or fall
  back to a per-config `ring` provider instead of installing a process-global
  default provider (`install_crypto_provider()` remains unchanged for callers
  that explicitly opt in).
- Release workflow checks out the existing final tag and links GitHub release
  notes to the registry, API docs, and changelog.

### Performance

- Admin replica log directory moves keep only failed partitions in their
  response index. An all-success response needs no error map allocation.
  Callers still receive a result for every requested replica in input order.
- Producer queue selection reuses its input allocation when all records stay or
  all move. Mixed selections visit the predicate once per record and retain
  order. Large DeleteAcls responses yield every 1,024 matches or filter rows.
- Producer batch admission computes batch size and maximum timestamp in a
  single pass.
- Independent-block LZ4 batch decompression decodes directly into the bounded
  output buffer (falling back to `FrameDecoder` for linked blocks, checksums,
  dictionaries, or malformed frames), avoiding per-frame scratch buffers.

### Changed

- Updated lockfile dependencies (`crc32c` 0.6.9 and `sha2` 0.11.1). The
  client, broker and schema crate archives now resolve `pin-project-lite`
  0.2.19. The previous locked version, 0.2.17, was yanked.

### Tests

- Checked Produce wire bodies across v3–v13, ListOffsets v1–v11, and Metadata
  v13 against pinned Apache Kafka SDKs.
- Fixed a `/proc/<pid>/fd` teardown `PermissionError` race in the resource-soak
  driver and added bounded retries with peer caching for Maven Central
  conformance downloads.

## [0.2.0] - 2026-11-13

Major protocol, performance, safety, and API milestone (3,750+ commits since
`v0.1.0`). Earlier intermediate working notes are preserved in the
[2026-10-30 archive](https://github.com/mingley/partitionline/blob/02ce806d7ea4970897d51604e71e6a1fa069ca4c/docs/plan/archive/unreleased-notes-20261030.md).

### Breaking

- **Minimum Supported Rust Version (MSRV):** Raised `rust-version` from `1.85`
  to `1.99` (build and validate with latest stable Rust).
- **Default gzip backend (`zlib-rs`):** Enabled `zlib-rs` by default
  (`default = ["zlib-rs"]`) with `flate2/runtime_detection`. `partitionline`
  continues to forbid `unsafe` in its own source, while `zlib-rs` uses SIMD and
  internal `unsafe` for gzip streams. Disable default features
  (`default-features = false`) to retain the `miniz_oxide` fallback
  ([`docs/gzip-backend.md`](docs/compression.md)).
- **`ConsumerConfig` public fields:** Added `buffer_memory: usize` (default
  32 MiB; caps retained Fetch record bytes across partitions and brokers) and
  `fetch_metadata_max_bytes: usize` (default 128 MiB; caps decoded per-response
  Fetch metadata). Prefer `ConsumerConfig::bootstrap(..)` builders or construct
  struct literals with `..Default::default()`.
- **Compact record & metadata types:**
  - `FetchedRecord.topic` and `ShareRecord.topic` now use `TopicName` (inline
    storage up to 23 bytes, heap `String` above 23 bytes; `Deref<Target = str>`,
    `as_str()`, and `PartialEq` with `str` / `String` remain available).
  - `FetchedRecord.key` now uses `Option<RecordBytes>` (inline up to 24 bytes,
    shared buffer above 24 bytes; `Deref<Target = [u8]>`).
  - `RecordMetadata.topic` now uses `Arc<str>` instead of `String`.
- **Metrics struct fields:** Added `throttle: ThrottleStats` to
  `ProducerMetrics` and `ConsumerMetrics`, and `reconnects: u64` to
  `ConsumerMetrics`. Add `..Default::default()` to exhaustive struct literals.
- **Protocol, codec, and share types:**
  - `protocol::admin::DescribeLogDirsResult` adds `is_cordoned: bool` for
    DescribeLogDirs v5 (`DescribeLogDirsResult::new` defaults it to `false`;
    `with_cordoned` sets it; v1–v4 decode `false`).
  - `protocol::admin::ListTransactionsRequest` adds `state_filters`,
    `producer_id_filters`, `duration_ms`, and `transactional_id_pattern` (v2).
  - `AcknowledgeType` adds `Renew` for share-group acquisition lock renewal
    (KIP-1222).
  - Enabling optional `feature = "zstd"` adds `Compression::Zstd` and
    `ProducerConfig.zstd_level`.
- **Shutdown, pagination, and error display:**
  - `Producer::close` and `Producer::close_timeout` now return errors observed
    by their initial `flush` after attempting worker shutdown, rather than
    suppressing non-timeout flush errors. Keep checking per-record `send`
    results.
  - High-level `Admin::describe_topic_partitions` rejects detected non-adjacent
    cursor repeats with a non-retriable `Error::Protocol` (raw page requests
    remain available).
  - `Error::Closed` formats as `"client closed"` on all paths; match `Error`
    variants and [`Error` categories](docs/api-stability.md#error-categories)
    rather than `Display` strings.

### Performance

- **Lazy Fetch batch decompression & compressed retention:** Fetch responses
  frame and CRC-check record batches on arrival, deferring decompression and
  record decoding until a batch fits within `ConsumerConfig::buffer_memory` and
  retaining excess framed batches per partition instead of re-downloading them.
  On gzip overfetch benchmarks, lazy decompression reduced real-broker consume
  CPU/record by 70% (15.11 µs → 4.49 µs, +50% records/s) and peak RSS by 77%
  (1,334 MB → 308 MB), and cut null-broker `nb-fetch-gzip-overfetch` allocated
  bytes/record by 89% and peak RSS by 68% ([`docs/guide.md`](docs/guide.md)).
- **SIMD gzip (`zlib-rs` + runtime CRC detection):** Default `zlib-rs` with
  runtime PCLMULQDQ/AVX2/ARM-CRC detection increased gzip compression
  throughput by +29% to +75% and decompression throughput by +15% to +99% on
  JSON/text cells across arm64 and x86_64 while lowering callgrind instruction
  counts by 21–50% ([`docs/gzip-backend.md`](docs/compression.md)).
- **Reduced per-record allocations:** Inline `TopicName` (≤23 B) and
  `RecordBytes` keys (≤24 B), shared `Arc<str>` `RecordMetadata.topic`, bounded
  initial batch decode reservations, producer payload compaction on admission,
  and returning fetched batches without per-record cloning when no
  `ConsumerInterceptor` is configured.
- **Incremental Fetch sessions (v7–v18):** Consumers maintain one incremental
  Fetch session per active broker on Fetch v7–v18 (full-Fetch fallback on
  v4–v6), transmitting only changed and forgotten partitions on steady-state
  polls (shrinking a 128-partition unchanged Fetch v17 request from 4,268 B to
  25 B).
- **Cooperative yielding on large collections:** Protocol encoders/decoders,
  metadata indexes, and producer/consumer/group/share/transaction/admin batch
  walks yield every 8,192 elements so caller deadlines and sibling Tokio tasks
  stay responsive without altering wire bytes
  ([`docs/resource-contract.md`](docs/resource-contract.md#deadlines-and-long-lists)).

### Added

- **Optional pure-Rust `zstd` codec (`feature = "zstd"`):** Bounded Zstandard
  compression (levels 1–19, default 3 via `ZstdLevel` and
  `ProducerConfig::zstd_level`; Produce v7+ gate) and decompression (64 MiB
  window/output ceiling, 1,024-frame cap, dictionary rejection) via `zstd-rs`,
  verified across 150 bidirectional Rust/Java/librdkafka codec cells
  ([`docs/zstd-spike.md`](docs/compression.md)).
- **Kafka 4.x wire protocol support:**
  - **Produce v13:** Topic UUID encoding from Metadata v10+ with per-request
    identity snapshots, `UNKNOWN_TOPIC_ID` metadata refresh within the delivery
    deadline, v3–v12 name-based fallback, and v12/v13 transactional Produce
    when finalized `transaction.version >= 2` and EndTxn v5 are negotiated.
  - **Fetch v18 & leader hints:** Per-broker Fetch v4–v18 negotiation, KIP-951
    `CurrentLeader` and `NodeEndpoints` fast leader-cache updates on Produce
    v10+ and Fetch v12+/v16+, `DivergingEpoch` truncation seeks, and KIP-1166
    replica high-watermark sidecar codecs.
  - **Offsets & initialization:** ListOffsets v1–v11 including
    `OffsetSpec::earliest_pending_upload` (`-6`, KIP-1023), OffsetCommit and
    OffsetFetch v10 with topic UUIDs plus typed `OffsetClient` /
    `OffsetOptions`, InitProducerId v0–v6, Metadata v0–v13, and GROUP
    FindCoordinator v0–v6.
- **Groups, KIP-848, Share groups, and Streams:** KIP-848 signed-byte nullable
  assignment markers, unchanged-assignment heartbeats, and fencing recovery;
  KIP-932 / KIP-1222 share-group `ShareAcquireMode`, acquisition lock renewal
  (`AcknowledgeType::Renew`), and topic-ID validation; caller-driven
  `StreamsClient` heartbeats and `Admin::describe_streams_groups` (Streams v0,
  explicit `allow_unstable`).
- **Admin & partitioning additions:** `Admin::elect_leaders`,
  `describe_quorum`, `add_raft_voter` (v0–v1), `remove_raft_voter`,
  `alter_partition_reassignments_with_options` (v1 replication-factor guard),
  `list_transactions_with_options` and `list_transactions_by_broker_with_options`
  (v2 `transactional_id_pattern`), DescribeLogDirs v5 `is_cordoned`, and opt-in
  `StickyPartitioner` (`ProducerConfig::partitioner`).
- **Broker quota throttling:** Produce v6–v13 and Fetch v8–v18 honor broker
  `throttle_time_ms` mutes per broker within caller delivery, poll, and close
  deadlines while unmuted brokers and buffered records continue progressing,
  tracked in `ThrottleStats`.

### Changed

- **Transactional error & recovery contract:** Operation-specific Apache error
  tables classify retryable, abort-required (`TRANSACTION_ABORTABLE`,
  `CONCURRENT_TRANSACTIONS`, `INVALID_TXN_STATE`, etc.), and fatal fencing
  (`PRODUCER_FENCED`, `INVALID_PRODUCER_ID_MAPPING`) outcomes, recovering via
  coordinator-authorized `InitProducerId` on classic coordinators or `EndTxn` v5
  on transaction v2 ([`docs/api-stability.md`](docs/api-stability.md)).
- **Configuration validation:** Constructor/connect checks reject multiple
  simultaneous raw SASL mechanisms, out-of-domain raw producer `acks`, negative
  consumer fetch bounds, empty bootstrap lists, and empty `group.id` before
  network I/O.

### Fixed

- **Consumer group & offset correctness:** Interval auto-commit commits only
  previously delivered offsets (never the batch being returned, prefetched
  records beyond `max_poll_records`, or on `leave`/`close`/`unsubscribe`);
  in-batch seeks filter earlier records; `auto.offset.reset=None` surfaces
  out-of-range without advancing; `ReadCommitted` clears aborted intervals on
  `ABORT` so subsequent committed transactions under the same producer ID stay
  visible; topic recreation drops stale buffered records.
- **Connection & coordinator safety:** Replacement sockets negotiate their own
  `ApiVersions` ranges before SASL authentication; name-based offset requests
  re-encode across coordinator version changes and reject unrepresentable fields
  or UUID downgrades before transmission; producer worker retirement closes
  admission before the final drain and retains worker/retry counts until
  callbacks and payload cleanup finish.
- **Buffer & codec accounting:** Fixed reservation sizing for reused and
  partially occupied encode/producer/share buffers, incremental reservation
  growth above 8,192 elements, and Java-matching malformed record-count and
  negative header-key error ordering.

### Security

- Enforced 128 MiB default decoded-metadata ceilings on Fetch and
  ConsumerGroupHeartbeat decoders (with explicit override helpers) to bound
  amplification from valid frames.
- Redacted `Sasl`, `OidcConfig`, and `TlsConfig` secrets in `Debug` output,
  omitted OIDC HTTP error bodies and raw OAUTHBEARER error payloads from
  `Display`, skipped `&self` in `tracing` spans, and bounded OIDC transient
  retries.
- Raised `tokio`, `rustls`, `rustls-webpki`, `webpki-roots`, `ctutils`,
  `hashbrown`, and SCRAM crypto dependency minimums past published advisories.

## [0.1.0] - 2026-09-04

First crates.io release baseline (publish via `docs/RELEASE.md` / tag `v0.1.0`).

### Added

- Kafka client: produce, fetch, classic groups, cooperative-sticky,
  KIP-848 consumer groups, KIP-932 share groups, transactions / EOS, and
  Kafka 3.x/4.x admin APIs.
- TLS via rustls (no OpenSSL); SASL PLAIN, SCRAM-SHA-256/512, OAUTHBEARER,
  OIDC client credentials.
- Compression: gzip, snappy, lz4 (zstd and Kerberos remain out of default
  features; see `docs/gaps.md` and `docs/zstd-spike.md`).
- Java-shaped builders and rustdoc naming matching Java client calls.
- Optional `tracing` feature (produce/fetch/poll/rejoin/txn spans).
- Examples: produce, consume, group, txn, eos, admin, tls, sasl, oauth, share,
  benches, interceptors, metrics (`FORMAT=prom`).
- Operator docs: guide, rdkafka migration, security, release policy,
  API stability, civilization plan.
- CI: mock tests (MSRV 1.85 + stable), clippy, audit, cargo-deny, `cargo package`,
  broker-smoke (Kafka 3.9.1 + 4.1.0), fuzz-smoke, latency-gate.
- libFuzzer targets under `fuzz/`; decode allocation DoS guards.
- TLS PEM parsing via `rustls-pki-types` (no archived `rustls-pemfile`).

### Fixed

- KIP-932 share groups on Kafka 4.1: join with a client Uuid member id, wait for
  a real heartbeat assignment (no zero topic id), decode null Assignment as
  INT8 `-1`, and use the group coordinator for membership. Share smoke needs
  `group.share.enable` and finalized `share.version=1`.

### Changed

- Lab A produce harness exits non-zero unless broker HW sum equals acked each run.
- Civilization/publish-ready gates verify a downstream crate can depend on the packed `.crate`.
- Release workflow accepts `workflow_dispatch` on an existing `v*` tag; rustdoc/`ci-docs` smoke is part of publish-ready.
- Fixed broken rustdoc `[Display]` intra-doc links (now `std::fmt::Display`).
- Cleared remaining unresolved rustdoc intra-doc links (module docs resolve in
  submodule scope; crate denies `rustdoc::broken_intra_doc_links`; `ci-docs`
  fails the gate if any reappear).
- CI: `dev/**` branch pushes run a single `branch-lite` job; full matrix on
  pull_request, `main`, and `workflow_dispatch` so scarce runners can finish.
- Lab A harness accepts `TOPIC=` as well as `KAFKA_TOPIC=`; STATUS notes a
  fresh unsigned latency-gate + HW==acked smoke sample (not a Suite HOLD lift).
- `scripts/check-installable.sh` probes crates.io for the Installable bar;
  ADOPTION notes Actions is stuck org-wide (`main` queued for hours).
- `ci-broker-smoke`: when Docker overlay fails but `$KAFKA_BOOTSTRAP` is already
  up, fall back to that broker automatically (same path as `SKIP_DOCKER=1`).
- Fuzz: Join/Sync/Heartbeat/OffsetCommit + ShareFetch decode targets; Lab A
  fetch integrity harness (`scripts/lab-a-fetch.sh`) requires consumed==seeded
  (unsigned; not a Suite HOLD lift).
- `examples/oauth` for OAUTHBEARER (unsecured JWT) and OIDC client-credentials;
  ADOPTION documents pinable `v0.1.0-rc.2` git install until crates.io lands.
- Broker smoke: Kafka CI matrix uses `apache/kafka:4.1.0`; Docker 4.x starts with
  share coordinator RF=1 and upgrades `share.version=1`; `REQUIRE_SHARE=1` fails
  the job if share cannot fetch records on 4.x. Civilization-check only counts
  broker smoke when the log contains `ci-broker-smoke: ok` (Docker soft-skips
  are not evidence).

### Security

- Reject array / tagged-field lengths that exceed remaining buffer bytes so
  malformed broker frames cannot force multi-gigabyte `Vec` allocations.

### Notes

- Not a drop-in for `rd_kafka_*` or rust-rdkafka types.
- Defaults that differ from Java: `auto.offset.reset=Earliest`,
  `allow.auto.create.topics=false`, shorter `delivery.timeout.ms` /
  `max.block.ms` (see README).
- Mock TLS fixtures use the `openssl` CLI (no `rcgen` / `time` in the graph).
