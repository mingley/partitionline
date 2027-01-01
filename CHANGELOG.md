# Changelog

All notable changes to this project are documented here.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to the 0.x policy in [`docs/RELEASE.md`](docs/RELEASE.md).

## [Unreleased]

### Changed

- Each socket read or write now moves up to 256 KiB instead of 8 KiB. On a test
  broker that answers at once, the producer sends 1 KB records about 80% faster
  and 100-byte records about 17% faster. Against Apache Kafka on the same
  machine, the broker is the limit and the difference is within noise.
- A producer worker that loses its connection always puts its records back in
  the order they were sent.
- A group member that lost its coordinator asks every bootstrap server for the
  new one before it leaves. Before, it sometimes asked only the first.
- A request that cannot be encoded, for example because the broker is too old
  for one of its fields, no longer closes the connection.

### Deprecated

- The three `*_cooperative` record-batch encoders in `protocol::records`. Call
  the function without the suffix, or `write_record_batch_scratch` for
  `write_uncompressed_batch_cooperative`.

## [0.3.0] - 2027-01-01

Coming from 0.2.0? Versions 0.2.1 and 0.2.2 were tagged but never published, so
read their sections below too.

### Breaking

- The public `*_cooperative` functions in `partitionline::protocol` and
  `partitionline::group` are gone. Call the function without the suffix. The
  cooperative record-batch encoders in `protocol::records` are unchanged.

### Added

- The [`describe_cluster`](examples/describe_cluster.rs) example prints the
  cluster ID, controller and brokers.

### Changed

- **Producer speed.** Queued records are copied and allocated far less, and LZ4
  frames are written in place. With 100-byte records, one connection and Apache
  Kafka 4.4.0 on a 4-core Linux machine, the producer went from 1,060,000 to
  2,530,000 records per second, and from 860,000 to 1,820,000 with LZ4.
  Single-record latency did not change.
- **Producer throughput.** The producer no longer visits every queued record
  for each batch. With a full 32 MiB buffer against the experimental broker, 3
  million 100-byte records went from about 420,000 to 1,070,000 records per
  second. When the broker replies at once and the queue stays short, worker CPU
  falls about 20%, but a single sending thread that is already saturated is
  about 5% slower.
- **Producer latency.** The producer sends new records while an earlier request
  is unacknowledged. Before, `max_in_flight` had no effect below saturation.
  Request timeouts now run from each send.
- Concurrent first sends on one producer share one topic metadata request.
- **Consumer throughput.** When one broker leads every assigned partition, the
  consumer requests the next records while it decodes the current ones. Reading
  3 million 100-byte records from the experimental broker went from about
  3,430,000 to 4,860,000 records per second. 1 KB records did not change. The
  consumer opens a second connection to that broker once more records are
  waiting.
- The consumer decodes large uncompressed batches without repeating the first
  8,192 records, skips duplicate leader lookups, and reuses its per-topic
  metrics tables.
- Consumer offset lookups count time spent queued against the original
  deadline, wait the configured backoff between retries, and keep the results
  of partitions that already finished.
- Admin transaction listings and multi-group offset listings reuse open
  connections. Admin shutdown signals every socket before waiting for any.
- Classic group joins build large subscriptions without blocking other tasks,
  and encode a subscription once instead of once per assignor.

### Fixed

Producer:

- `Producer::send_all` no longer slows down with the square of its input. On a
  test broker that answers at once, 30,000 records took 55 seconds. They now
  take 0.04 seconds.
- A record can no longer wait up to the 30-second request or delivery timeout
  before it is sent. This happened rarely, when the linger time ran out in the
  moment between two of the worker's checks and no later record arrived.
- An idempotent producer no longer loses records when a connection drops or a
  broker restarts under load. A retried batch could wait for its delivery
  timeout, be overtaken by newer ones, or fail because the starting broker did
  not know the topic yet. Later records then failed with
  `OUT_OF_ORDER_SEQUENCE_NUMBER`.
- Retried records no longer fail with `QueueFull` when many are waiting.
- An idempotent producer works again after an outage longer than
  `delivery_timeout`. Before, every later record for a partition with a timed-out
  batch failed. A metadata timeout from the outage could also fail every later
  send.
- Idempotent sequence numbers wrap after 2,147,483,647 records to one partition
  instead of stopping there.
- When a broker no longer knows an idempotent producer (Kafka 2.4 and older
  report this), the producer restarts only the affected partition. Before, a
  record on another partition whose answer had been lost could be stored twice,
  and records in flight could be stored out of order.
- A broker rejection for one partition no longer fails the other requests in
  flight on that connection. Those records could be reported as failed although
  the broker had stored them.
- With idempotence on, a batch rejected with `OUT_OF_ORDER_SEQUENCE_NUMBER`
  because an earlier batch is still being retried is now retried too. So is a
  batch sent before the producer epoch was bumped.
- Records are retried when the broker disconnects while a reply is due, or
  during linger. They could fail with `Error::Closed`.
- `Producer::metrics_async` could lose part of a topic's running totals when an
  acknowledgement arrived during the snapshot.
- Cancelling a producer close could leave background tasks running.

Consumer and groups:

- A KIP-848 group member always acknowledges a new assignment. If a poll applied
  one while a heartbeat was in flight, the acknowledgement was dropped and the
  coordinator kept waiting for it.
- Dropping a `Consumer::fetch` future, for example in a timeout or `select!`,
  could skip records that were decoded but never returned.
- `Consumer::fetch` counts paused records against `buffer_memory` for short,
  uncompressed records.
- Offset lookups above 1,024 partitions on one leader recover from a dropped
  connection.
- A classic consumer finishes joining while Kafka is still loading its group
  coordinator (errors 14 to 16).
- `leave` and `unsubscribe` cancel a pending coordinator lookup, which could
  delay shutdown by up to 250 ms.
- An auto-commit that comes due in the middle of a poll no longer delays Fetch.

Admin:

- `Admin::list_offsets` accepts several offset queries for one partition. Kafka
  used to reject them with error 42.
- `Admin::list_offsets` rejects duplicate results for a partition.

### Experimental broker

The broker is not on crates.io. These changes are in this repository only.

- **Added:** DescribeCluster v0 to v2, ApiVersions v5, `--max-stores`,
  `--max-index-entries`, `--max-request-partitions` (1 to 4,096),
  `--list-offsets-mode kafka` ([guide](docs/broker-operations.md#listoffsets-mode))
  and `operator snapshot-checksum`, which checks a restored copy.
- **Pipelined Produce requests share a disk sync.** With 16 one-record requests
  outstanding, one connection went from about 5,900 to 22,000 requests per
  second, and median latency from 2.8 to 0.7 ms. Authenticated and
  quota-limited connections are unchanged. Custom handlers opt in with
  `Handler::PIPELINED_PRODUCE`.
- **Faster Fetch, request reads and restart.** Fetch reads the journal in larger
  windows. On two partitions with 311,296 records, launch to first verified
  Fetch fell from 105 to 29 ms.
- **Data safety:** the broker refuses to start when partition files or their
  catalog are missing. A producer could previously receive an offset that was
  already acknowledged for a different record. Keep a stopped copy from before
  the upgrade if you may roll back.
- **Fixed:** Fetch v4 to v6 accepts interleaved topic blocks and honors the
  requested wait when other partitions are missing. Long empty Fetches return
  before the handler deadline. CreateTopics v2 to v4 rejects oversized batches
  before writing, and a failed topic no longer blocks a similar name.

## [0.2.2] - 2026-12-16

Tagged but not published to crates.io.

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

Tagged but not published to crates.io.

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
