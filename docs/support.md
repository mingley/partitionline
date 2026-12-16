# Support matrix

This describes CI coverage for work on `main`. See the
[current results](STATUS.md#validation) and the
[published API docs](https://docs.rs/partitionline).

API changes follow the [0.x policy](api-stability.md). Cuts are described in
[RELEASE.md](RELEASE.md). Adopter steps are in [ADOPTION.md](ADOPTION.md).
Broader correctness, fault, and performance work stays in the
[task queue](https://github.com/mingley/partitionline/blob/8570b01da6693acbcaa66120c861c5fd689628c4/docs/plan/README.md).

The [2026-09-21 source audit](https://github.com/mingley/partitionline/blob/02ce806d7ea4970897d51604e71e6a1fa069ca4c/docs/audits/2026-09-21.md) reproduced five consumer
correctness cases at `cb7e97d`. Those cases are fixed in later source.
Apache 4.1.2, 4.2.1, and 4.3.1 have their own digest-pinned profiles. The
older 3.9.1 and 4.1.0 smoke runs are historical coverage.

## CI coverage

| Dimension | Configured scope | Evidence |
|---|---|---|
| Client release | Published 0.2.0, tagged 0.2.1, candidate 0.2.2 | [Release record](RELEASE.md) |
| Rust | Latest stable; `rust-version` minimum is **1.99** | Stable-only CI for the client, broker and schema companion. Older compilers are not supported. |
| Host OS (CI) | Linux (`ubuntu-latest`); native macOS (`macos-15`) and Windows (`windows-2025`) for mock/runtime and packed consumers | `.github/workflows/ci.yml`; KL08-05 / KL08-14 native default/tracing cells |
| Host arch (CI) | Linux `x86_64`; macOS `arm64`; Windows `x86_64` MSVC | Native compiler/runtime guards and retained platform reports |
| Brokers (current source) | Apache Kafka **4.1.2**, **4.2.1**, **4.3.1**; historical smoke on `apache/kafka:3.9.1` and `apache/kafka:4.1.0` | `broker-current` required profiles and separate `broker-smoke` history; [frozen image digests](../tests/conformance/current-broker-cells.json) |
| Default features | gzip through `zlib-rs`; TLS through rustls and Ring | `Cargo.toml` defaults + deny/audit lanes |
| Auth in smoke | SASL PLAIN / SCRAM / OAUTHBEARER + rustls TLS (when auth smoke runs) | `scripts/ci-auth-smoke.sh` (soft-skip without Java/Kafka unless `REQUIRE_AUTH=1`) |

## What the standalone broker accepts

The ordinary plaintext RF1 `operator serve` now advertises **eight** keys.
The 3 December 2026 capture showed seven before DescribeCluster was added.
That capture recorded 77 keys on Apache Kafka 4.4.0 and 75 on 4.3.1. [Complete listener comparison](https://github.com/mingley/partitionline/blob/efe52a2c0f48754e9c9b9a6a5ba463046f967474/docs/evidence/client/apache-4.4.0-20261203/wire-ranges.csv)

The listener columns report the advertised ranges. The client column gives
the versions available in source. Each connection negotiates the range shared
with its peer.
[Live version snapshots](https://github.com/mingley/partitionline/blob/985529e72bcbb8996f1667979f77989247682bd1/docs/evidence/perf/rf1-client-broker-20261203/api-versions.json) · [Client API and behavior coverage](gaps.md)

| API (key) | Partitionline client source | Apache 4.3.1 listener | Apache 4.4.0 listener | Partitionline RF1 listener | Use on RF1 |
| --- | --- | --- | --- | --- | --- |
| Produce (0) | 3–13 | 0–13 advertised | 0–13 advertised | 3–13 | Ordinary record batches, RF1 acknowledgments |
| Fetch (1) | 4–18 | 4–18 | 4–18 | 4–6 | Direct assignment, full fetch by topic name |
| ListOffsets (2) | 1–11 | 1–11 | 1–11 | 1–3 | Earliest and latest offsets |
| Metadata (3) | 0–13 | 0–13 | 0–13 | 0–13 | Topic discovery and partition leader |
| ApiVersions (18) | 0–4 | 0–4 | 0–5 | 0–5 | Version negotiation and v5 cluster and node ID checks |
| CreateTopics (19) | 0–7 | 2–7 | 2–7 | 2–4 | Local RF1 topics |
| DeleteTopics (20) | 0–6 | 1–6 | 1–6 | 1–6 | Local topic deletion |
| DescribeCluster (60) | 0–2 | 0–2 | 0–2 | 0–2 | Cluster ID, one live broker and controller, optional operations mask |

On 16 December 2026 the [Rust discovery example](../examples/describe_cluster.rs)
and Java Admin 4.1.2, 4.2.1, 4.3.1 and 4.4.0 reached key 60 v2.
The earlier RF1 build made Java 4.4.0 retry ApiVersions at v4. The Python
binding for librdkafka 2.16.0 reported matching cluster data using Metadata
v10. This tests a separate path. [Interop checks](https://github.com/mingley/partitionline/blob/17d40c6827f60af15d4f97d305b10c032b66ff87/docs/evidence/client/discovery-assignor-20261216/README.md)

The current `operator serve` accepts ApiVersions v5 directly. On bootstrap,
omit both IDs. After discovery, send both IDs from Metadata. A partial pair
returns INVALID_REQUEST (42). A mismatch returns REBOOTSTRAP_REQUIRED (129).
This check does not authenticate either peer. Java 4.4.0 Admin, Producer
and Consumer used one negotiation per connection in the
[live comparison](https://github.com/mingley/partitionline/blob/6bd64bfbc2c482301518436ff4c0e6590d639b75/docs/evidence/perf/rf1-discovery-20261216/README.md).
The Rust client still sends v4. Automatic client recovery from stale IDs
remains open. Embedded `open_with_read_store` and the quorum listener keep
their v4 ceilings.

For RF1 CreateTopics v2–4, allow one metadata record per new topic plus
one per partition. Two ordinary topics can have at most 9,998 partitions
combined. A larger batch can fail with `POLICY_VIOLATION` (44) even in
validation mode. Split it before retrying. Local resource limits can be
lower. [Batch boundaries and Apache 4.4.0 wire comparison](https://github.com/mingley/partitionline/blob/26116e72e4819679a431a8bdd1a18e41002b3a5f/docs/evidence/perf/rf1-create-topics-20261216/README.md)

Inspect each topic result before retrying. If `a.b` has an invalid
partition count, a valid `a_b` in that request can still succeed. The
retry then reports `TOPIC_ALREADY_EXISTS` for `a_b`. RF1 still checks for
collisions between valid names that differ only by dots and underscores.
[Validation, creation and retry against Apache Kafka 4.4.0](https://github.com/mingley/partitionline/blob/8b843388b7fb70ef8215346cc5775ad51e4da217/docs/evidence/perf/rf1-create-topics-20261216/README.md#when-one-topic-fails-validation)

RF1 caps Produce, Fetch and ListOffsets at 1,024 partition entries per
request by default. For larger calls see [request limits and Fetch timeouts](broker-operations.md#request-limits-and-fetch-timeouts).
The listener can return empty before the requested maximum wait to
finish within the handler deadline.

With RF1 Fetch v4–6, a missing partition alone returns error 3 immediately.
If the request also includes a live partition, its `min_bytes` and
`max_wait_ms` still apply. Match replies by topic and partition. Apache
can return one topic in multiple blocks. RF1 accepts interleaved topic
blocks and keeps the input layout and byte priority. It still returns
error 42 for each copy of a repeated topic and partition pair.
[Java-generated requests on both brokers](https://github.com/mingley/partitionline/blob/0429837cff4cef8408db4f1c7af3e2312666b7bf/docs/evidence/perf/rf1-split-fetch-20261216/README.md) ·
[Long polls, append wakeups and remaining wire differences](https://github.com/mingley/partitionline/blob/5a226a04b907aa3e8509705c2a50a03be586865b/docs/evidence/perf/rf1-fetch-poll-20261216/README.md)

For `Admin::list_offsets`, you can request the earliest and latest offsets
of one partition in a single call. The client batches distinct partitions
by leader and sends repeated keys in later rounds within the same timeout.
Results follow input order. If a broker returns the same requested
topic-partition more than once in one response, Admin and Consumer report
a protocol error. [Response checks and client timings](https://github.com/mingley/partitionline/blob/f6f44cb84dd9bfe51b1553e03da4db09b9312169/docs/evidence/perf/rf1-list-offsets-20261216/client/README.md)

When writing a wire client, send each partition
only once per request. [Apache 4.4.0 rejects repeated keys with error 42](https://github.com/mingley/partitionline/blob/159b9583e49ce7aaad6912e177581c6d853a738a/docs/evidence/perf/cold-producer-20261216/README.md#repeated-offset-queries).
The RF1 listener defaults to `legacy` so the published 0.2.0 client
can still request both bounds together. With `--list-offsets-mode kafka`,
the broker combines topic fragments and returns error 42 once per repeated
key. [Compare both modes with Apache and the two Rust clients](https://github.com/mingley/partitionline/blob/999d4f12308af464977d8ce0b0204ccd6b72200c/docs/evidence/perf/rf1-list-offsets-20261216/README.md).

Apache 4.3.1 lists Produce v0 for negotiation compatibility with older
librdkafka clients. Its request schema begins at v3. The version table
describes discovery; checking error behavior and durable side effects at
both ends of each shared range still requires peer tests.
[Apache ApiKeys](https://github.com/apache/kafka/blob/4.3.1/clients/src/main/java/org/apache/kafka/common/protocol/ApiKeys.java) · [Produce schema](https://github.com/apache/kafka/blob/4.3.1/clients/src/main/resources/common/message/ProduceRequest.json)

Rust's Admin and round-trip examples create a topic, produce and fetch by
offset on the standalone listener. An independent librdkafka 2.16.0 producer
and assigned consumer checked acknowledged RF1 data after a single missing
journal was restored. The operator process test also checks an abrupt exit
after acknowledgment. Use the stopped-snapshot digest to check a restored
generation before startup. [RF1 backup and restore](broker-operations.md#back-up-and-verify-a-stopped-kafka-server)

Apache's Java 4.3.1 client checked contiguous offsets and full payloads for each timed
run. On Apache, the current-broker profiles below additionally exercise
consumer groups and transactions. The RF1 listener omits the group coordinator,
transaction and SASL APIs, including JoinGroup (Apache v0–9), OffsetCommit
(v2–10), EndTxn (v0–5) and SaslAuthenticate (v0–2).
[Local setup](../README.md#run-the-client-and-broker-locally) · [Peer measurements](https://github.com/mingley/partitionline/blob/985529e72bcbb8996f1667979f77989247682bd1/docs/evidence/perf/rf1-client-broker-20261203/README.md)

### What remains unqualified

The [broker qualification matrix](https://github.com/mingley/partitionline/blob/17d40c6827f60af15d4f97d305b10c032b66ff87/tests/conformance/broker/compatibility.json)
tracks 444 broker feature cells and 24 client interoperability cells across
three pinned Apache releases. It marks 456 blocking and 12 inapplicable.
Blocking includes checks that have yet to run. A successful request or a
matching wire version alone cannot clear that requirement.

## What a current broker profile checks

KL01-10 runs the three current broker distributions at source `8bec4f2` in
[CI run 36869103809](https://github.com/mingley/partitionline/actions/runs/36869103809).
Each cell is one fresh Linux x86_64 broker, replication factor 1. It checks
admin calls, 16 produced records, a manual consumer, one-member classic,
cooperative, and KIP-848 groups, share accept and close, and a transaction
that commits output and offsets with a hidden abort sentinel. Rust checks
identities, offsets, timestamps, and payloads. The pinned Java CLI reads both
histories and checks four groups' committed offsets and zero lag. A missing
API or a disabled required feature fails the profile. The commit marker is
observed within five seconds, without running the transaction again.

Two-member classic cooperative-sticky groups with different subscriptions
completed planned offsets-leader moves on Apache 4.4.0 with RF2/minimum ISR 2.
Both Rust and Java used FindCoordinator v6, JoinGroup v9, Heartbeat v4
and SyncGroup v5. Rust used OffsetCommit/OffsetFetch v10 and Java used v9.
Both brokers remained online. The standalone RF1 operator still omits group
coordination. [Ownership, wire versions and verified offsets](https://github.com/mingley/partitionline/blob/aaaf371819b96c72d7060667de5fff94ec87b3be/docs/evidence/perf/sticky-balance-20261205/README.md#live-ownership-and-coordinator-movement)

Classic cooperative-sticky JoinGroup used subscription metadata v3 on Kafka
4.4.0 in the 0.2.2 candidate check. The external coordinator reported the
preceding generation and all four owned partitions after an enforced
rebalance. Rust and Java then subscribed to a second topic and committed
all eight partition offsets. Coverage here is one member per group.
[Actual subscription bytes, commits and runnable clients](https://github.com/mingley/partitionline/blob/3501f9538f9b48bf6f506fc1d3917309d44bde89/docs/evidence/perf/group-subscription-20261204/README.md)

KL01-17 runs source `9404187`. The retained evidence is
[KL01-17.json](https://github.com/mingley/partitionline/blob/80b4c78a4399ed5cfc68c7a3cb14046f008e9d78/docs/plan/evidence/KL01-17.json).
The Apache 4.1.2 lane also runs the
[frozen live scenario](../tests/conformance/verifiable-live-profile.json):
both Rust adapter binaries, one fresh partition, 25 null-key decimal values,
and a Java CLI check of every record plus committed offset 25 and lag 0.
Each attempt keeps its source SHA, compiler, image, streams, and failures.
This is one producer and consumer scenario. It is not the full ducktape suite
or the full SDK case registry. The earlier mock-only case is historical.

The three live Kafka profiles passed at the 0.2.0 tag and on
[`bbc087a0`](https://github.com/mingley/partitionline/actions/runs/44678700295). Each profile uses default features inside the same
single-broker topology. Areas outside these profiles include

- Multi-broker HA, rebalance churn, or share lock expiry
- Crash and fencing
- External auth
- A live broker on macOS or Windows
- Tiered storage
- Performance

## Platform lanes

KL08-05 keeps native macOS arm64 results on `macos-15`: default and tracing
runtimes, TLS mock paths, and packed-crate consumers. The recorded hosted runs
passed. Current CI uses latest stable Rust only. Broker and performance
qualification stay on Linux.

macOS needs Xcode command-line tools, Python 3.11 or newer, and Homebrew Bash
5 or newer and OpenSSL 3 on `PATH`. Apple Bash 3.2 cannot run the package and
documentation scripts' empty arrays under `set -u`. OpenSSL only mints
ephemeral mock certificates. It is a test executable, not a crate dependency.
The lane records the OS, architecture, compiler, OpenSSL, Bash, and Python
versions. Those runs apply to the sources they recorded.

KL08-14 keeps native `windows-2025` x86_64 MSVC results: default and tracing
runtimes, public TLS mock paths, and packed consumers. The recorded hosted
runs passed at source `5b02bc5`. Current CI uses latest stable Rust only.
Windows live-broker, external auth, and performance runs are not qualified.

Windows needs MSVC C build tools for Ring, native 64-bit Python 3.11 or newer
in UTF-8 mode (`PYTHONUTF8=1`), Git Bash 5 or newer, and OpenSSL 3 on `PATH`.
The driver maps the scripts' `python3` calls to setup-python's `python.exe`
and records that certificate tool. A cross-build, WSL, a skipped runtime, or
a compile-only result does not qualify this cell.

## Not promised

Each row names its KL05-01
[feature-registry](../tests/conformance/features.json) entry where one exists.
The registry also records independent qualification gaps. Platform and
production qualification stay separate.

| Item | Status | Registry |
|---|---|---|
| Kerberos / GSSAPI | Not in default features; no CI promise | `auth.sasl_gssapi` (`missing`) |
| zstd | Optional bounded encoding/decoding with `zstd-rs`; default dependencies unchanged | `codecs.zstd.decode/encode/wire_helper` (`present`, finite qualification) |
| Schema Registry as part of this crate | Outside core; unpublished companion has bounded read-only lookups/cache and Protobuf indexes with a caller-selected codec. Applications select Avro/JSON serializers explicitly. | `schema_ecosystem.registry_client/cache/protobuf` (`present`, companion scope); `avro/json_schema` and generic `wire_framing` (`present`, bounded offline qualification) |
| Multi-broker chaos / HA proof | KL-03 still open | `manual_consumer.fetch` (`partial`); heartbeat/throttle scheduling `partial` |
| OIDC token lifecycle | Application-owned `OidcTokenManager` supports refresh; shared connection-open caching has bounded idle retention. Broader connection renewal qualification remains separate. | `auth.sasl_oidc_refresh`; see [security](security.md#token-acquisition-and-lifecycle) |
| Sticky unkeyed partitioner | Current source has opt-in `StickyPartitioner`; round-robin remains the default. Independent qualification is in progress (KL05-10). | `producer.sticky_partitioner` is a stale `missing` registry entry pending reconciliation. |
| Signed Suite HOLD / Lab A | **Unsigned** — Suite HOLD remains | — (qualification gate, not a feature entry) |
| macOS Intel / other host architectures | May build; no CI support promise for these cells | — (CI dimension, not a feature entry) |
| Every Kafka API version | Demand-led (KL-05); see [gaps.md](gaps.md) | `producer.v13_wire` (`present`); `manual_consumer.v18_wire` (`present`) |

## What recent source adds

These notes describe the working source. They do not by themselves qualify a live multi-broker deployment.

### Wire behavior added in current source

| Area | What the source does | What is not qualified |
|---|---|---|
| Produce v13 | Topic ids. Checked against Apache 4.1.2, 4.2.1, and 4.3.1 serialization, live Java decode, topic recreation, a frozen identity snapshot, missing ids, delivery-budget retries, and the v3–v12 fallback. Transaction version 1 stays at Produce v11. Finalized `transaction.version` of 2 or higher, with EndTxn v5, enables v12 and v13. That choice is fixed when the producer starts. | A live multi-broker deployment |
| ListOffsets v1–v11 | Includes earliest pending upload, `-6`. An unsupported selector or isolation level is rejected before the request. The deadline covers metadata, connect, negotiation, the RPC, and retries. [Consumer retry backoff and leader lookup tests](https://github.com/mingley/partitionline/blob/f2fa8f0d5592ce66572667c0eaac3d3b0adaabe0/docs/evidence/perf/consumer-leader-lookups-20261216/README.md) | A live tiered-storage deployment and the pending-upload boundary |
| ListTransactions v0–v2 | Complete and per-broker listings. A nonempty ID pattern requires v2. [Fresh discovery, socket reuse, retries and address changes](https://github.com/mingley/partitionline/blob/26116e72e4819679a431a8bdd1a18e41002b3a5f/docs/evidence/perf/admin-list-transactions-20261216/README.md) | Live multi-broker transaction recovery |
| Metadata v0 and GROUP FindCoordinator v0 | Spoken. A named v0 metadata request requires automatic topic creation. Missing controller, UUID, and rack fields keep their sentinels. The current Java Metadata builder refuses v0. | |
| OffsetCommit and OffsetFetch v10 | The high-level Admin and group APIs resolve topic names to UUIDs for v10. Older wire versions encode names. The typed `OffsetClient` can require a UUID and refuses a coordinator without v10. Planned coordinator moves and post-idle SASL_SSL reads passed on Apache 4.4.0 RF2. [Named offset listings, versions and TLS evidence](https://github.com/mingley/partitionline/blob/85d1dd0c8343b47b6d527677f8b13f0457154ec3/docs/evidence/perf/admin-sasl-renewal-20261204/README.md) | Abrupt coordinator loss during a live request, concurrent group changes and credential rotation |
| DescribeLogDirs v1–v5 | `IsCordoned` appears at v5. Older versions default it to false. One ApiVersions RPC is inside that broker hop's deadline. A struct literal needs `is_cordoned`. The constructor defaults it to false. | Live v5 broker behavior |
| Streams v0 | Caller-driven heartbeats and typed Admin descriptions, including caller order and duplicates. Failures are reported per group. This client has no Streams engine, and the broker has no Streams coordinator. | A Streams runtime |

### Quorum admin

`Admin` has `elect_leaders`, read-only `describe_quorum`, `add_raft_voter`,
and `remove_raft_voter`.

| Piece | Behavior |
|---|---|
| RemoveRaftVoter | Version 0 only |
| AddRaftVoter | Negotiates v0 or v1 |
| Default acknowledgement | Waits for a committed voter set. v0 has no other mode. |
| `ack_when_committed: false` | A local append. Requires v1. A v0-only broker is rejected before I/O. Success is not committed membership. |
| Java's public options | Expose cluster id only. The false mode is a Rust extension. |
| Routing | Broker forwarding. One deadline covers voter, directory, and cluster checks. Addition also checks named endpoints. Removal has no TimeoutMs field. |
| What is checked | Independent Apache v0 fixtures and mock v1 responses |
| What is not checked | A live delayed commit, a real membership change, or a direct controller bootstrap |

A lost response can leave membership ambiguous. Inspect the quorum before
another change. A production membership change needs an operator-approved
procedure.

### Published client and candidate

The 0.2.2 candidate adds faster capped consumer delivery to the tagged
0.2.1 source. From published 0.2.0, this includes the fragmented-response
fix, producer cancellation and bounded reservation work in 0.2.1.
[Patch notes and registry status](RELEASE.md#022-release-notes)

It requires Rust 1.99 or newer. See the [migration guide](migrate-from-rdkafka.md)
for API changes and examples.

The 0.x caller contract for error categories (retryable, abort-required, fatal, unsupported, timeout, ambiguous delivery) and for public config fields is in [api-stability.md](api-stability.md). Match error categories, not `Display` text. Build configs with the builders, or with `Default` plus overrides.

Report vulnerabilities privately. See [security.md](security.md). Credential `Debug` redaction is documented there. It does not replace the live credential-lifecycle matrix (KL06-06), which is still pending.

### Upgrades

Prefer a patch release for fixes. A breaking change to a Stable surface bumps `0.MINOR`. See [RELEASE.md](RELEASE.md) and [api-stability.md](api-stability.md). Combinations listed above as unsupported may change while the crate is on 0.x. They will not be advertised as supported in this matrix. Rolling back a production cut is the operator’s job. Release rehearsal covers partial-release recovery without publishing (`scripts/rehearse-partial-release.sh`).

### Still open for KL-08

Does **not** close KL-08. Still open: two independent adopter 24-hour and 7-day records, traffic-shadow promotion, and an operator-approved rollback proof under production SLOs. The [adopter exercise template](adopter-exercise.md) is blank. Filling it in is how a run becomes evidence. The template itself is not evidence.

### Quotas and incremental fetch

No live quota deployment is claimed. Admin, heartbeat, and group quotas
are separate from Produce and Fetch.

| Path | Versions the client delays | Versions left to the broker | What a positive wait uses |
|---|---|---|---|
| Produce | v6–v13, every connection to that broker | v3–v5 | The existing delivery deadline and close budget |
| Fetch | v8–v18, per broker, timed from response completion | v4–v7 | The poll long-poll and the original request budget. Wakeup and caller cancellation interrupt it. |

`ProducerMetrics.throttle` and `ConsumerMetrics.throttle` are fixed-size
snapshots of requested time. A negative Produce throttle is invalid and is
counted, not applied. While one Fetch peer is muted, other brokers and
buffered records keep delivering. Peer tests cover isolation, in-flight
acknowledgements, reconnection, version boundaries, zero and negative
durations, a discarded response at the buffer cap, expiry, cancellation,
and shutdown. The Apache Java 4.3.1 Fetch scheduling reference is executed
separately. No throughput improvement is claimed.

| Fetch behavior | What is true |
|---|---|
| Sessions | One broker-local session on v7–v18. v4–v6 sends a full fetch. |
| Checks | Partition and identity checks, bounded session-error recovery, assignment and topic-id changes, and a terminal close |
| 32-partition runner | One named reconnect reset and 65 exact Rust and Java records |
| Apache 4.3.1 handler | 80 state transitions, executed separately |
| Request size | Reduction is measured. Throughput, latency, and a sustained broker-fault result are not. |
| Fetch v18 | Replica high-watermark sidecars with strict lengths for known tags. Ordinary consumers omit the tag. Public partition layouts stay the same. Apache 4.1.0, 4.1.2, 4.2.1, and 4.3.1 serialize the same request bytes. A01–A05 regressions run at the observed v18. Replica acknowledgement and quorum commit are outside this codec. |
