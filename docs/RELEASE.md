# Releases

**Client 0.2.2 is on hold.** The `v0.2.2` tag points to `df7b4892`.
Both [Linux CI](https://github.com/mingley/partitionline/actions/runs/49723166177/job/153171333270)
and the [tag workflow](https://github.com/mingley/partitionline/actions/runs/49725010526/job/153177317984)
exceeded the 400 ms limit for leaving a group after a coordinator move.
The tag workflow stopped before publication. The pending lookup cancellation
fix is on `main` after that tag. Qualify the exact candidate before publishing.
[Release notes](../CHANGELOG.md#022---2026-12-16) ·
[Current release gates](STATUS.md#release-gates)

At `9c5262d0` the [client run](https://github.com/mingley/partitionline/actions/runs/49325683674)
reported a macOS SASL socket failure and an HTTP 429 fetching a Java zstd
prerequisite on Linux. The [broker run](https://github.com/mingley/partitionline/actions/runs/49325683762/job/151780748220)
timed out during five-peer observer admission. Recheck native Windows and
macOS, the unchanged 80 ms budgets, Java interoperability, observer recovery,
Cargo Deny and downstream packages on the exact candidate. Confirm registry
authorization before any publication. The experimental server is a separate
unpublished package.

The sticky assignment change passed live mixed-group and planned coordinator elections on Kafka 4.4.0.
The local no-default suite exceeded the producer acknowledgement responsiveness
budget once. That case also failed an isolated preceding-client replay.
[Exact assignment test scope and release signals](https://github.com/mingley/partitionline/blob/aaaf371819b96c72d7060667de5fff94ec87b3be/docs/evidence/perf/sticky-balance-20261205/README.md#test-and-release-scope)

At `bad32522` the root archive passed the Cargo publication dry run and
downstream builds with default, tracing, zstd and all features. On macOS
ARM64 the million-result AlterConfigs check took 97.25 ms against an 80 ms
limit. The hosted default-capabilities job reported an incomplete case
count. The full local default run passed all 93 cases and verified 234
Streams export files. Both hosted failures remain release blockers for that commit.
[macOS Admin failure](https://github.com/mingley/partitionline/actions/runs/47839519633/job/146699192049) · [Default-capabilities failure](https://github.com/mingley/partitionline/actions/runs/47839519640/job/146699191328)

The `v0.2.1` tag points to
`75986193`. Its release workflow passed source checks on 4 December 2026.
The registry reported that it had no Trusted Publishing configuration for
`mingley/partitionline`. Upload with the workflow's fallback credential then
returned HTTP 403. Publication requires a working registry authorization.
The 0.2.2 candidate bounds record construction before a capped first poll
on eligible Fetch pages. It preserves the last stable offset across compacted
batches, limits retained payload bytes and directly reads eligible stable
records with the default 32 MiB buffer. Rust, Java and librdkafka verified
open, aborted and committed offsets against Apache Kafka 4.4.0. The current
16-cell client matrix measures both isolation levels on two fixed brokers.
The 69× broker target and full production qualification remain open.
The patch is eligible for publication when its exact commit passes native
CI, packaged downstream profiles and registry authorization.
[0.2.2 performance evidence](https://github.com/mingley/partitionline/blob/93ed934b8bcd63b4c580763c5671abd8c36704b0/docs/evidence/perf/poll-window-20261204/README.md) · [Transaction compatibility](https://github.com/mingley/partitionline/blob/7667de83256cbe5f68e0e18c6dfcd022ff561179/docs/evidence/perf/stable-fetch-20261204/README.md) · [0.2.1 release job](https://github.com/mingley/partitionline/actions/runs/47252824225/job/144772599102)

The experimental broker candidate halved physical reads for the measured
short Fetch. Its default and all-feature packaged operators passed RF1
restart and corruption checks. The five-node Raft checkpoint test failed
once on one CPU and passed 24 isolated controls. The preceding hosted root
no-default-feature job exceeded the 80 ms Admin cancellation bound. A local
full replay recorded six other responsiveness failures. All seven affected
filters passed five isolated runs each. Keep aggregate native timing and
failover checks in release qualification.
[Broker evidence and exact test counts](https://github.com/mingley/partitionline/blob/3e209646486ed542a5734caf332db1054331c948/docs/evidence/perf/rf1-window-reads-20261204/README.md) · [Hosted Admin failure](https://github.com/mingley/partitionline/actions/runs/47422098571/job/145352996973)

Version 0.2.0 is published. The signed `v0.2.0` tag points to
`87eb1b824c97943207d3de36c6683402fe52d316`. CI passed on that commit and
the release workflow confirmed publication on 13 November 2026.
See the [release](https://github.com/mingley/partitionline/releases/tag/v0.2.0),
[CI run](https://github.com/mingley/partitionline/actions/runs/43431753659)
and [publish run](https://github.com/mingley/partitionline/actions/runs/43437873262).
An [external consumer check](https://github.com/mingley/partitionline/actions/runs/44410755330/job/135177924973)
compiled against the published 0.2.0 crate and verified its registry source
on Rust 1.100.0.

## Crates and versions

| Crate | Current publication state |
| --- | --- |
| `partitionline` | [0.2.0 on crates.io](https://crates.io/crates/partitionline/0.2.0). Tags 0.2.1 and 0.2.2 remain unpublished. |
| `partitionline-broker` | Experimental, `publish = false` |
| `partitionline-schema` | Companion under development, `publish = false` |

Qualify each crate before publishing it. The client release workflow publishes
only the root crate; changing a companion's `publish` setting does not add it
to that workflow.

Use latest stable Rust for builds and validation. `rust-version` in each
manifest records the minimum compiler accepted by Cargo; it is currently `1.99`.
Tested broker and platform combinations are listed in [support](support.md).

While the API is 0.x, breaking changes to stable public items and increases to
`rust-version` require a minor release. Additions and fixes can use a patch
release. Changes to [protocol helpers](api-stability.md) may use a patch if
the changelog describes them. [Client release history](../CHANGELOG.md)

## 0.2.2 release notes

**Producer retry fix.** A retried record at the head of a new batch keeps
its original enqueue time for `linger`. Applications using long linger
intervals can avoid a second batching delay after a retriable failure.
Backoff, quotas and delivery timeouts still apply. No configuration change
is required.

Classic sticky and cooperative-sticky group leaders now balance partitions
across topics with different subscriber sets. With four A and four B
partitions, a Rust member subscribed to A+B and a Java member subscribed
to A converge at 4/4. The previous Rust leader could settle at 6/2.
Cooperative transfers still wait for revocation. Both member arrival orders
resumed from the committed offsets after planned Apache coordinator moves.
[Reproduce assignment, ownership transfer and wire versions](https://github.com/mingley/partitionline/blob/aaaf371819b96c72d7060667de5fff94ec87b3be/docs/evidence/perf/sticky-balance-20261205/README.md)

Classic `ConsumerGroup` joins now build and order their owned partitions
cooperatively. In release builds the initial poll for two million owned
partitions fell from 0.379 to 0.063 ms. For a 65,536-entry ordered topic,
complete encoding was 1.89× preceding Rust. Twelve Rust and Java workflows
on Kafka 4.4.0 verified keys, values, generation, ownership and saved offsets.
The matrix includes the shuffled-input slowdown and Java's lower one-topic
p99. The feature uses the existing API and configuration. Two complete
no-default-features runs passed the new group checks but exceeded deadlines
in other paths. All 80 isolated replays of those five tests passed. Keep
the complete-suite failures in the release decision.
[Source, measurements and known gaps](https://github.com/mingley/partitionline/blob/3501f9538f9b48bf6f506fc1d3917309d44bde89/docs/evidence/perf/group-subscription-20261204/README.md)

A capped `Consumer::fetch` on an eligible, single-partition multi-record
page verifies all wire data before delivery and builds records for two polls
at a time. Applications keep their existing configuration. On committed RF1
with 64 records per batch and a cap of 8,192, median verified throughput
rose from 6.97M to 10.98M records/s. First delivery fell from 16.82 to
3.01 ms. Java reached 4.96M records/s and 4.34 ms in that workload.
[16-cell consumer comparison, tail latency and runnable checks](https://github.com/mingley/partitionline/blob/93ed934b8bcd63b4c580763c5671abd8c36704b0/docs/evidence/perf/poll-window-20261204/README.md)

Applications using `ConsumerConfig::max_poll_records` can keep their existing
settings. A poll stops inspecting buffered partition runs once it has enough
deliverable records. Large drains allocate room for their actual result in
one step. On the 32-partition RF1 replay with a cap of eight, median throughput
was 1,125,876 records/s for the candidate, 1,323,022 for the preceding
client and 189,584 for Java. The matrix includes verified offsets, pause
and resume, poll tails and timeouts from published 0.2.0.
[Reproduce the capped Kafka consumer comparison](https://github.com/mingley/partitionline/blob/bd258491e92cf4bd3304369e8ec9d4cb0dabfb0a/docs/evidence/perf/consumer-drain-20261204/README.md)

The share consumer now routes long acknowledgements across fragmented
acquisitions without allocating temporary key buffers. The inclusive final
offset is preserved even at `i64::MAX`. Eight windows on one Apache Kafka 4.4.0 share group
verified 8,200 accepted records interleaved with 4,104
redeliveries. An independent Java member rejoined after broker restart.
Ordinary 1,024-record windows reached 199,798 records/s versus Java's
101,786 and previous main's 210,723. In the larger tail repeat the two Rust
builds tied within uncertainty. The client API and the wire versions it
negotiates are compatible with the preceding candidate.
[Share acknowledgement compatibility, release evidence and reproduction](https://github.com/mingley/partitionline/blob/229a76756ea710c2ea3fe955ed192d70e7e67d9d/docs/evidence/perf/share-ack-routing-20261204/README.md)

Applications that monitor lag by group can keep one `Admin` and use
`list_all_consumer_group_offsets` or `list_consumer_group_offsets`.
For Kafka OffsetFetch v10 the client reuses its authenticated bootstrap
and at most one remote coordinator, resolving the current topic UUID
and coordinator for each listing. `Admin::close` closes both. The client
also avoids copying selected decoded metadata and preserves duplicate,
epoch and partition-error handling.

On Apache 4.4.0 with 64 committed offsets, the candidate reached 72,443
verified offsets/s locally and 58,416 with a remote RF2 coordinator.
Previous main reached 16,752 and 9,407. Java reached 32,286 and 27,065.
The candidate passed 1,440 measured listings across six workloads. All five
client processes followed two planned coordinator moves. A separate source
run had higher Rust p99 than Java in two cells. Both runs used plaintext.
[Package identity, all five clients, tail latency and protocol qualification](https://github.com/mingley/partitionline/blob/221ccabd7cb122c2fc4ae36a560528a77d908e37/docs/evidence/perf/admin-live-coordinator-20261204/README.md)

Idle and authenticated group monitors keep the newly negotiated bootstrap
connection after renewal. A five-second idle period on Kafka SASL_SSL with
a 3.5-second SASL session previously led to 60 bootstrap connections over
30 later calls. The candidate made zero additional connections during
those calls. At 64 partitions it verified 39,866 offsets/s versus 3,861
on the preceding main and 17,017 on Java. Java had lower p99 at 16
partitions. Remote plaintext p99 still warrants a larger repeat.
[Reproduce the archive, expired-session workload and socket counts](https://github.com/mingley/partitionline/blob/85d1dd0c8343b47b6d527677f8b13f0457154ec3/docs/evidence/perf/admin-sasl-renewal-20261204/README.md)

Applications using `Consumer::fetch` or group polling with
`max.poll.records` receive buffered records more efficiently. The client
moves consecutive records from the same partition together and charges
topic metrics for the records delivered in that poll. Existing offsets,
record ordering, pause/resume behavior and buffer limits apply. The upgrade
requires no API, configuration, broker or protocol-version changes.
[Changelog](../CHANGELOG.md#022---2026-12-16)

Ordinary read-uncommitted Fetch now uses the framed Kafka bytes directly
for short-key records and records the batch timestamp type and leader epoch
on delivery. An archive repeat on RF1 single-record 1 MiB pages improved
verified throughput 7.45% over the preceding main build. Its p99 fell from
9.02 to 7.32 ms. RF1 single-record 64 KiB p99 rose from 5.55 to 6.00 ms
with an interval spanning a tie. Both servers and every measured client
appear in the release comparison.
[0.2.2 single-pass decoder, fixed-server comparisons and tails](https://github.com/mingley/partitionline/blob/4e9ee62fa65b8e0895e48e01d9391253b5bd4856/docs/evidence/perf/fetch-delivery-20261204/README.md)

The 0.2.2 archive completed 240/240 matched scans on Apache and RF1.
On the RF1 batched 1 MiB history its median reached 3,741,329 verified
records/s. The independent 200-round comparison still found a higher
single-record 64 KiB p99 on RF1. The archived measurement includes
the full Java and native librdkafka comparisons and reproduction commands.
[0.2.2 performance evidence](https://github.com/mingley/partitionline/blob/32bc95ecdb3cb531541d61370a1895f5f37da410/docs/evidence/perf/capped-consumer-20261204/README.md)

The same 0.2.2 executable was also exercised against the updated RF1
operator and Apache Kafka 4.4.0 with a fixed broker for each comparison.
The repeat records rates against the originally pinned and contemporaneous
published 0.2.0 medians, Java and native librdkafka, with timeout counts.
[Five-client release comparison](https://github.com/mingley/partitionline/blob/38afbc3b0181fdb18415998cf3119eae3ae06ca6/docs/evidence/perf/rf1-journal-readback-20261204/README.md#compare-clients-with-the-broker-fixed)

## Standalone broker release preparation

Check clients that request both offset bounds for one partition before
opting into `--list-offsets-mode kafka`. The published 0.2.0 client
requires separate calls in this mode. The default remains `legacy`.
[Operator migration guide](broker-operations.md#choosing-listoffsets-behavior-for-operator-serve)

The RF1 operator adds `--max-stores` and `--max-index-entries`. Existing
defaults stay at 64 stores and 65,536 index entries per journal. The offline
checksum command covers all supported store counts without extra flags.
Preserve the serving options on restart and check the [capacity table](broker-operations.md#capacity)
before changing a directory with existing data.

The local RF1 quickstart recovered the first acknowledged value after a
forced process exit. Apache's Java client verified both offsets after the next
write. The separate Raft test cluster still needs investigation of a five-node
election timeout after a second partition. The single-node operator has no
replicated serving mode. [Failover checks and open work](https://github.com/mingley/partitionline/blob/7cff622cf0880d6f31ee01dd55c339b818cf41af/docs/plan/next-work.md)

The source-only 0.1.0 operator includes bounded journal reads for ordinary
RF1 Fetch. It verifies disk headers, payload checksums and offset ranges for
each entry, preserves scan and page bounds, and supports existing journal
files. The default and all-feature broker suites passed 832
and 980 cases respectively, with four ignored in each. The fixed-reader
matrix verified 12,960 scans. The 1 MiB single-record Java and Rust throughput
intervals include a tie with Apache. Two of nine p99 point estimates stayed
higher in the follow-up and every interval included a tie. Both feature
profiles installed from the archive, rejected a metadata downgrade and
restored the original journal and status from backup. The default release
operator uses ThinLTO and one codegen unit.

The broker remains `publish = false`. Its registry milestone requires a
declared support scope and a publishing workflow. The root 0.2.2 candidate
uses its own source, archive and native CI gates.
[Operator and real-client release evidence](https://github.com/mingley/partitionline/blob/38afbc3b0181fdb18415998cf3119eae3ae06ca6/docs/evidence/perf/rf1-journal-readback-20261204/README.md)

## 0.2.1 release notes

The group polling fix needs no configuration changes. The default Cargo
features and minimum Rust version (1.99) carry over from 0.2.0. Producers
retain queued records across
cancellation and yield during large reservation scans. Group consumers use
less stack when Fetch overlaps an interval commit. Manual consumers retain
buffered records for unaffected partitions when an assignment is cancelled
during queue pruning and retried. Decoded records and retained Fetch frames
keep their exact byte charges across cancellation. If an application's
`assign_many` is cancelled waiting for Metadata, it can still inspect its
previous assignment and position. TLS uses the application's
installed provider when present. Admin replica log directory moves avoid
building an error index for successful results. DeleteAcls yields during large
responses, and producer queue selection reuses homogeneous batches. Batch sizing and
independent-block LZ4 decoding reduce intermediate work. The changelog
lists dependency and wire fixture changes. Applications already using
`partitionline = "0.2"` can
select the patch through their lockfile after publication.
[Changelog](../CHANGELOG.md#021---2026-11-20) · [API stability](api-stability.md)

Applications can receive large or fragmented Kafka responses without the
idle reader closing a healthy connection between reads. This patch requires
no application changes. In 32 traced Apache scans of 4,500 records, the
previous main opened 110 TCP connections and the candidate opened 32. Each
scan verified every payload and offset.
[Framing fix, matched reader results and reproduction](https://github.com/mingley/partitionline/blob/6f8c4bef5907ec95cc2c8dec4e1c981674d12f89/docs/evidence/perf/client-fetch-pages-20261203/README.md)

A separate Apache 4.4.0 smoke verified Admin topic creation, a Produce/Fetch
round trip and independent visibility of a committed Rust transaction. The
pinned release matrix exercises broader behavior on 4.1.2, 4.2.1 and 4.3.1.
[4.4.0 observations](https://github.com/mingley/partitionline/blob/efe52a2c0f48754e9c9b9a6a5ba463046f967474/docs/evidence/client/apache-4.4.0-20261203/README.md)

The patch milestone is a green exact-commit main CI, including the native
Windows auto-commit regression, a verified client archive with four consumer
feature profiles and a successful release rehearsal. Registry confirmation
belongs to the subsequent publication step. Benchmark results and production
qualification are tracked independently. The broker recovery fixes ship in
the source checkout. At `9ddf4057`, both default and all-feature
installations from the broker archive refused missing journals and mixed
snapshot checksums, then passed restored offset and value readback with librdkafka. Its first crate release still needs a defined support
scope and its own publication workflow.
The source broker now streams journal recovery for existing RF1 stores. The
installed candidate passed independent Java readback after forced termination
and refused corrupted complete entries. Operators can reproduce 24 clean
restarts per build with the retained stopped stores. Qualifying cold storage,
power loss and replicated service remains part of the broker milestone.
[Operator recovery, supported versions and matched benchmark settings](https://github.com/mingley/partitionline/blob/3a6e4f9bbdcdb56e0bea1a7787c3d75c4160e0c1/docs/evidence/perf/rf1-catchup-20261204/README.md)

The schema companion has a separate archive and qualification track.
[Validation status](STATUS.md) · [Broker recovery](broker-operations.md)

## Prepare the candidate

1. Fix open release blockers and run default and all-feature tests, formatting,
   strict all-target Clippy, rustdoc, and package-consumer checks on the
   candidate. Retain failed and skipped cases. A focused passing test does not
   replace a failed full suite.
2. Ensure `Cargo.toml` and `Cargo.lock` match the target `X.Y.Z` version and
   that [`CHANGELOG.md`](../CHANGELOG.md) has a dated `## [X.Y.Z]` section
   documenting API migrations, feature defaults, and the compiler requirement.
   Verify installation snippets (`0.2` for the `0.2.x` series) and packaged
   documentation links (`scripts/check-package-docs.py` and
   `scripts/check-doc-examples.py`). Keep production and performance claims
   within recorded evidence.
3. Commit and push the candidate to `main`. Require successful `ci` for that
   exact commit, then validate the packaged crate with
   `scripts/ci-crate-consumer.sh` and `scripts/ci-publish-ready.sh`.
4. Rehearse interruption recovery without publication:

   ```sh
   bash scripts/rehearse-partial-release.sh --self-test
   bash scripts/rehearse-partial-release.sh --run target/release-rehearsal
   ```

The rehearsal uses local substitutes. Its success does not establish a real
registry upload, authentication, index confirmation or release-note creation.

A failed capability run prints the affected suites, verified pass counts,
test names for failed or ignored cases, and any failed commands. To read
the same summary from a downloaded `client-capabilities-report` artifact,
extract its `validation.json` and run the following from the repository root.
The command exits 1 for a failed report and 0 for a passing report.

```sh
python3 -B scripts/client-capability-cases.py path/to/validation.json
```

## Publish

Use the canonical publisher from a clean `main` checkout:

```sh
DRY_RUN=1 bash scripts/owner-cut-release.sh
bash scripts/owner-cut-release.sh
```

A real cut requires exact-commit green CI, package-consumer evidence, a final
`X.Y.Z` version, and registry authentication. `DRY_RUN=1` rehearses actions;
it does not publish. The script uses local publication when a registry token
is available, or pushes the matching final tag for
[release.yml](https://github.com/mingley/partitionline/blob/9f35f0a9d171855b93c8f9cd5f629495ba1e70a8/.github/workflows/release.yml). Set `PUBLISH_LOCAL=0` to use
the workflow explicitly. The workflow supports crates.io Trusted Publishing
and a `CARGO_REGISTRY_TOKEN` fallback.

For manual dispatch, enter the existing tag in `vX.Y.Z` form. The workflow
checks that the tag points to the checked-out commit and matches the package
version. The GitHub release uses that tag and links to the registry, API docs
and changelog. The [rehearsal](https://github.com/mingley/partitionline/actions/runs/44411669796)
passed 31 offline scenarios and checked out the existing 0.2.0 tag by its
full ref. The later [release test run](https://github.com/mingley/partitionline/actions/runs/44414059916)
passed the full 122-test suite and the rehearsal after updating the test
count and workflow mutation for the new tag selection step. The
[intermediate CI run](https://github.com/mingley/partitionline/actions/runs/44412321206)
retains those two failures.

The CI gate checks every required main-push job and the conformance artifact for
the same run and attempt. A rerun of only failed jobs may omit previously
successful jobs or the current-attempt artifact. When that evidence is
incomplete, start a new CI workflow dispatch on main so the full workflow gets
a new run ID. Artifacts from older runs or attempts do not qualify.
GitHub run and artifact checks are separate API reads; a new run or rerun can
start while a release is being checked.

The workflow serializes publication with the `release-publish-lock`
concurrency group and does not cancel an upload in progress. Already-published
versions are skipped on re-entry. The obsolete `first-publish.yml` workflow is
retired. Do not bypass failed checks with `ALLOW_RED_MAIN=1` or a non-main
publication override.

## Confirm the release

Confirm that crates.io's API and sparse index expose the new version, compile
an external consumer against it, and verify the matching Git tag and GitHub
release notes. Update installation and migration examples to the version
actually published. `scripts/day1-after-publish.sh` performs these follow-up
checks and documentation updates; inspect its result before reporting success.

Keep retries idempotent: resume index confirmation or release-note creation
for an existing version without uploading a different archive under that
version. The [archived guide](https://github.com/mingley/partitionline/blob/02ce806d7ea4970897d51604e71e6a1fa069ca4c/docs/plan/archive/release-0.1.0.md) records the older
first-publication procedure and its evidence links.
