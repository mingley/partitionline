# partitionline-broker

Experimental Kafka broker components. This crate is under development and is
not published (`publish = false`).

The crate includes:

- TCP request framing, connection limits, and shutdown handling.
- ApiVersions, Metadata, DescribeCluster, CreateTopics, DeleteTopics,
  Produce, Fetch and ListOffsets on the ordinary RF1 listener.
- Checksummed journals, segmented partition logs, retention, and compaction.
- Metadata quorum state and Raft replication components.
- Optional TLS, SASL, OIDC, and compression support. SASL session
  renewal stays off until a listener calls `with_reauthentication`.
  The rules are in [SASL reauthentication](https://github.com/mingley/partitionline/blob/e7c6e3cca0deb18e406ac4da4e4ae899834993e5/docs/sasl-reauthentication.md).

The single-node `operator serve` listener uses `metadata::Router::open_rf1`.
It accepts ApiVersions v0–5. Java 4.4 can connect without a v4 retry and
check the cluster and broker IDs on later connections. Error 129 tells
the client to bootstrap again. The embedded `open_with_read_store` profile
keeps its v4 ceiling. [Wire cases, Java checks and timings](https://github.com/mingley/partitionline/blob/6bd64bfbc2c482301518436ff4c0e6590d639b75/docs/evidence/perf/rf1-discovery-20261216/README.md)

When creating many RF1 topics, count one metadata record per new topic
plus one per partition. CreateTopics v2–4 checks for at most 10,000
requested partitions and 10,000 records before writing. A batch with
two new topics and 9,999 partitions returns error 44. Split it and
check the local catalog limits. [Tested boundaries and wire examples](https://github.com/mingley/partitionline/blob/26116e72e4819679a431a8bdd1a18e41002b3a5f/docs/evidence/perf/rf1-create-topics-20261216/README.md)

Read each CreateTopics result before retrying. A bad partition count
for `a.b` no longer prevents a valid `a_b` from succeeding. Creating two
valid names that differ only by periods and underscores still causes a
collision. [Mixed requests and restart checks](https://github.com/mingley/partitionline/blob/8b843388b7fb70ef8215346cc5775ad51e4da217/docs/evidence/perf/rf1-create-topics-20261216/README.md#when-one-topic-fails-validation)

Available handlers and API versions depend on the configured router and
features. OIDC token validation, connection reauthentication, Kerberos,
KRaft directory identity, pre-vote, and sustained qualification remain open.
The [broker plan](https://github.com/mingley/partitionline/blob/e7c6e3cca0deb18e406ac4da4e4ae899834993e5/docs/plan/broker-implementation.md) tracks the work.
This crate is not a production cluster.

Run the examples from the broker crate directory. In the repository, that
is `partitionline-broker/`. When using an archive, extract it and enter its
root directory.

Start a single-node listener:

```sh
cargo run --locked --bin operator -- \
  serve --data ./broker-data --listen 127.0.0.1:9092 \
  --advertise-host 127.0.0.1 --cluster local-cluster --broker-id 0
```

The listener accepts up to 1,024 partition entries per Produce, Fetch or
ListOffsets request by default. To handle larger lookups, add
`--max-request-partitions 4096` on each start. The range is 1–4,096.
The count spans topic blocks. The listener closes an over-limit request.
`--max-stores` separately limits journals.
[Client retries and the 4,096-partition example](https://github.com/mingley/partitionline/blob/f2fa8f0d5592ce66572667c0eaac3d3b0adaabe0/docs/evidence/perf/consumer-leader-lookups-20261216/README.md)

For Apache Kafka's ListOffsets v1–3 handling, add
`--list-offsets-mode kafka` on each start. This combines topic fragments
and returns error 42 once per repeated topic-partition. Other keys still
get their own results. Embedded callers can use
`router.with_list_offsets_mode(fetch::ListOffsetsMode::Kafka)`.

Keep the default `legacy` mode if a Partitionline 0.2.0 client asks for
earliest and latest on the same partition in one request. Split those
queries before switching. Both modes advertise the same versions.
[Java and Rust compatibility checks](https://github.com/mingley/partitionline/blob/999d4f12308af464977d8ce0b0204ccd6b72200c/docs/evidence/perf/rf1-list-offsets-20261216/README.md)

Fetch v4–6 accepts the same topic in multiple blocks. In a request for
`alpha/0, bravo/0, alpha/1`, RF1 considers partitions in that order when
applying the byte budget. Repeating a topic **and** partition still returns
error 42 for each copy. An in-memory lookup covers the keys in split topics
while processing a snapshot. [Java requests and live responses](https://github.com/mingley/partitionline/blob/0429837cff4cef8408db4f1c7af3e2312666b7bf/docs/evidence/perf/rf1-split-fetch-20261216/README.md)

When a Fetch v4–6 request mixes live and missing partitions, RF1 waits
for the live partitions to meet `min_bytes` or reach the wait limit.
A read error on a live partition ends the wait early.
Initially missing keys keep error 3 for that request, even if the topic
appears during the wait. Requests with only missing keys return immediately.
Set `max_wait_ms` to zero for an immediate snapshot. A mixed wait can keep
up to 4 KiB of partition flags outside the logical request and response
budget. [Compare with Apache Kafka 4.4.0](https://github.com/mingley/partitionline/blob/5a226a04b907aa3e8509705c2a50a03be586865b/docs/evidence/perf/rf1-fetch-poll-20261216/README.md)

The 30-second handler deadline includes queueing. RF1 reserves up to
one second for the final snapshot, so a Fetch with a longer maximum wait
can return empty after about 29 seconds or earlier. A slow final read can
still exhaust the deadline. [Wire replies and page timings](https://github.com/mingley/partitionline/blob/f2fa8f0d5592ce66572667c0eaac3d3b0adaabe0/docs/evidence/perf/rf1-fetch-pages-20261216/README.md)

Check the advertised address with Kafka Admin `describeCluster` or, from the
repository root, `cargo run --locked --example describe_cluster`. The
ordinary RF1 profile serves DescribeCluster v0–2. The sole broker also
appears as controller. It has no separate controller listener. A request
for that endpoint returns `MISMATCHED_ENDPOINT_TYPE` (114).

The listener is plaintext. Its catalog and partition journals are synchronized
locally before successful acknowledgments. Its replication factor is one: it
does not support replicated data, transactions, idempotent producers or consumer
groups. It advertises only its implemented APIs. `SIGINT` and `SIGTERM` stop
the listener and join its storage actor. Only one `serve` process can use a
data directory at a time; other programs must not write its files while the
server runs. The directory must retain the same cluster and broker identity on
restart. Use
`--advertise-port` if clients must connect to a port different from the bound
port. `--sync-concurrency` limits simultaneous partition syncs per storage actor
(1–64, default 4). Flat journals start helpers as needed and reuse them until
the actor shuts down. A single partition syncs on the actor. Each helper
requests a 256 KiB stack, with up to three helpers at the default setting.

The listener defaults to **64 partition stores** across the directory. A new
partition consumes a store on its first write. For 128 stores add
`--max-stores 128`. If two journals already exist and 128 more are needed,
use `--max-stores 130 --max-index-entries 64527`. Repeat the flags on restart.
The maximum is 1,024 stores at 8,192 index entries each. Each journal is
limited to 1 GiB. The store count times the per-journal entry limit cannot
exceed 8,388,608. Lowering the entry limit below an existing journal's entry
count prevents recovery. Keep a stopped backup before changing these limits.

For a Kafka backup, stop the listener and copy the entire data directory,
including hidden entries. Run `operator snapshot-checksum --data DIR`
before the copy. Keep its output separately. Before starting the restored
directory, run `operator snapshot-checksum --data RESTORED --expect DIGEST`.
The command checks the identity, catalog and registered partition journals.
Startup also refuses a missing registered journal. On first upgrade the
operator registers the files present and marks its identity. Keep a stopped
pre-upgrade copy for rollback with an older binary.

The separate admin journal has its own `backup` and `restore` commands.
[Broker operations](https://github.com/mingley/partitionline/blob/63289e0f591d7dbea09b7870297b4e863cc5001f/docs/broker-operations.md)

The embedded Raft runtime's `Handle::propose` rejects an empty or oversized
record and also rejects a `Vec` whose allocation capacity exceeds the largest
configured frame, fetch, or controller request limit. It returns
`Error::InvalidConfig` before admission. A valid-length record in an
over-reserved `Vec` must be copied into a suitably sized allocation by the
caller. `Config::managed_bytes()` is an estimate for configured state and
admitted buffers, not a process memory limit; caller-owned waiting inputs,
allocator overhead and socket buffers are outside it. Controller queue
accounting has a separate unresolved gap.
`ControllerHandler::shutdown` records actor failure so later calls return
`Error::Actor`. Cancelling a shutdown while it waits leaves the actor join
available to a later caller.

The experimental consumer, share and streams group coordinators expose
`describe` as `Result<Option<_>, Error>`. Callers must handle `Error::Poisoned`
after an uncertain storage write and reopen the coordinator to recover. The
classic coordinator similarly returns `Result` from `epoch`, `generation`, and
`assignment`; reopen it after `Error::Poisoned`. Classic snapshot checkpoints
reserve the adjacent `.checkpoint.tmp` pathname. The
classic offset store similarly returns `Result` from `list`, `describe`, and
`fetch`; handle `Error::Poisoned` by reopening the store. Its journal rolls
over to a complete checkpoint when it reaches a configured history limit.
The checkpoint format supports up to 65,535 groups and 65,535 offsets per group;
larger configured limits are rejected. The lifecycle coordinator returns
`Result` from `owned`, and both `owned` and `commit` report `Error::Poisoned`
after persistence fails. Reopen the lifecycle store to recover. The transaction
coordinator returns `Result` from `epoch` and `state` and must likewise be
reopened after a persistence error. Its checkpoints must fit in one configured
journal entry, file and fetch budget, and reserve the adjacent `.checkpoint.tmp`
pathname. A legacy event-only journal whose state cannot fit a checkpoint stays
readable and can append events until its configured history, index or file limit
is reached. Those appends can grow state beyond the 64 MiB entry maximum, after
which increasing limits cannot enable single-entry rollover. A multi-entry format
is not yet implemented. Once a new checkpoint is written, older binaries cannot
read the journal. Transaction
marker propagation and fencing integration are not implemented: initializing
an ongoing transaction currently clears its stored partition set. Checkpoint and
recovery allocations are not bounded as total process memory.
The local replica log now returns `Result` from `records`, `next_offset`, and
`leader_epoch`; reopen after `Poisoned`. Accepted leader epochs are stored in
CRC-protected journal header bytes and survive empty leader responses,
truncation, and restart. Raising an epoch atomically replaces the journal with
unchanged event entries, preserving one-entry journal capacity. This copies the
whole bounded journal file and temporarily needs space for both files; the
adjacent `.epoch.tmp` pathname is reserved. Older binaries reject the new
nonzero header field rather than silently forgetting the fence. Legacy event
journals remain readable. The caller still supplies the claimed leader epoch;
this is not authenticated leadership or a committed-watermark truncation guard.

Epoch replacement preserves permission bits, not original uid/gid or ACLs.
Ownership guards are process-local; operators must provide exclusive file
ownership. The configured canonical pathname is authoritative: hard-link aliases
and backups still refer to the old inode after replacement. An error from rename
is treated as an ambiguous publication; reads and writes require reopening.
Process-exit tests do not establish power-loss durability or cross-platform
filesystem guarantees.

The transaction marker log returns `Result` from its end-offset, stable-offset
and `read_committed` methods; reopen it after a persistence failure. The marker
log retains finite history and does not itself fence producers.

Check the extracted crate with `cargo check --locked`. The archive contains the
library, operator, examples, and license files.

The full broker test suite uses checkout fixtures. Run these commands from the
repository root:

```sh
cargo test --locked --manifest-path partitionline-broker/Cargo.toml
sh scripts/broker-package.sh
```

The package script checks the archive and runs the installed operator with
default and all features.

Install the release operator from a checkout with
`cargo install --locked --path partitionline-broker --bin operator`.
This standalone build enables ThinLTO and one codegen unit. Applications
embedding the library select their Cargo workspace's release profile.
The RF1 benchmark holds Java, Rust, C and Python readers fixed across broker
builds. On single-record 1 MiB pages, verified Rust readback rose from
1.71M to 2.00M records/s. Apache reached 1.98M on that workload.
[Full Kafka broker comparison, tail latencies and reproduction](https://github.com/mingley/partitionline/blob/38afbc3b0181fdb18415998cf3119eae3ae06ca6/docs/evidence/perf/rf1-journal-readback-20261204/README.md)

When planning an RF1 restart, include the time to validate the stored
history. With 311,296 records and a warm OS cache, launch to the first
verified Fetch took 28.95 ms at the median and 44.49 ms at p99. The
preceding operator took 104.65 and 173.55 ms. The reproduction guide
includes forced termination after acknowledgement and damaged-file checks.
[Kafka broker restart, sustained catch-up and raw results](https://github.com/mingley/partitionline/blob/3a6e4f9bbdcdb56e0bea1a7787c3d75c4160e0c1/docs/evidence/perf/rf1-catchup-20261204/README.md)

The [null broker](https://github.com/mingley/partitionline/blob/e7c6e3cca0deb18e406ac4da4e4ae899834993e5/benchmarks/nullbroker/README.md) is a benchmark tool with synthetic
responses. Use the storage and replication components in this crate when working
on broker behavior. Production and comparative performance qualification are
still pending.

The experimental metadata-only quorum mode runs three fixed controllers on
loopback addresses. It uses a private protocol, does not authenticate peers,
and must not be exposed to an untrusted network. Each member uses the same
`--members` list with entries `ID@DIRECTORY_HEX@PRIVATE_ADDR@CLIENT_ADDR` and
its own `--id` and `--data` values. The directory ID is 32 nonzero hexadecimal
characters. For example, run one command per member using this shared list:

```sh
members='0@00000000000000000000000000000001@127.0.0.1:19100@127.0.0.1:19200,1@00000000000000000000000000000002@127.0.0.1:19101@127.0.0.1:19201,2@00000000000000000000000000000003@127.0.0.1:19102@127.0.0.1:19202'
cargo run --locked --bin operator -- \
  serve-quorum --data ./quorum-0 --cluster local-quorum --id 0 --members "$members"
```

Run the same command for IDs 1 and 2 with `./quorum-1` and `./quorum-2`.
Controller endpoints are advertised to metadata clients; partitions have no
leader or replicas, and Produce and Fetch are unavailable. The configured
limits retain at most 64 metadata positions and 1 MiB of source payload; the
mode does not automatically prune that history. This mode does not run a
replicated Kafka data plane or interoperate with Kafka KRaft.

## Produce pacing

To pace Produce traffic on `operator serve`, add
`--produce-quota 10485760:2097152:5000`. The three values set bytes per second,
burst bytes, and the maximum pause in milliseconds. The cap can be 1–60,000 ms.
Pacing is off unless configured.

Add `--produce-quota-clients alpha,bravo` to give each listed client ID its own
bucket with those settings. Connections with the same listed ID share a bucket.
The remaining client IDs share one bucket. Client IDs are labels supplied by
clients. Use this policy to pace cooperating clients.

The listener charges the Produce request header and body. It reports the
remaining pause in the Produce response and waits before serving the next
request on that connection. With `acks=0`, it waits without sending a response.
The cap bounds each pause, and the bucket retains excess debt. Rates are
approximate with multiple active connections. Restarting the listener clears
quota debt.

This setting covers plaintext Produce only. Kafka's quota administration APIs,
authenticated user quotas and wire quotas for Fetch and replication are pending.
Embedded users can enable the same policy with
`transport::Transport::bind_with_produce_quota`. The separate `quotas::Window`
utility provides in-memory accounting for embedders. Its local refusal has no
generic Kafka error code.

## File descriptors

On Unix, an idle flat partition store keeps two file descriptors: its journal
and an inode pin. An idle rolling store keeps those two plus a directory pin.
Other journals, catalog files, sockets, temporary readers and replacements need
additional descriptors. On Unix a staged flat-log append opens none: its sync
uses the inode pin. The storage actor can group up to 64 queued Produce
requests, and stops adding to a group once it holds 16 MiB.

`max_stores` limits the number of partition stores, and `max_sync_concurrency`
limits concurrent sync workers. Neither setting limits the process's total file
descriptors. Size the operating-system limit for stores and peak work. If the
limit is reached, opening or staging can fail; a complete unacknowledged write
may still appear after recovery.
