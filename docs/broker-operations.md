# Broker operator setup

The local setup workflow initializes, configures, backs up, and restores an
admin journal. It uses a temporary directory and starts no listener. For
single-node Kafka serving, see the
[broker README](https://github.com/mingley/partitionline/blob/a797f3531d5a04c9771f4f1ac6b3e79238f3489e/partitionline-broker/README.md).

## Choosing ListOffsets behavior for `operator serve`

Both modes advertise ListOffsets v1–3. The listener reads the mode on
each start. The data directory does not store it.

| Option | When to use it | Repeated selectors for one partition |
| --- | --- | --- |
| `--list-offsets-mode legacy` (default) | Older Partitionline clients still request both bounds in one topic block | One result per selector in that block |
| `--list-offsets-mode kafka` | Clients send each key at most once per request | One `INVALID_REQUEST` (42) for the repeated key, even across topic blocks |

Before switching, split earliest and latest queries on 0.2.0 clients.
The current source client does this automatically within the original
timeout. [Wire results and reproduction](https://github.com/mingley/partitionline/blob/999d4f12308af464977d8ce0b0204ccd6b72200c/docs/evidence/perf/rf1-list-offsets-20261216/README.md)

## Request limits and Fetch timeouts

If a large ListOffsets call keeps reconnecting while a single partition
works, check the number of partition entries sent to each broker. RF1
counts all topic blocks together, including repeats. It closes the
connection above the configured count. ApiVersions does not advertise it.

| Setting for `operator serve` | Default | What it limits |
| --- | --- | --- |
| `--max-request-partitions` | 1,024 | Entries in one Produce, Fetch or ListOffsets request, from 1 to 4,096 |
| `--max-stores` | 64 | Active and historical partition journals. See [capacity](#capacity). |

The current Rust Consumer sends one initial ListOffsets batch per leader.
If an exchange with a single leader fails with a retriable I/O error
above 1,024 entries, the consumer backs off and retries unresolved
keys in pages of up to 1,024. The original deadline still applies.
[Recovery and populated partitions in both modes](https://github.com/mingley/partitionline/blob/5f757e97780b9b4f486c6924c3ddd9c7be6bda5f/docs/evidence/perf/consumer-leader-lookups-20261216/retry/README.md)

To avoid the first disconnect, split lookups at the known limit.
This also works with older clients and caps below 1,024. To accept
a single larger request, add `--max-request-partitions 4096` at each start.
This increases the amount of per-request work the listener accepts.
Existing byte, scan, descriptor and journal limits still apply. Reading
offsets for empty partitions needs no new journals. Writing to them does.
[Verified Rust calls in both ListOffsets modes](https://github.com/mingley/partitionline/blob/f2fa8f0d5592ce66572667c0eaac3d3b0adaabe0/docs/evidence/perf/consumer-leader-lookups-20261216/README.md)

A long Fetch can return an empty reply before its requested maximum wait.
The 30-second handler budget includes time waiting for a permit. RF1
reserves a quarter of the remaining budget, up to one second, for a
final snapshot. A stalled read can still time out. [Apache comparison and socket reuse](https://github.com/mingley/partitionline/blob/f2fa8f0d5592ce66572667c0eaac3d3b0adaabe0/docs/evidence/perf/rf1-fetch-pages-20261216/README.md)

## Build

Run these commands from the broker crate directory, either in the repository
or in an extracted archive.

```sh
cargo build --locked --bin operator
./target/debug/operator init --data ./broker-admin --cluster cluster-1 --voter 1
./target/debug/operator status --data ./broker-admin
```

Add `--all-features` to the build to include the optional broker components.

## Configure

| Setting | Example | Limit |
| --- | --- | --- |
| Cluster ID | `cluster-1` | Fixed for this workflow |
| Initial voter | `1` | Fixed for this workflow |
| Log directory name | `data-a` | At most 8 registered names |
| Feature | `metadata.version` | At most 8 features |
| Feature request version | 0 or 1 | Version 2 is rejected |
| Replicas | 1 | At most 16 per assignment |

## Workflow

From the repository root, run `sh scripts/broker-package.sh`. It creates and
checks the crate archive, then installs the operator from the extracted
archive with default and all features. Each installed binary initializes an
admin journal, registers `data-a`, assigns `orders-0`, and updates
`metadata.version` from 2 to 3. The downgrade check confirms that a rejected
write leaves the journal bytes unchanged. Backup and restore preserve those
bytes and the reported feature and assignment.

The archive, file inventory, checksums, toolchain versions, and command logs
are written to `target/broker-package`. The CI check uses Linux x86_64 on the
latest stable Rust.

## Back up and verify a stopped Kafka server

The RF1 listener records cluster and broker identity in `serve.identity`, topic
IDs in `catalog.journal`, and acknowledged batches in `partitions/`. Its
hidden `.partition-inventory-v1/` directory registers journals on first use.
A topic partition that has never received a write can have no journal.

Stop the listener, keep it stopped during the copy, and keep the expected
checksum separately from the data. From the broker crate directory, these
commands use the operator built above and a new backup destination.

```sh
./target/debug/operator snapshot-checksum --data ./broker-data > ./original.sha256
cp -a ./broker-data ./broker-backup
./target/debug/operator snapshot-checksum --data ./broker-backup --expect "$(cat ./original.sha256)"
```

Run the last command against the restored directory before starting it.
The command acquires the same exclusive lock as the listener. It streams
SHA-256 over the identity, catalog and every registered journal in filename
order. It validates that the inventory and journal filenames agree. The file
names and lengths are part of the digest, so an old journal with a valid
header and the same topic ID changes the result. The digest covers the
serving state. The separate admin journal uses the `backup` and `restore`
commands above.

On startup the operator checks for missing or empty registered journals,
a missing inventory or catalog, and unregistered journals containing
records. It refuses the affected directory before opening a listener.
Restore the matching files and verify the checksum. After startup, read an
acknowledged offset and value through a manually assigned consumer.

On restart the operator streams through the complete journal and checks
every stored Kafka batch range before serving. With a warm OS cache and two
partitions totaling 311,296 records, launch to the first verified Fetch took
28.95 ms at p50 and 44.49 ms at p99 across 24 restarts. Allow for storage
latency and the size of the actual history when setting readiness timeouts.
[Reproduce restart, acknowledged-write recovery and damaged-file checks](https://github.com/mingley/partitionline/blob/3a6e4f9bbdcdb56e0bea1a7787c3d75c4160e0c1/docs/evidence/perf/rf1-catchup-20261204/README.md)

### Upgrade an existing RF1 directory

Keep a stopped copy before the first upgrade. On first startup the new
operator registers the journals present on disk, then marks the identity
before accepting connections. Older binaries reject the upgraded identity.
Use the retained pre-upgrade copy for rollback. Missing files from before
registration cannot be inferred from that directory. A trusted checksum
taken at backup time also detects a journal and its registration lost
together, and distinguishes generations whose journals are individually
valid. A matching checksum establishes byte identity with that snapshot.
Verify the expected topic IDs, offsets and values to establish what the
snapshot contained.

## Capacity

The operator's admin journal uses entries of up to 8,192 bytes. The table
above describes the configured assignment, directory, and feature limits.
Serving capacity depends on separate listener and storage settings.

The RF1 listener opens a partition journal on the first write. Count every
journal in the data directory, including old topic IDs retained after deletion.
Creating a topic does not reserve space. Once the store or journal limit is
reached, a write can return Kafka error 56 (`KAFKA_STORAGE_ERROR`). Check the
filesystem and descriptor limits as well as the configured budgets.

| Serving profile | Flags to add to `operator serve` | Aggregate journal limit |
| --- | --- | --- |
| Default, 64 stores | None | 64 GiB |
| 128 stores on a fresh directory | `--max-stores 128` | 128 GiB |
| 128 new partitions and two existing journals | `--max-stores 130 --max-index-entries 64527` | 130 GiB |
| 1,024 stores with shorter histories | `--max-stores 1024 --max-index-entries 8192` | 1 TiB |

Each store has a 1 GiB file limit. `--max-stores` accepts 1 through 1,024.
`--max-index-entries` bounds journal entries **per partition**. One entry can
contain many Kafka records. Its default and maximum are 65,536. The product
of both flags must be at most 8,388,608 entries because the broker charges
64 bytes per entry against its 512 MiB index limit. The server rejects invalid
combinations before opening the data directory and gives the allowed range.
These limits do not reserve disk or bound total process memory.

**Before increasing capacity**, make a [stopped backup](#back-up-and-verify-a-stopped-kafka-server).
On Unix, allow two idle file descriptors per journal and headroom for sockets,
catalog files and concurrent writes. Keep the flags in the service configuration
and pass them again on restart. An undersized store count or a journal with
more entries than the new cap prevents startup. Restore sufficient limits
before retrying. The offline checksum command needs no capacity flags.

From the broker crate directory, exercise the write boundary, forced restart,
insufficient budget and checksum checks with

```sh
cargo test --locked --test operator_server rf1_store_budget_bounds_first_writes_and_preserves_recovery -- --exact
```

[Original 64-store failure and Apache control](https://github.com/mingley/partitionline/blob/bd258491e92cf4bd3304369e8ec9d4cb0dabfb0a/docs/evidence/perf/consumer-drain-20261204/README.md#rf1-serving-capacity)
