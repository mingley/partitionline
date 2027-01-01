# Broker operations

Running the experimental single-node broker.

> **Not for production.** It keeps one copy of your data, on one machine, with
> no authentication or encryption. Bind it to a private address.

## Start

From a clone of the repository:

```sh
cargo build --release --manifest-path partitionline-broker/Cargo.toml --bin operator

./partitionline-broker/target/release/operator serve \
  --data ./broker-data \
  --listen 127.0.0.1:9092 \
  --advertise-host 127.0.0.1 \
  --cluster local-cluster \
  --broker-id 0
```

It prints `ready` when it accepts connections. Ctrl-C or `SIGTERM` stops it
cleanly. Keep the same `--cluster` and `--broker-id` every time you use a data
directory.

It writes a record to disk before it acknowledges it. To trade that for speed,
see [Sync mode](#sync-mode).

## Options

| Option | Default | Meaning |
|---|---|---|
| `--data` | required | Data directory. Only one process may use it. |
| `--listen` | required | Address and port to bind |
| `--advertise-host` | required | Host name that clients connect to |
| `--advertise-port` | the bound port | Port that clients connect to |
| `--cluster` | required | Cluster ID |
| `--broker-id` | 0 | Broker ID |
| `--max-stores` | 64 | Partitions that can hold data, up to 1,024 |
| `--max-index-entries` | 65,536 | Batches each partition can hold |
| `--max-request-partitions` | 1,024 | Partitions in one request, up to 4,096 |
| `--sync` | `always` | See [below](#sync-mode) |
| `--sync-concurrency` | 8 | Partitions written to disk at once, 1 to 64 |
| `--list-offsets-mode` | `legacy` | See [below](#listoffsets-mode) |
| `--produce-quota` | off | See [below](#limit-produce-traffic) |

Options are not saved. Pass them on every start.

## Limits

| Limit | What happens when you reach it |
|---|---|
| Partitions with data (`--max-stores`) | Writes fail with `KAFKA_STORAGE_ERROR` (56). Deleted topics still count. |
| Batches in a partition (`--max-index-entries`) | The same |
| 1 GiB in one partition | The same |
| Partitions in one request | The connection closes |
| About 10,000 partitions in one CreateTopics request | `POLICY_VIOLATION` (44). Split the request. |

`--max-stores` times `--max-index-entries` can be at most 8,388,608. For many
small partitions:

```sh
--max-stores 1024 --max-index-entries 8192
```

Allow two open files for each partition, plus some for connections. Make a
backup before you change these. The broker will not start with limits lower than
its data needs.

## Back up and restore

Stop the broker, then copy the whole directory, including hidden files:

```sh
operator snapshot-checksum --data ./broker-data > original.sha256
cp -a ./broker-data ./broker-backup
operator snapshot-checksum --data ./broker-backup --expect "$(cat original.sha256)"
```

Keep the checksum somewhere else. After a restore, run the last command on the
restored directory before you start it. The checksum catches old, missing and
damaged files.

## Upgrade

1. Stop the broker and make a backup.
2. Start the new version on the same directory.
3. Read a record you know, to confirm it worked.

An older version may refuse a directory that a newer one has used. To go back,
use the backup.

## Restart

The broker checks all stored data before it accepts connections, so a larger
directory takes longer. With 311,296 records it was serving in about 30 ms.
It refuses to start if a file is missing or damaged.

## Sync mode

| Mode | A record is acknowledged once it is | What you can lose |
|---|---|---|
| `always` | on disk | Nothing that was acknowledged |
| `os` | handed to the operating system, like Apache Kafka's default | The newest records, if the machine loses power or its kernel crashes |

`os` is much faster for small writes. A crash of the broker alone loses nothing
in either mode, and a clean stop writes everything to disk. After a power loss in
`os` mode the broker can refuse to open a damaged partition, so keep a backup.
Topic changes always go to disk first.

## ListOffsets mode

| Mode | When one request asks twice about the same partition |
|---|---|
| `legacy` | Answers both. Partitionline 0.2.0 needs this. |
| `kafka` | Returns `INVALID_REQUEST` (42), like Apache Kafka |

## Limit produce traffic

```sh
--produce-quota 10485760:2097152:5000 --produce-quota-clients alpha,bravo
```

The three numbers are bytes per second, burst in bytes, and the longest pause in
milliseconds. Each listed client ID has its own allowance, and all others share
one. Client IDs are not verified, so this only works for clients you trust.

## Problems

| Symptom | Check |
|---|---|
| Clients connect, then fail | `--advertise-host` must be reachable from the client |
| Writes return error 56 | A limit above, free disk space, or open files |
| A large offset lookup disconnects | Raise `--max-request-partitions` |
| A long fetch returns nothing before its wait ends | Expected after about 29 seconds |
| It will not start | A missing file, a changed ID, or limits that are too low |

The API versions it accepts are in
[Compatibility](support.md#the-experimental-broker).
