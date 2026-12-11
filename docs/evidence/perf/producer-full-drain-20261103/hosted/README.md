# Hosted x86 producer drain diagnostic

This experiment tests whether a Rust client worker can move a full queue
without copying its records when both vectors have the same capacity. The
candidate exists only in [candidate.patch](candidate.patch). It keeps the
current reserve-before-drain path for partial batches and unequal capacities.
The server validates requests on loopback and discards the data. This measures
a client ceiling. Kafka delivery, broker durability and comparisons against
Java need separate end-to-end runs with an independent reader.

## Source and replay history

The driver pins both arms to [`bc8f150c`](https://github.com/mingley/partitionline/commit/bc8f150c9b0b5e5d5d5bec63897d9af17b1a225a).
It checks the two patches and producer source hashes, gives the baseline the
same tests with its original allocation expectations, and saves both diffs.
Run `sha256sum -c SHA256SUMS` in this directory to check the experiment files.

The [10 December job](https://github.com/mingley/partitionline/actions/runs/48481312407/job/148929329682)
used the [previous harness](https://github.com/mingley/partitionline/tree/bc8f150c9b0b5e5d5d5bec63897d9af17b1a225a/docs/evidence/perf/producer-full-drain-20261103/hosted)
with the older client at `45cbff24`. Its 62 uploaded files match the output
through the correctness checks. The job log gives no failing subcase or
throughput result.

On 11 December, a local Linux x86_64 replay with Rust 1.100.1 found obsolete
Clippy expectations in both old builds. The idle metadata socket and the
80 ms topic assembly test failed in all four producer suites. Other timing
failures varied. All five allocation controls passed each time. In isolation
the socket check failed three times on the old client and passed four times
on `bc8f150c`, which includes the [socket retirement fix](https://github.com/mingley/partitionline/commit/815a4a871932271c6b578105e118888b46fed967).
With the refreshed patches, both arms passed strict Clippy, formatting and
136 producer tests per feature set locally. The exact cause of the hosted
failure remains unconfirmed.

A local debug smoke test used `bench_produce` and `nb-serve` with 10,000 warmup
and 256 measured records. All eight combinations of workload, implementation
and instrumentation matched phase acknowledgements and partition offsets.
The four instrumented runs saw no eligible drains. A separate positive control
on six partitions set `BATCH_RECORDS=256`, `LINGER_MS=500`, `WARMUP=256` and
`COUNT=256`. Both builds recorded exactly one eligible full drain of 256
records. This checks that the counter can observe the intended case. Neither
check establishes a throughput improvement.

## Running the diagnostic

The workflow at `.github/workflows/producer-full-drain.yml` runs on manual
dispatch and pushes to `main` changing the workflow or this experiment. It
checks out this directory, fetches the subject by commit and archives the
client, tests, examples and null broker in two isolated source trees.

Both arms run the following commands with the same stable Rust and runner.
The producer suite runs serially to bound host load. Test thresholds and
assertions stay unchanged. All four commands run in each arm and every failure
is kept. The driver checks that all four helper tests and the Worker test
actually report success. No timing runs start unless every command passes in
both arms.

On failure, the job log identifies the arm, Cargo command, missing required
tests and the last 32 lines of its command log. In an extracted artifact,
`gates.json` lists all eight outcomes. The full command logs in `gates/`
use indices 0 through 3 in the order below.

```sh
cargo +stable fmt --all -- --check
cargo +stable clippy --locked --all-targets --all-features -- -D warnings
cargo +stable test --locked --lib producer::tests:: -- --test-threads=1
cargo +stable test --locked --all-features --lib producer::tests:: -- --test-threads=1
```

The Worker test calls the real `Worker::drain_pending` on partial and full
queues and checks order, estimates, minimum deadline, sender lifetime and
reservation release. It constructs the worker directly and does not test
producer admission, concurrent workers, cooperative cancellation, actual broker
delivery or runtime shutdown. The separate existing cancellation and release
requirements remain open.

## Timed and instrumented runs

After the gate, the driver modifies both examples identically. It reuses the
acknowledgement and error counts checked by `bench_produce` after each flush,
then logs that snapshot after the timer stops. A mismatch fails the attempt
even if `close` later catches up. The harness checks both phase snapshots and
the final post-close counters. Each tree builds the timed binary with

```sh
cargo +stable build --locked --release --example bench_produce
```

The retained copy is timed with `/usr/bin/time -v -o client.time <binary>`.
Each measurement starts a fresh validating null broker built once from the
pinned `nb-serve.rs`, waits for its ephemeral loopback port, runs the producer,
shuts down the broker and retains its JSON artifact. The broker and client are
ordinary descendants of a single owned trial session, with its cleanup receipt
retained for normal, failed and interrupted commands. Common settings are seeded
100-byte values, ID keys, acks 1, no idempotence, no compression, one
connection, a 1,048,576 byte batch limit and 10,000 warmup records.

| Case | Partitions | Batch record cap | Linger | In flight | Timed records |
|---|---:|---:|---:|---:|---:|
| `one_record` | 1 | 1 | 0 ms | 1 | 20,000 |
| `bulk` | 6 | 32,768 | 5 ms | 5 | 1,000,000 |

Five seeded, randomized A/B pairs run for each case. Exact environment and
command are saved per attempt. A producer failure, mismatched acknowledgement
counts, broker framing/CRC/count/sequence errors, leader mismatches, missing
broker artifacts, missing phase snapshots, mismatched effective settings, or
per-partition offsets inconsistent with the intended round-robin workload mark
that attempt failed. All attempts and failures remain in the output. These
counts are below the repository's qualification floors.

After timing, separately instrumented builds run one census per arm and case.
The counters reset at the warmup/measurement boundary, are read before close,
and record nonempty full drains, equal-capacity eligibility, total and eligible records, and size bins.
Their timings are not used in the A/B comparison. The default partitioner on
these configured examples uses the non-sticky worker path. Zero eligible
drains is a valid result. Zero calls means the intended path was never exercised.

The runner requires GitHub Actions on native x86_64, validates the exact
workspace and owned work/output paths, and samples workspace, temporary, Cargo
and rustup mounts during commands. It stops at 2 GiB free to leave 512 MiB of
headroom above the 1.5-GiB floor. A large burst between samples can still cross
that floor. It reserves space for source archives before extracting them. A
SHA-256-verified command-ownership helper controls every managed session and
records cleanup receipts. A deadline 150 minutes after workflow start leaves
30 minutes before the 180-minute job timeout for artifact upload. Archive,
build and gate logs, raw client and broker output, drain census, source diffs, workload settings,
binary hashes, runner metadata and randomized order are retained by the
workflow even when a gate fails. The workflow retains hashes, sources and commands for each
measured executable. GitHub cancellation or a
hard runner failure can still prevent upload.

Before trusting results, independently review the patches and harness, run the
hosted job, inspect its gate and attempt logs, and compare the paired raw
results. A matched real Kafka experiment with independent payload verification,
latency distributions and named peers remains separate work.
