# Listing offsets for four groups on Apache Kafka 4.4.0

On 16 December 2026 the public Rust Admin API read **4.57×** as many verified
offsets per second as the previous client in a serial loop. A repeat with
different CPU placement reached **4.41×**. Both runs used one local broker.
Java's fixed-load p99 was better in the first run. The result reversed on
the repeat. Neither run qualifies for the [2× goal](../../../plan/performance-leadership.md#measuring-the-competitive-margin).

## What changed

Keep a single `Admin` alive across calls to
`list_consumer_group_offsets_for_groups`. The
[client change](https://github.com/mingley/partitionline/commit/27c4f8f4113d45ec7560bc5c19f7e3818697e378)
extends the single-group connection lifecycle to batched OffsetFetch v10.
Every call resolves topic IDs and rediscovers coordinators. A batch can
reuse one remote coordinator when all groups share it. A split batch frees
the remote slot so the two-socket window can reach another broker.

The [public regression tests](../../../../tests/offset_client.rs) exercise
a recreated topic, stale UUID rejection, recovery and a move from one
remote to three coordinators. In the four-call remote test the
[previous client](https://github.com/mingley/partitionline/commit/8b7ab3c3a5b50cc19427f47cab23580f1da9094d)
completed nine ApiVersions handshakes. The candidate completed two.
Both clients sent Metadata, FindCoordinator and OffsetFetch for every call.
The live comparison below has the bootstrap broker coordinate all groups.

## Throughput and scheduled latency

Each operation verifies 64 offsets. Serial throughput divides the total
by elapsed time inside the measured blocks, including communication with
the driver. It has **no latency cap**. Intervals are descriptive paired 95%
bootstrap intervals. Each row stands alone.

| Client CPU / broker CPUs | Previous offsets/s | Candidate offsets/s | Java offsets/s | Candidate / previous | Candidate / Java |
| --- | ---: | ---: | ---: | ---: | ---: |
| 0 / 1,2 | 12,595 | 57,523 | 27,021 | 4.57 (4.15–5.11) | 2.13 (1.89–2.40) |
| 2 / 0,1 | 13,622 | 60,065 | 27,303 | 4.41 (3.96–4.94) | 2.20 (1.85–2.68) |

The second phase scheduled one call every 10 ms in 16-call blocks.
Latency runs from scheduled arrival until the driver receives confirmation
of all 64 offsets. A slow operation delays subsequent arrivals on the same
client. The clock includes that queue and the driver. Times below are
**p50 / p95 / p99 in milliseconds**. Lower values are better.

| Client CPU | Previous | Candidate | Java | Candidate / Java p99 |
| --- | --- | --- | --- | --- |
| 0 | 4.51 / 12.12 / 141.78 | 1.43 / 4.43 / 91.32 | 1.92 / 6.66 / 18.25 | 5.00 (0.10–14.26) |
| 2 | 4.83 / 21.07 / 61.83 | 1.65 / 8.01 / 73.34 | 2.14 / 9.64 / 119.91 | 0.61 (0.05–8.72) |

In the first run, trial 1, block 5, two consecutive candidate calls took
52.5 and 80.1 ms inside the reader. Later queued calls count in p99 even
when their own service was fast. Service-only p99 for the candidate was
9.26 and 10.37 ms, compared with Java's 8.90 and 15.58 ms. No samples
were discarded. The repeat ran after the other builds stopped. Host
scheduling and CPU placement remain confounders. The cause of the stalls
is unknown.

## Scope and data

[Java Admin](BatchAdmin.java) seeds four idle groups on one 16-partition
topic. [Rust](batch_admin.rs) and Java list all partitions with
`requireStable=false`. They check each group, topic, partition, offset,
leader epoch and metadata string. A mismatch or failed call aborts the run.
All 10,656 calls including warmups returned the expected values. This
counts application results. Internal retries were not instrumented.

For each placement [run.py](run.py) starts two fresh single-node KRaft
instances in sequence. Each uses loopback plaintext, RF1, minimum ISR 1,
one offsets partition, flush interval one message and a 384 MiB Java heap.
Each trial retains one instance of each reader, one caller at a time,
on the same client CPU. The Java reader uses a 128 MiB heap. The Rust
reader uses a current-thread Tokio runtime. Both use normal negotiation.
The machine was a shared Linux x86-64 AMD EPYC 9V74 with five visible CPUs
and a four-CPU quota. The timings exclude process setup and seeding.

Each reader performs 120 warmups per trial, followed by 24 blocks of
16 serial calls and 24 blocks of 16 scheduled calls. All six reader
orders occur four times per phase per trial. [report.py](report.py)
verifies the sample identities and schedule and resamples paired blocks
within each trial 4,000 times with seed 711. Percentiles use nearest rank.
The two placements use the same binaries. Each has 768 measured calls
per phase per reader, too few to qualify p99.9.

| Client CPU | All calls | Summary and per-trial results |
| --- | --- | --- |
| 0 | [CSV](raw.csv.gz) | [JSON](summary.json) |
| 2 | [CSV](repeat/raw.csv.gz) | [JSON](repeat/summary.json) |

Still open are throughput under identical latency limits, sustained and
concurrent load, cold connections, remote coordinators, TLS/SASL, failure
recovery, other clients including librdkafka and franz-go, and independent
hardware. These results concern Admin offset listings only.

## Reproduce

From the repository root use Python 3.12.14 with NumPy 2.3.5 to check
both summaries without starting a broker.

```sh
E=$(realpath docs/evidence/perf/admin-offset-batch-20261216)
for run in "$E" "$E/repeat"; do
    python3 -B "$E/report.py" "$run/raw.csv.gz" | diff -u "$run/summary.json" -
done
```

To repeat the experiment use Linux with `taskset`, OpenJDK 21.0.12.1,
Rust 1.100.1 and the [pinned Apache archive](../../client/apache-4.4.0-20261203/receipt.json).
The two builds use identical release overrides for a bounded local build.
Change the CPU IDs to suit the host. Each run needs an empty scratch directory.

```bash
set -euo pipefail
E=$(realpath docs/evidence/perf/admin-offset-batch-20261216)
W=$(mktemp -d)
export K="$W/kafka_2.13-4.4.0" CARGO_TARGET_DIR="$W/build" CARGO_BUILD_JOBS=2
export CARGO_INCREMENTAL=0 CARGO_PROFILE_RELEASE_LTO=off CARGO_PROFILE_RELEASE_CODEGEN_UNITS=16
curl -fsSL https://archive.apache.org/dist/kafka/4.4.0/kafka_2.13-4.4.0.tgz -o "$K.tgz"
sha=$(python3 -c 'import json; print(json.load(open("docs/evidence/client/apache-4.4.0-20261203/receipt.json"))["apache_binary_sha512"])')
echo "$sha  $K.tgz" | sha512sum -c -
tar -xzf "$K.tgz" -C "$W"
for variant in before after; do
    rev=8b7ab3c3a5b50cc19427f47cab23580f1da9094d
    if [ "$variant" = after ]; then rev=27c4f8f4113d45ec7560bc5c19f7e3818697e378; fi
    mkdir "$W/$variant-src"
    git archive "$rev" Cargo.toml Cargo.lock clippy.toml src examples tests/common \
        tests/fixtures/protocol_oracles | tar -xf - -C "$W/$variant-src"
    cp "$E/batch_admin.rs" "$W/$variant-src/examples/"
    (cd "$W/$variant-src" && cargo build --release --locked --example batch_admin)
    cp "$W/build/release/examples/batch_admin" "$W/$variant"
done
for cpu in 0 2; do
    broker=1,2
    if [ "$cpu" = 2 ]; then broker=0,1; fi
    mkdir "$W/run-cpu-$cpu"
    (
        cd "$W/run-cpu-$cpu"
        cp "$W/before" "$W/after" "$E/BatchAdmin.java" .
        CLIENT_CPU="$cpu" BROKER_CPUS="$broker" taskset -c "$cpu" python3 -B "$E/run.py"
        python3 -B "$E/report.py" raw.csv >summary.json
    )
done
echo "$W"
```
