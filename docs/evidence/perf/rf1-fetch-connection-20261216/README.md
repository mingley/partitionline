# Kafka Fetch v6 on a reused RF1 connection

On 16 December 2026, inlining two checks in the RF1 broker cut the median time to
read 4,500 records in one 1 MiB Fetch from **0.306 to 0.286 ms** on the first
CPU placement. The second placement showed a smaller improvement and a higher
p99. This experiment compares two builds of Partitionline. The 2× peer target
and the 69× application readback target require separate measurements.

## Results

Each timing cell lists p50 / p95 / p99 in milliseconds. The ratios compare
the previous build with the candidate and a second process of that same
candidate, respectively. Values above 1 favor the change.

| Broker CPU, page, warm scans per slot | Previous | Candidate | Candidate copy | Paired speedup, 95% interval | Copy speedup, 95% interval |
| --- | --- | --- | --- | --- | --- |
| 3, 1 MiB, 1,296 | 0.306 / 0.478 / 0.860 | 0.286 / 0.470 / 0.694 | 0.285 / 0.437 / 0.557 | 1.051× (1.042–1.058) | 1.057× (1.032–1.080) |
| 4, 1 MiB, 1,440 | 0.327 / 0.976 / 3.087 | 0.317 / 0.982 / 3.190 | 0.312 / 1.139 / 3.337 | 1.048× (1.001–1.063) | 1.040× (1.024–1.050) |
| 4, 64 KiB, 1,440 | 0.527 / 1.499 / 7.852 | 0.500 / 1.275 / 6.294 | 0.498 / 1.283 / 5.148 | 1.067× (1.051–1.079) | 1.060× (1.045–1.078) |

The first scan after each process started was timed separately on the new
connection. The previous, candidate and copy medians were 0.436 / 0.433 / 0.471 ms
on CPU 3 (18 starts per slot), 0.553 / 0.506 / 0.508 ms on CPU 4 with 1 MiB
pages and 0.590 / 0.524 / 0.553 ms on CPU 4 with 64 KiB pages (12 starts
per slot and page). All first-scan intervals included a tie. The first
scan excludes startup, TCP connection setup and recovery. The operating
system had a warm filesystem cache.

The [previous broker](https://github.com/mingley/partitionline/commit/8b7ab3c3a5b50cc19427f47cab23580f1da9094d)
and [candidate](https://github.com/mingley/partitionline/commit/6550e7a232148395e3176ccdeed52749cfcdd449) use the locked release profile with thin LTO
and one code generation unit. The compiled Linux operator grew by 1,656 bytes
to 2,674,120 bytes. On this build, separate calls to `append_window_entry`
and `check_fetched_slice` disappeared. The patch preserves the payload
checksums, offsets, limits and cancellation checks. Preliminary trials of a
bounded index search with reservation and of ordinary inline hints were
inconclusive. The CPU 4 run repeated the selected change. On this shared
AMD EPYC 9V74 VM, five CPUs shared a four-CPU quota. Tails varied markedly
across identical binaries and the maximum on 64 KiB pages exceeded 120 ms
in the copy. Repeat on independent hardware before drawing conclusions
about tails or other CPUs.

## What the test checks

[wire.py](wire.py) starts three private `operator serve` processes with one
Tokio worker each. A Java producer supplied six archived single-partition
histories with 4,500 decimal values each. The probe matches each stored
batch stream against its recorded SHA-256, independently decodes every
record and verifies its offset and decimal value. After each Fetch it
checks the correlation ID, partition, error, watermarks, record length
and exact payload bytes. All 13,716 scans including warmups matched.

Each process reuses a single plaintext loopback socket. Fetch v6 requests
start at offset 0, read uncommitted, with 1 minimum byte and zero wait.
The clock sums request send through full response read for each page.
Verification and inter-page processing are outside the clock. Each 1 MiB
scan took one request. The 64 KiB scans took three or four requests.
This does not measure group assignment, application delivery, sustained
load, replication or Apache Kafka performance.

Across blocks the driver rotates startup and request order through all six
permutations. A block contains one warmup rotation, followed by 12
measured rotations in C or 10 in C-rep. The first scan comes from the
warmup rotation. For each page size and process block, divide the previous
median by the candidate median. Report the median ratio and a descriptive
95% interval from 5,000 bootstrap draws of whole blocks with seed 1729.
Raw rows hold the block, rotation, case position, topic, slot, page bytes
and nanoseconds per RPC. Summaries include first-scan results and maxima.

## Check the retained measurements

Run from the repository root.
The driver uses Python 3.12.14 with assertions enabled.
[First placement](C/rows.json.gz) and [second placement](C-rep/rows.json.gz)
retain all page timings, run settings and binary hashes.

```sh
E=$(realpath docs/evidence/perf/rf1-fetch-connection-20261216)
W=$(mktemp -d)
tar -xzf docs/evidence/perf/rf1-reader-queue-20261204/queued-reader-evidence.tar.gz \
    -C "$W" broker-refresh queue-0/identity.json
(cd "$W" && python3 -B "$E/recheck.py" "$E/C" "$E/C-rep")
```

## Repeat the operator comparison

Use the same E and W. Use a fresh output directory for every run. The
retained measurements used Rust 1.100.1 on x86-64 Linux. Select CPUs that
are available and isolated on the measurement host.

```sh
for rev in 8b7ab3c3a5b50cc19427f47cab23580f1da9094d 6550e7a232148395e3176ccdeed52749cfcdd449; do
    mkdir "$W/$rev"
    git archive "$rev" partitionline-broker | tar -xf - -C "$W/$rev"
done
(
    cd "$W"
    export CARGO_TARGET_DIR="$W/target" CARGO_BUILD_JOBS=2 CARGO_INCREMENTAL=0
    cargo build --locked --release --manifest-path 8b7ab3c3a5b50cc19427f47cab23580f1da9094d/partitionline-broker/Cargo.toml --bin operator
    cp target/release/operator before
    cargo build --locked --release --manifest-path 6550e7a232148395e3176ccdeed52749cfcdd449/partitionline-broker/Cargo.toml --bin operator
    cp target/release/operator candidate-c
    python3 -B "$E/wire.py" C --candidate candidate-c --blocks 18 --rounds 12
    python3 -B "$E/wire.py" C-rep --candidate candidate-c --blocks 24 --rounds 10 \
        --small-pages --broker 4 --client 3
    python3 -B "$E/recheck.py"
)
```
