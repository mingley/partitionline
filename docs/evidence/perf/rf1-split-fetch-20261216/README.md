# Interleaved Kafka Fetch partitions on the RF1 server

An ordinary Java consumer can request `alpha/0, bravo/0, alpha/1`.
[Kafka's Fetch builder](https://github.com/apache/kafka/blob/4.4.0/clients/src/main/java/org/apache/kafka/common/requests/FetchRequest.java#L251-L272)
starts a new topic block when the name changes. In Fetch v4–6 the previous
RF1 listener rejected both `alpha` blocks with `INVALID_REQUEST` (42).
It could omit data or end the long poll immediately.

RF1 now checks for repeated **topic and partition pairs** across the split
blocks. Each distinct partition keeps its original place in the byte budget.
For example, if `alpha/1` is empty in `alpha/1, bravo/0, alpha/0`, a one-byte
budget returns the first whole batch from `bravo/0`. Regrouping by name
would give those bytes to `alpha/0`.

A temporary index covers only partitions in split topics. Its size is
bounded by the request's partition count. Separate blocks for a key that
actually repeats still get error 42 for that key. That case differs
from [Apache's keyed request map](https://github.com/apache/kafka/blob/4.4.0/clients/src/main/java/org/apache/kafka/common/requests/FetchRequest.java).
The advertised versions and ListOffsets modes are unchanged.

## Check the wire behavior

Each fresh server received the same 72 requests on one local plaintext
socket. [Java 4.4.0](SplitFetch.java) serialized them and the
[Python checker](split.py) independently re-encoded every request.
It decodes the saved replies by key, checks watermarks, offset fields,
aborted-array counts and batch lengths, and verifies the one-record
payload. Topic grouping and record timestamps can differ across servers.

| Server | Requests differing from the expected keyed results | Empty polls with an 80 ms wait, observed range |
| --- | ---: | ---: |
| RF1 before, `a64a2202` | 72 of 72 | 0.041–0.556 ms |
| RF1 after, `0e68cfcf` | 0 of 72 | 80.679–96.909 ms |
| Apache Kafka 4.4.0 | 0 of 72 | 82.233–313.204 ms |

The matrix crosses three versions, both isolation settings and four orders
of `alpha` partitions (0/1, 1/0, 0/2 and 2/0), with `bravo/0` between them.
Partition 2 is absent. Each combination runs on empty logs, after one
acknowledged write to each topic's partition 0, and with those same records
and `max_bytes=1`. The two Rust regression tests also cover duplicate
keys, 18 blocks and a simultaneous topic creation and append. They failed
on the previous source with error 42 and premature completion.

The wait range measures sending the request through receiving the reply.
Startup, scheduler contention and other builds on a shared Linux VM can
extend the delay. This checks long-poll behavior. It provides no throughput
or tail-latency qualification. Transactional histories, other Kafka releases,
replication and [other wire differences](../rf1-fetch-poll-20261216/README.md)
remain open.

## Reproduce

The [saved exchanges](frames.json.gz) include request frames, response
bodies, elapsed nanoseconds and binary hashes. From the repository root,
replay offline and run the Rust regression tests with

```bash
D=docs/evidence/perf/rf1-split-fetch-20261216
python3 -B "$D/split.py"
cargo test --locked --manifest-path partitionline-broker/Cargo.toml --test fetch split_fetch_
```

For a fresh run, use Rust 1.100.1, JDK 21 and the unpacked
[Apache Kafka 4.4.0 distribution](../../client/apache-4.4.0-20261203/receipt.json).
The [launcher](../rf1-discovery-20261216/verify.py) binds loopback. RF1
uses one Tokio worker and Apache uses two active processors and a 384 MiB
heap. The baseline operator was built at `7a2e660b` with identical broker
source and lockfile to `a64a2202`. The operators use release builds. The
[fixed writer](../cold-producer-20261216/cold_send.rs) uses the debug profile.

```bash
set -euo pipefail
export K=/path/to/kafka_2.13-4.4.0
D=$PWD/docs/evidence/perf/rf1-split-fetch-20261216
out=$(mktemp -d)
for pair in 'before 7a2e660b26d16ac9deec47c129d448cba749967d' 'after 0e68cfcfeb3c9889ec8b32ee25f847ab75b8bb90'; do
    read -r name rev <<< "$pair"
    mkdir "$out/$name-src"
    git archive "$rev" partitionline-broker | tar -xf - -C "$out/$name-src"
    (cd "$out/$name-src" && CARGO_TARGET_DIR="$out/$name-build" cargo build --locked --release \
        --manifest-path partitionline-broker/Cargo.toml --bin operator)
    cp "$out/$name-build/release/operator" "$out/$name-bin"
done
mkdir "$out/writer"
git archive ab11dd8bcd602b3a827c46e30be4cc63865bec5e Cargo.toml Cargo.lock clippy.toml src examples README.md |
    tar -xf - -C "$out/writer"
cp "$D/../cold-producer-20261216/cold_send.rs" "$out/writer/examples/"
(cd "$out/writer" && CARGO_TARGET_DIR="$out/build" cargo build --locked --example cold_send)
(cd "$out" && python3 -B "$D/split.py" before-bin after-bin build/debug/examples/cold_send)
```
