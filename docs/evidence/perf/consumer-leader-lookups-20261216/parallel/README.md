# Parallel consumer offset lookups on 16 December 2026

`Consumer::end_offsets` used **four fewer allocations and 641 fewer requested
bytes** on every warm call to two leaders. Fresh lookups saved one allocation
and 434 bytes. Latency moved in both directions. This study measures client
cost against the previous Rust revision. It gives no comparison with other
clients or production brokers.

[The previous sources](https://github.com/mingley/partitionline/commit/c37018d1db3007f41c0d2872eb067b145728d845)
copied cached API ranges during parallel dials even though every new socket
negotiates its own versions. [The candidate](https://github.com/mingley/partitionline/commit/cd01fe222552374d3e194f0b8d68a8b13bdf9dcc)
shares connection settings across concurrent dials and stops scanning for
ordered errors at the first unresolved slot. It also includes the deadline
fix below. The comparison covers those changes together.

## Results

P50 and p99 are in microseconds, before → after. The last column gives
the old/new p99 ratio and a paired 95% bootstrap interval. Larger ratios
favor the candidate. Read [the full results](results.txt) for p50 intervals,
allocation counts, scheduled misses and an identical-binary control.

| Reader CPU | Mode | Keys | P50 | P99 | P99 ratio [95% interval] |
| --- | --- | ---: | ---: | ---: | --- |
| 4 | warm | 2 | 48 → 50 | 976 → 332 | 2.94 [0.56, 5.91] |
| 1 | warm | 2 | 44 → 44 | 361 → 159 | 2.27 [1.10, 2.69] |
| 4 | warm | 1,024 | 876 → 873 | 2,314 → 1,256 | 1.84 [1.01, 2.96] |
| 1 | warm | 1,024 | 686 → 678 | 1,092 → 1,392 | 0.79 [0.70, 0.97] |
| 4 | fresh | 2 | 791 → 726 | 2,906 → 1,974 | 1.47 [0.43, 21.57] |
| 1 | fresh | 2 | 652 → 654 | 1,503 → 1,601 | 0.94 [0.36, 1.80] |
| 4 | 200/s | 1,024 | 1,095 → 1,153 | 2,298 → 2,137 | 1.08 [0.48, 1.36] |
| 1 | 200/s | 1,024 | 982 → 966 | 7,770 → 2,468 | 3.15 [1.52, 6.55] |

The 1,024-key serial p99 **regressed on CPU 1**. At 200/s on CPU 4,
the median rose by 5%. On that placement a second process running the
same new reader missed 20 scheduled intervals and reached 31.79 ms p99.
None of these short runs establishes a reliable speed advantage.

## What the clocks include

- [One fixed three-node fixture](fixture.rs) in a separate process used
  loopback PLAINTEXT. Partitions alternate between nodes 2 and 3. The
  [reader](reader.rs) checks every returned key, order and offset against
  the empty log. Each placement recorded 2,484 ListOffsets calls and
  821,106 partition lookups **per leader**, 1,332 ApiVersions requests
  total and zero open connections at the end, including warmup.
- Each single-thread reader used the codec allocation counter around
  `end_offsets`. Warm calls reused metadata and sockets. Fresh calls included
  metadata and both leader dials. Bootstrap and close were outside the timer.
  Requested bytes measure allocation traffic. Resident memory was unmeasured.
- [Raw samples](samples/) cover 24 paired blocks, with all six process
  orders balanced per case. Serial clocks measured the Rust call, 144
  calls per process and case. Scheduled blocks used 16 arrivals spaced
  5 ms apart, 384 per process. That clock includes driver IPC and queueing
  from the intended arrival, with one call in flight. The driver kept
  late samples and restarted the schedule between blocks. P99 is nearest
  rank. [Analysis](study.py) resamples whole paired blocks 2,000 times.
- Linux x86-64, AMD EPYC 9V74, five logical CPUs with a four-CPU quota,
  Rust 1.100.1, default features, locked release builds, Python 3.12.14.
  Reader/fixture CPUs were 4/3 then 1/0. The driver used CPU 2. This
  shared host cannot qualify sustained throughput at matched latency.

## Verify and repeat

From the repository root, `verify` checks hashes, sample order, counts,
clocks and all printed statistics offline. `live` needs both Git revisions,
Linux CPUs 0–4, Cargo dependencies and an executable temporary directory.
It builds in a fresh location and prints the output path. [Binary hashes](builds.txt)
identify the recorded run. Use the [RF1 checks](../retry/README.md) for
populated partitions and dropped replies.

```sh
study=docs/evidence/perf/consumer-leader-lookups-20261216/parallel
bash "$study/replay.sh" verify
bash "$study/replay.sh" live
cargo test --locked --test consumer_fetch_semantics list_offsets_queued_leaders
```

The last test pauses the single-thread executor after queueing two leader
requests. The original client sent both after expiry, bringing the fixture
count from two to four. The corrected client returns `Error::Timeout`
without either write. The next call reuses both connections without a
new ApiVersions exchange.
