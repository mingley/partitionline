# Consumer Fetch under backpressure from paused partitions

[Raw scans](final.csv.gz) · [Reversed order](repeat.csv.gz) ·
[Ordinary reads](final-controls.json) · [Replay](#reproduce)

## What changed

On `9173559b`, the short-record decoder could ignore records queued for
a paused partition. In the [public consumer regression](../../../../tests/fetch_buffer_budget.rs),
`buffered_bytes()` rose from 512 to 1,024 with a 768-byte limit. The
first fix at `f27d5362` counts those 512 bytes, leaves the second batch
framed and returns an empty page. It verifies delivery of all 1,536
records after resume, in order and without another Fetch.

That corrected version is the performance baseline. At `658f6c91` the
consumer remembers how many bytes the decoder charged for the first held
batch. When paused records still prevent it from fitting, another poll
can skip decoding. This applies only to a single held queue, with the
same cursor, on an unpaused partition. The oversized first-batch exception
still permits progress when pending records drain. A separate test sends
a wakeup during a scan of 1,024 paused queues, then seeks to the same
offset and verifies delivery from a fresh Fetch.

## Two partitions and one wire Fetch

The [public reader](paused.rs) and loopback fixture ran on one logical
CPU. Each scan requested two uncompressed batches of 16,384 one-byte values,
using `read_uncommitted`, Fetch v12 and a 256-record poll cap. Each
process reused its consumer and sought to zero before each scan. It
verified every partition, offset and value and required one Fetch request.
Timing includes generating the broker response and verifying records.
The [build identities](builds.json) record the shared Linux host and
release executables.

With a 16,384-byte budget the application paused the first partition
after its first page and made **16 empty polls**. Each poll checked that
16,128 bytes remained queued and the second cursor stayed at zero. The
application resumed, drained the remaining records, paused the finished
partition and drained the second. A control with a 32,768-byte budget
drained both partitions immediately.

| Run | CPU | Workload | Baseline p50 / p99 ms | Updated p50 / p99 ms | Paired time ratio [95% interval] |
| --- | ---: | --- | ---: | ---: | ---: |
| First | 4 | paused | 28.363 / 133.962 | 10.036 / 28.098 | 2.844 [2.771, 2.972] |
| First | 4 | drain | 9.350 / 88.760 | 9.818 / 211.268 | 0.958 [0.932, 1.006] |
| First | 1 | paused | 28.130 / 45.824 | 10.074 / 25.974 | 2.805 [2.747, 2.992] |
| First | 1 | drain | 9.249 / 56.907 | 9.530 / 149.589 | 0.978 [0.924, 1.016] |
| Repeat | 4 | paused | 28.248 / 169.023 | 9.866 / 42.738 | 2.891 [2.628, 4.691] |
| Repeat | 4 | drain | 9.361 / 14.771 | 9.536 / 61.490 | 0.994 [0.959, 1.022] |
| Repeat | 1 | paused | 27.703 / 284.893 | 9.877 / 26.736 | 2.835 [2.807, 2.913] |
| Repeat | 1 | drain | 9.269 / 44.513 | 9.392 / 139.314 | 0.980 [0.954, 1.027] |

Each row has 12 pairs of processes with nine measured scans per process
after three warmups. The table gives pooled median and nearest-rank p99,
then the median of the 12 ratios of baseline to updated process medians.
Intervals resample paired ratios 5,000 times. Higher ratios favor the
updated client. Intervals are individual and the short tails are noisy.

The 16 empty polls took about 18 ms in aggregate before the change and
6 μs afterward at the median. The full paused scan improved by 2.80–2.89×
across placements and runs. In the [reversed-order run](repeat-resources.csv.gz)
the median CPU time per process including all three warmups fell from
374 to 149 ms on CPU 4 and 391 to 140 ms on CPU 1.

### Ordinary drains still need investigation

In both runs the new client's unpaused drain had a higher observed p99
on both CPUs. Median paired intervals included one. A separate
[drain-only check](drain.csv.gz) ran all 24 possible process orders of the
two builds and a second process of each. Each build supplied 432 measured
scans per CPU. The [report](drain_report.py) resamples whole paired
blocks, including both processes, 5,000 times.

| CPU | Baseline / updated p99 ms | p99 ratio [95% interval] | Process CPU ratio [95% interval] |
| --- | ---: | ---: | ---: |
| 4 | 22.206 / 26.860 | 0.827 [0.328, 1.950] | 0.989 [0.960, 1.022] |
| 1 | 40.438 / 36.715 | 1.101 [0.312, 2.771] | 0.997 [0.961, 1.047] |

The two processes of the same updated binary on CPU 4 gave a p99 ratio
of 2.497 [1.050, 4.496]. That makes causal attribution unreliable. Keep
the earlier losses visible and repeat on dedicated hosts at a fixed
arrival rate before claiming neutral or improved tails.

## Ordinary reads and rejected variants

- In [eight single-partition controls](final-controls.json), the full-scan
  median ratio ranged from 0.967 to 1.042. Seven intervals included one.
  Full-scan p99 rose in three cases. At 64 records per batch,
  `read_uncommitted` and cap 256 it rose from 8.48 to 26.32 ms.
  [Raw samples](final-controls.csv.gz) cover both isolation settings,
  batches of 1 and 64, and caps of 256 and 8,192. Each case uses 20 paired
  processes with 11 measured scans per build and process.
- [Skipping output construction after crossing the budget](skip.patch)
  still decoded the same records on each poll. [Three ordinary-read
  intervals](skip-controls.json) indicated slower scans. See the
  [paused scans](skip.csv.gz) and [controls](skip-controls.csv.gz).
- [Remembering only short-record charges](held.patch) missed the full
  decoder. The offset delta at 8,192 needs three varint bytes, so the
  16,384-record batch falls back. The [paired results](held.csv.gz)
  were inconclusive for paused reads. See [controls](held-controls.csv.gz)
  and [summary](held-controls.json).

This is a comparison with previous Rust on a local fixture. A real broker,
Java, librdkafka, alternative clients, remote hosts, a common offered load
and throughput at a shared p99 budget remain open. Keep it separate from
the [broker study](../rf1-fetch-pages-20261216/native/README.md).

## Reproduce

Run the offline checker from the repository root with Python 3.11+,
Bash and gzip. The live comparison uses Linux CPUs 0, 1 and 4, the two
commits above, stable Rust and the locked dependencies. It leaves raw
results in a new temporary directory. Substitute `skip` or `held` for
`final` to reproduce the exploratory builds.

```bash
D=docs/evidence/perf/consumer-paused-20261216
bash "$D/replay.sh" verify
cargo test --locked --test fetch_buffer_budget -- retained_short_batch blocked_replay
bash "$D/replay.sh" final
```
