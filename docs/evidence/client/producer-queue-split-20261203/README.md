# Producer queue selection and cleanup latency

The producer worker retains its four-million-record queue after a homogeneous
sticky-partition selection. The old responsiveness test returned its length
and dropped all records immediately on the single-thread Tokio runtime.
The test exceeded its 80 ms limit in a full optimized run (115.66 ms) and
in isolation (127.91 ms) at
[5d3acc76](https://github.com/mingley/partitionline/commit/5d3acc760d84142492666e1bb96a6eb37bc37d2c).
The same unoptimized case passed.

Six local runs measured the scan, the 30 ms sibling timer and destruction of
the returned records. Each used the real `Pending` type, the test's four
million inputs and the same `partition_pending` implementation. The caller
held the completed queue in three runs. In the other three, the worker
dropped it immediately before returning its result.

| Who drops the queue | Split ms | Sibling timer ms | Drop ms |
| --- | ---: | ---: | ---: |
| Worker | 7.582 | 353.656 | 346.047 |
| Caller after timing | 4.624 | 31.731 | 79.153 |
| Caller after timing | 4.666 | 30.784 | 83.926 |
| Worker | 4.644 | 87.099 | 82.428 |
| Caller after timing | 4.632 | 30.735 | 81.688 |
| Worker | 4.617 | 88.791 | 84.148 |

The revised regression keeps the original 80 ms limit and 30 ms timer. It
joins the worker and checks that all four million records were retained.
A separate first-poll assertion proves the walk yields after 1,024 visits,
even on a fast host. Synchronous bulk destruction remains measurable. These
trials qualify the scope of a client scheduling test. Network Produce
latency and broker readback have separate measurements.
[Raw microseconds](trials.txt) · [Fixed-broker client comparison](../../perf/rf1-client-broker-20261203/README.md) · [Fixed-Java broker comparison](../../perf/fixed-java-rf1-20261203/README.md)

## Reproduce

Use stable Rust 1.100.1 on Linux x86_64. The recorded AMD EPYC 9V74 VM had
a four-vCPU quota. The opt-level 1 diagnostic runs on a single-thread Tokio
runtime. The patch adds a diagnostic function and example only in the
temporary checkout. No Kafka server is needed.

```bash
evidence="$PWD/docs/evidence/client/producer-queue-split-20261203"
work=$(mktemp -d)
git worktree add --detach "$work/source" 5d3acc760d84142492666e1bb96a6eb37bc37d2c
git -C "$work/source" apply "$evidence/probe.patch"
(
  cd "$work/source"
  CARGO_PROFILE_DEV_OPT_LEVEL=1 CARGO_TARGET_DIR="$work/target" \
    cargo run --locked --example queue_split_diagnostic
)
```

Run the product regression in the current checkout with either test profile.

```bash
cargo test --locked --lib producer::tests::splitting_many_queued_records_does_not_hold_the_caller -- --exact
CARGO_PROFILE_TEST_OPT_LEVEL=1 cargo test --locked --lib \
  producer::tests::splitting_many_queued_records_does_not_hold_the_caller -- --exact
```
