# Producer shutdown after 32 concurrent sends

On 16 December 2026, the median interval from the final acknowledgement
through close fell from **12.72 to 6.41 ms** and **12.66 to 6.38 ms** on
two CPU placements. The Java client still finished this stage sooner.
The separate timing of delivery varied substantially.

## Why shutdown changed

[Previous Rust](https://github.com/mingley/partitionline/commit/469ec5c2addaa1cf8a0ff9789b4391eb9f9f22ea)
removed all three control handles, then aborted and waited for each task
in turn. Cancelling `Producer::close` during the first wait could leave
the other tasks running while another producer handle remained alive.
The [regression test](../../../../../tests/produce_cancel.rs) reproduced
this by dropping the future immediately after the control handles left
the registry. It failed on the previous source.

[Updated Rust](https://github.com/mingley/partitionline/commit/4b9f68b4d3d83524f27a666f7177595d46130832)
signals all tasks in each phase before yielding. It skips the wait for
an empty, inactive metadata refresh list. Each control or worker phase
shares one socket wait. With one published worker and no refresh, the
number of waits drops from six to three. The control phase still finishes
before the second worker snapshot. Shutdown retains per-task cancellation
budgets, retired-worker tracking and the final wait after dropping the
producer. Await close to completion and check each delivery result.

## Timing and verification

Each placement used a new single-node Apache Kafka 4.4.0 broker. We repeated
the [scheduled 32-send workload](../README.md#what-ran) with the same
[public Rust](../cold_send.rs) and [Java](../ColdProducer.java) programs.
The order was Java, previous Rust, updated Rust on A and the reverse on B.
There were 12 warmups and 60 measured bursts per client per placement, at
25 scheduled launches/s. An independent assigned Java consumer verified
all **13,824** records against their acknowledged offsets, including warmups.

All timings are in milliseconds. The last two columns show ratios with
95% block-bootstrap intervals. Values below one favor updated Rust.

| CPU placement | Clock | Previous Rust | Updated Rust | Java | Updated / previous | Updated / Java |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| A | After last acknowledgement p50 | 12.72 | 6.41 | 3.66 | 0.504 (0.503–0.508) | 1.755 (1.368–4.446) |
| A | After last acknowledgement p99 | 38.79 | 14.21 | 9.22 | 0.366 (0.169–1.104) | 1.541 (0.711–1.646) |
| A | Scheduled start to close p50 | 22.09 | 12.39 | 76.26 | 0.561 (0.024–1.710) | 0.162 (0.025–0.586) |
| A | Scheduled start to close p99 | 784.96 | 331.31 | 778.18 | 0.422 (0.028–0.567) | 0.426 (0.032–0.594) |
| A | Last acknowledgement p50 | 9.41 | 6.02 | 68.49 | 0.640 (0.012–3.227) | 0.088 (0.012–0.489) |
| A | Individual record p99 | 772.08 | 324.65 | 769.81 | 0.420 (0.018–0.571) | 0.422 (0.020–0.584) |
| B | After last acknowledgement p50 | 12.66 | 6.38 | 1.58 | 0.504 (0.503–0.505) | 4.051 (3.112–5.708) |
| B | After last acknowledgement p99 | 13.51 | 6.98 | 10.75 | 0.517 (0.484–0.527) | 0.649 (0.609–1.021) |
| B | Scheduled start to close p50 | 17.28 | 13.59 | 27.43 | 0.786 (0.732–0.876) | 0.496 (0.362–0.648) |
| B | Scheduled start to close p99 | 55.35 | 51.51 | 89.57 | 0.931 (0.556–1.493) | 0.575 (0.344–0.908) |
| B | Last acknowledgement p50 | 4.63 | 7.25 | 23.57 | 1.565 (1.314–1.937) | 0.308 (0.205–0.412) |
| B | Individual record p99 | 42.71 | 44.96 | 82.62 | 1.053 (0.543–3.047) | 0.544 (0.280–0.981) |

The interval after the last acknowledgement includes collecting results,
checking metrics and closing the producer. The [analysis](../analyze.py)
computes it per burst as `done_ns - max(release_ns + end_ns)`. Time from
the scheduled start also includes any delay from the previous burst.
The [raw receipts](receipts.tar.gz), [execution order and hashes](run.log)
and [full summary](summary.json) retain both clocks.

On A, severe delays affected all clients. In the slowest updated Rust
burst, 302 ms of the 325 ms to final acknowledgement had already elapsed
before releasing the sends. On B, the median to the last acknowledgement
rose from 4.63 to 7.25 ms against previous Rust. Neither per-record p99
upper bound against Java cleared 0.50. These short runs do not establish
a delivery improvement, sustained throughput or a 2× lead. Measure larger
numbers of producers on independent hosts, including overlapping shutdown
and reconnects, and keep queue teardown under load separate.

## What passed locally

- The public close and cancellation suites passed with default and all
  features. After sending to three partitions on separate connections,
  both `close` and `close_timeout` finished all workers and released
  all four sockets, including the metadata socket. The focused library
  run passed 67 cases covering socket and worker shutdown.
- [Hosted InitProducerId](https://github.com/mingley/partitionline/actions/runs/49877113913/job/153702750623)
  on the previous revision stopped after four HTTP 429 responses from Maven.
  On the updated client, the [conformance runner](../../../../../tests/conformance/run-init-producer-id-v6.py)
  verified 39 request/response pairs in each feature profile against the
  SHA-256-pinned, locally cached 4.1.2, 4.2.1 and 4.3.1 Java libraries.
  This local result leaves the hosted failure open.
- The [transaction probe](transactions.py) ran the Rust
  [commit, abort, commit test](../../../../../tests/init_producer_id_v6.rs)
  on a separate fresh Kafka 4.4.0 broker, with a fresh topic per feature
  profile. An [independent Java reader](ReadHistory.java) saw committed
  records at offsets 0, 1 and 5 under both isolation levels. Offset 3
  appeared only in uncommitted reads. Both reached end offset 7.
  [Exact histories](history.txt) cover ordinary transactions on RF1.
  Replicated recovery, fencing, prepared transactions and authenticated
  failover require separate checks.

## Reproduce from a full checkout

Use the [same dependencies and CPU placement](../README.md#reproduce).
The offline command verifies receipts and recomputes the reports.
The live command builds the two revisions in separate directories, runs
the 32-send comparison, then verifies the transaction history against Java.

```bash
runner=docs/evidence/perf/cold-producer-20261216/replay.sh
bash "$runner" verify
K=/absolute/path/kafka_2.13-4.4.0 bash "$runner" close
```
