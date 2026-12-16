# Working on Partitionline

This repository contains three Cargo packages. The root package is the
asynchronous Rust Kafka client. The standalone RF1 server lives in
`partitionline-broker/`. Schema Registry support lives in
`partitionline-schema/`. Each companion has its own manifest and lockfile.

| Find or verify | Entry point |
| --- | --- |
| Choose a client or broker task | [Current priorities](docs/plan/next-work.md), [task registry](docs/plan/tasks.json) and [task selection](docs/plan/README.md#find-ready-work) |
| Check the 2× client and broker goal | Run `python3 -B scripts/benchmark-goal.py --json` for [fixed-reader comparisons and scheduled p99](docs/evidence/perf/short-records-20261216/README.md). Add `--study original` for earlier scans. See the [measurement plan](docs/plan/performance-leadership.md#measuring-the-competitive-margin) and [rejected Fetch optimization](docs/evidence/perf/fetch-reserve-20261216/README.md). |
| See what works with real peers | [Support matrix](docs/support.md), [feature registry](tests/conformance/features.json) and [current results](docs/STATUS.md) |
| Diagnose long Fetch disconnects, large ListOffsets calls or repeat connections | [RF1 request limits](docs/broker-operations.md#request-limits-and-fetch-timeouts), [client retries](docs/evidence/perf/consumer-leader-lookups-20261216/README.md) and [identical Fetch pages](docs/evidence/perf/rf1-fetch-pages-20261216/README.md). Run `bash docs/evidence/perf/rf1-fetch-pages-20261216/replay.sh verify` offline. |
| Diagnose Fetch error 42 or topic blocks that repeat | [Java-generated Fetch v4–6 frames](docs/evidence/perf/rf1-split-fetch-20261216/README.md) and [RF1 regression tests](partitionline-broker/tests/fetch.rs). Run `python3 -B docs/evidence/perf/rf1-split-fetch-20261216/split.py` offline. |
| Check cluster discovery, negotiated APIs or KIP-848 `group.remote.assignor` | [Read-only Rust example](examples/describe_cluster.rs), [Java wire oracle and live group replay](docs/evidence/client/discovery-assignor-20261216/README.md), [broker registry](tests/conformance/broker/implemented-api-versions.json) |
| Verify ApiVersions v5, startup latency or cold JoinGroup errors | [RF1 and Apache 4.4 Java probes, paired timings and Rust rejoin](docs/evidence/perf/rf1-discovery-20261216/README.md), [subscription allocations and wire captures](docs/evidence/perf/join-subscription-reuse-20261216/README.md) |
| Check cold `Producer::send`, repeated `Admin::list_offsets` or RF1 Metadata | [Java readback, latency and error 42](docs/evidence/perf/cold-producer-20261216/README.md) and [RF1 Metadata controls](docs/evidence/perf/rf1-empty-metadata-20261216/README.md). Run `bash docs/evidence/perf/cold-producer-20261216/replay.sh verify` to check both studies offline. |
| Diagnose ListOffsets error 42 or change `--list-offsets-mode` | [Operator migration guide](docs/broker-operations.md#choosing-listoffsets-behavior-for-operator-serve) and [Java cases, Rust clients and warm scheduled timings](docs/evidence/perf/rf1-list-offsets-20261216/README.md). Run `bash docs/evidence/perf/rf1-list-offsets-20261216/replay.sh verify` offline. |
| Check ambiguous ListOffsets replies or multi-partition client latency | [Client tests, raw samples and replay](docs/evidence/perf/rf1-list-offsets-20261216/client/README.md). Run `bash docs/evidence/perf/rf1-list-offsets-20261216/client/replay.sh verify` to check the original and repeat separately. |
| Verify producer shutdown and ordinary transactions | [Cold shutdown clocks and Java visibility checks](docs/evidence/perf/cold-producer-20261216/close/README.md), [cancellation tests](tests/produce_cancel.rs) and [close errors](tests/producer_close_errors.rs). Use the `close` mode of the replay script above for live Kafka. |
| Diagnose rejected topic batches | [RF1 CreateTopics v2–4 limits and Apache wire frames](docs/evidence/perf/rf1-create-topics-20261216/README.md). Run `bash docs/evidence/perf/rf1-create-topics-20261216/replay.sh verify` offline. |
| Check transaction listing speed, retries or Admin shutdown | [Scheduled Java comparison, raw samples and replay](docs/evidence/perf/admin-list-transactions-20261216/README.md), [authenticated routing tests](tests/list_transactions_routing.rs) and [socket shutdown tests](tests/bootstrap_handshake.rs) |
| Diagnose Admin group offset latency | [Batched offset listings against Java](docs/evidence/perf/admin-offset-batch-20261216/README.md) and [socket reuse and coordinator changes](tests/offset_client.rs) |
| Diagnose busy Fetch loops, small polls or replica changes | [RF1 and Apache long polls](docs/evidence/perf/rf1-fetch-poll-20261216/README.md), [client scans](docs/evidence/perf/rf1-fetch-poll-20261216/client/README.md) and [preferred replica timings](docs/evidence/perf/rf1-fetch-poll-20261216/preferred/README.md). Run `bash docs/evidence/perf/rf1-fetch-poll-20261216/replay.sh verify` for offline wire checks. |
| Investigate slow Fetch requests | [4,500-record end-to-end broker comparison](docs/evidence/perf/fetch-framing-20261216/README.md), [client framing](docs/evidence/perf/fetch-framing-20261216/client/README.md), [RF1 journal reads](docs/evidence/perf/fetch-framing-20261216/broker/README.md), [warm and first Fetch controls](docs/evidence/perf/rf1-fetch-connection-20261216/README.md) |
| Exercise the product | [Client and broker quickstart](README.md#run-the-client-and-broker-locally) and [RF1 snapshot checksums, recovery and rollback](docs/broker-operations.md#back-up-and-verify-a-stopped-kafka-server) |
| Find the relevant code and tests | [Client design](docs/design.md), [broker README](partitionline-broker/README.md), [schema README](partitionline-schema/README.md) and [contributor commands](CONTRIBUTING.md) |
| Compare read isolation with Java and librdkafka | [Per-workload throughput, first delivery, p99 and broker readback](docs/evidence/perf/poll-window-20261204/README.md), [transaction visibility receipts](docs/evidence/perf/stable-fetch-20261204/transaction-receipt.json) |
| Investigate classic Kafka group joins, assignment or offset ownership | [Mixed Rust/Java transfers, coordinator elections, wire versions and assignment benchmarks](docs/evidence/perf/sticky-balance-20261205/README.md), [subscription encoding and executor pacing](docs/evidence/perf/group-subscription-20261204/README.md) |
| Check a speed or release claim | [Benchmark contract](docs/benchmark-contract.md), [separate client and broker comparisons](docs/benchmark.md#reproduce-the-client-and-broker-comparisons), [RF1 journal reads, Kafka wire versions, external-reader throughput and tail regressions](docs/evidence/perf/rf1-window-reads-20261204/README.md) and [release guide](docs/RELEASE.md) |

The [documentation index](docs/index.md) covers installation, migration,
operations and troubleshooting. Source-level task and evidence links work on
the checked-out revision. Packaged guides use pinned links for repository-only
material.
