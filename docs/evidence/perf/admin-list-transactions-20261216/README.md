# Kafka ListTransactions on a fresh Admin and a warm connection

On 16 December 2026 the Rust client at `4b094c76` used two authenticated sockets
instead of five in a two-broker retry test. On Apache Kafka 4.4.0 it reduced
the median creation-plus-first-listing time in all four local comparisons.
At a fixed 500 requests/s, Java’s median warm latency was **1.38× and
1.37×** Rust’s. Both runs missed the 2× target. Tail estimates were
unstable and Java closed much sooner. A [follow-up](#shutdown-follow-up)
reduced median close time by 49% after serial calls. Java still led on median close.

## Measured latencies

Times below are microseconds. Ratios above 1 favor the updated Rust
client. Parentheses show paired 95% bootstrap intervals. Empty listings,
a single broker and one outstanding request are the only live workload.

| CPU | Clock | Old Rust | New Rust | Same build again | Java | Old / new | Java / new |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 0 | Create + first p50, serial | 1,002 | 749 | 769 | 4,056 | 1.34 (1.23–1.47) | 5.41 (4.89–6.68) |
| 4 | Create + first p50, serial | 995 | 827 | 797 | 5,489 | 1.20 (1.11–1.29) | 6.63 (5.46–7.59) |
| 0 | Warm p50, serial | 116 | 103 | 101 | 194 | 1.12 (1.08–1.17) | 1.88 (1.75–2.03) |
| 4 | Warm p50, serial | 106 | 96 | 95 | 189 | 1.11 (1.06–1.15) | 1.98 (1.86–2.11) |
| 0 | Warm p50, 500/s | 341 | 320 | 323 | 443 | 1.06 (1.04–1.10) | 1.38 (1.34–1.43) |
| 4 | Warm p50, 500/s | 351 | 326 | 327 | 447 | 1.08 (1.05–1.11) | 1.37 (1.33–1.42) |
| 0 | Warm p99, 500/s | 12,851 | 2,281 | 4,715 | 4,848 | 5.63 (1.02–11.05) | 2.13 (1.61–3.76) |
| 4 | Warm p99, 500/s | 3,089 | 7,817 | 5,494 | 10,433 | 0.40 (0.11–1.15) | 1.33 (0.30–5.06) |
| 0 | Close p50, serial | 6,456 | 4,253 | 4,251 | 625 | 1.52 (1.51–1.52) | 0.15 (0.13–0.18) |
| 4 | Close p50, serial | 6,475 | 4,253 | 4,260 | 680 | 1.52 (1.52–1.53) | 0.16 (0.15–0.17) |

At 500/s, calls over the 2 ms spacing fell from 79 to 30 of 2,880 on
CPU 0 and rose from 57 to 84 on CPU 4. On CPU 0 the identical binary's
p99 was 2.07× the first process's p99. First-use p99 in that workload
rose from 5.14 to 9.81 ms on CPU 0. These results leave the tail change
unresolved. No matched-latency throughput, independent hosts, sustained
load, live multi-broker transactions, TLS performance, librdkafka or
other client implementations were qualified.

### Shutdown follow-up

The first run exposed a wait on every Admin socket followed by one more
wait on the whole client. At `2d905bff` Admin signals all sockets, performs
the same terminal shutdown on each and gives their watches one shared
opportunity to finish. A [held offset socket](../../../../src/admin.rs)
used to delay independent sockets for the full two-second test budget.
The regression now observes EOF on the other two sockets before releasing
the held stream. [Public TCP and TLS tests](../../../../tests/bootstrap_handshake.rs)
also check that three live listing sockets or a TLS connection close
before the method returns.

After serial listings the median close fell from **4.26 to 2.17 ms** on
CPU 0 and from **4.25 to 2.17 ms** on CPU 4. Java still closed sooner at
0.61 and 0.60 ms. With scheduled arrivals the new client also closed
sooner than the old one, although the listing measurements were mixed.

| CPU | Clock in µs | Prior Rust | Updated Rust | Same build again | Java | Prior / updated | Java / updated |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 0 | Close p50, serial | 4,257 | 2,166 | 2,174 | 609 | 1.97 (1.96–1.97) | 0.28 (0.27–0.29) |
| 4 | Close p50, serial | 4,246 | 2,166 | 2,161 | 600 | 1.96 (1.96–1.97) | 0.28 (0.27–0.29) |
| 0 | Close p99, serial | 4,442 | 3,172 | 2,350 | 4,294 | 1.40 (1.37–1.89) | 1.35 (0.74–1.85) |
| 4 | Close p99, serial | 6,079 | 2,298 | 3,031 | 7,487 | 2.64 (1.88–16.50) | 3.26 (1.65–6.42) |
| 0 | Warm p50, 500/s | 327 | 338 | 334 | 453 | 0.968 (0.940–0.998) | 1.34 (1.29–1.39) |
| 4 | Warm p50, 500/s | 310 | 306 | 308 | 424 | 1.01 (0.98–1.04) | 1.39 (1.34–1.44) |
| 0 | Warm p99, 500/s | 6,095 | 2,343 | 3,192 | 11,211 | 2.60 (0.71–11.68) | 4.78 (1.37–13.69) |
| 4 | Warm p99, 500/s | 1,999 | 3,347 | 9,633 | 6,356 | 0.60 (0.04–2.34) | 1.90 (0.13–8.94) |

Keep the CPU 0 median regression of about 3.3% open. On CPU 4 the
scheduled maximum was 53.18 ms and the control p99 exceeded Java's.
Neither session resolved a change in scheduled listing p99 versus prior
Rust. Serial listing p99 rose from 382 to 491 µs and 360 to 451 µs,
also with intervals spanning a tie. Close occurs after these calls.
Isolate wake delay and service time before attributing the difference.

These are new sessions. Compare the two versions within this follow-up.
Do not chain speedups between studies. The replay uses the same schedule,
timing code and Kafka distribution as above. For this comparison `before`
means `4b094c76` and `after` and `repeat` mean `2d905bff`. The latter binary
has SHA-256 `92de4717020eff9b4be83f6dafa55bc8d5639a78299f3216a513bdb88e1432c9`.
See [CPU 0](close/cpu-0.jsonl.gz), [CPU 4](close/cpu-4.jsonl.gz) and
[all paired intervals](close/summary.json).

Two Linux response-time checks exceeded their original limits on the first
broad runs. With Clippy active, the 400,000-item feature decoder test took
107.09 ms against 80 ms. With all client features enabled, the ListOffsets
leader dial test took 429.57 ms against 400 ms. The latter times only the
offset call and does not call `Admin::close`. The same executables passed
ten standalone runs of each test and a serial repeat of both selections
(675 library tests, 154 integration tests with four external cases skipped).
Both limits are unchanged. The cause of each outlier remains unresolved.
Keep the release hold pending stable native results.

```sh
cargo test --offline --locked --lib -- admin::tests:: net::tests:: --test-threads 1
cargo test --offline --locked --all-features --test list_transactions_routing --test list_transactions_pattern_v2 --test bootstrap_handshake --test admin_response_reservation --test tls_shutdown_deadline --test offset_client --test group_coord_tls_retirement -- --test-threads 1
```

## Reuse and failure handling

The old client opened a dedicated connection even when the address in
Metadata matched its authenticated bootstrap socket. It also closed a live
socket after a fully decoded `COORDINATOR_LOAD_IN_PROGRESS` reply (14).
The client now reuses the socket on that broker. It still fetches fresh
membership for each listing, backs off under the original deadline and
limits retries. A removed or changed address cannot reuse the old dedicated
socket. The peer's negotiated version still controls each request.

The [routing tests](../../../../tests/list_transactions_routing.rs) use
two scripted TCP brokers with SASL/PLAIN. Two complete listings with one
loading reply on each broker opened five connections at `6b0debfa` and
two at `4b094c76`. The fixed client performs one SASL handshake and
authentication per broker, two Metadata requests and six ListTransactions
requests. A real disconnect at bootstrap forces a fresh handshake and
authentication. A moved broker can downgrade from v1 to v0 even while its
old socket remains open.

[24 SDK profiles](sdk-4.3.1.json) cover twelve scenarios per client with
the Java 4.3.1 SDK and Rust on scripted sockets. They include loading,
disconnects with and without authentication, mixed versions, deadlines and
errors 15, 16, 29 and 53. The final shutdown revision repeated these
checks and passed [22 pattern profiles](pattern-4.3.1.json), including
an endpoint downgrade. The SDK test exercises the per-broker and
complete Rust methods separately. Request counts across the two drivers therefore
measure different work. The timing run below uses only the complete method
against a real Kafka 4.4.0 broker.

## Measurement and replay

Each [Rust](list_live.rs) or [Java](ListLive.java) process lives through
one session. A block creates a new Admin, completes an unfiltered listing,
makes a burst of further calls on the same Admin and closes it. Every
result must be empty. Each error, unexpected listing, timeout, missing
sample or unclean exit fails the run. Clocks use monotonic nanoseconds.
The 30 s request deadline and empty PLAINTEXT broker are shared. Include
creation in first-use latency because Java starts a background client.
This measures cold connections in warm processes. It excludes process
startup, authentication and nonempty transaction state.

[run.py](run.py) starts an empty Kafka 4.4.0 KRaft broker per CPU session
using [the discovery setup](../rf1-discovery-20261216/verify.py). Each
active client shares the same one-core affinity within a run. The broker
can use CPUs 1–3 with two active JVM processors and 384 MiB heap. The Java
client has a 128 MiB heap and two active JVM processors on its one core.
Rust uses the current-thread Tokio runtime. The Linux x86-64 host has a
four-core cgroup quota. CPU 0 and CPU 4 are separate sessions on this host.

Per session and workload the four roles run serially through all 24
orders once for warmup, then five more cycles in seeded shuffled order.
Each block also randomizes which workload goes first. The control is
another process of the exact patched binary. Each role has 120 measured
fresh clients per workload and session.

- Serial bursts make 32 consecutive warm calls. Service times exclude
  the driver between calls. The sum is a diagnostic, with no matched
  latency budget.
- Scheduled bursts make 24 calls at 2 ms intervals. Each call is due at
  a fixed offset after first completion. A late caller retains the
  original schedule and skips no calls. Reported latency includes time
  waiting behind prior calls and timer wake delay. `over_interval`
  counts latencies above 2 ms. Short bursts do not establish sustained
  throughput at this offered load.

Raw [CPU 0](cpu-0.jsonl.gz) and [CPU 4](cpu-4.jsonl.gz) files include
warmup. Each line records phase, block, workload, role and a nanosecond
array of creation, first listing, pairs of start delay and service time,
then close. [analyze.py](analyze.py) validates the schedule and computes
nearest-rank percentiles. Each ratio divides a comparison percentile by
the patched percentile. The paired percentile bootstrap resamples 120
whole blocks 4,000 times per session, with the same indices across roles.
These exploratory 95% bounds omit cross-host variation and multiple
comparison corrections. The first-use p99 has just 120 observations.
[Full results](summary.json) retain all p50, p95 and p99 intervals.

Run these commands at the root of a full clone. The offline check used
Python 3.12 and NumPy 2.3.5. Live replay needs Linux CPUs 0–4, Rust
1.100.1, JDK 21.0.12.1 and Apache Kafka 4.4.0. It prints a fresh output
path. The original run reused the locked release build cache, with a
verified recompilation of each client from its archived sources.

```sh
bash docs/evidence/perf/admin-list-transactions-20261216/replay.sh verify
K=/path/to/kafka_2.13-4.4.0 bash docs/evidence/perf/admin-list-transactions-20261216/replay.sh live
K=/path/to/kafka_2.13-4.4.0 bash docs/evidence/perf/admin-list-transactions-20261216/replay.sh close
cargo test --locked --test list_transactions_routing --test list_transactions_pattern_v2
cargo test --locked --test bootstrap_handshake --test tls_shutdown_deadline --test group_coord_tls_retirement --test offset_client
cargo test --locked --lib -- admin::tests:: net::tests:: --test-threads 1
```

For the independent 4.3.1 routing checks set `JARS` to a directory with
`kafka-clients-4.3.1.jar`, and `SLF4J` to `slf4j-api-1.7.36.jar`. The
[runner](../../../../tests/conformance/run-list-transactions.py) checks
their hashes. It uses a JDK 21 and Linux process supervision.

```sh
binary=$(cargo test --locked --test list_transactions_routing --no-run --message-format=json |
    python3 -c 'import json,sys; print(next(event["executable"] for event in map(json.loads,sys.stdin) if event.get("executable") and event["target"]["name"] == "list_transactions_routing"))')
python3 -B tests/conformance/run-list-transactions.py --binary "$binary" --output "$(mktemp -d)/routing" --jars "$JARS" --slf4j "$SLF4J" --releases 4.3.1
binary=$(cargo test --locked --test list_transactions_pattern_v2 --no-run --message-format=json |
    python3 -c 'import json,sys; print(next(event["executable"] for event in map(json.loads,sys.stdin) if event.get("executable") and event["target"]["name"] == "list_transactions_pattern_v2"))')
python3 -B tests/conformance/run-list-transactions-pattern.py --binary "$binary" --output "$(mktemp -d)/pattern" --jars "$JARS" --slf4j "$SLF4J" --releases 4.3.1
```

| Initial timed build | SHA-256 |
| --- | --- |
| Rust `6b0debfa` | `2db60dd7514a0e6d5920c159e2158b63a77ded3a073e5bf71d805c0f00ddff1b` |
| Rust `4b094c76` and its control | `89aa625d1a3baf44f71dff0f82e8726da504de72478143679a974d0a77714567` |
| Java SDK 4.4.0 | `9e4514622675f9b24c83373d0d5b35dd7a4dba34bad69762fe90a9e54cfb71de` |
