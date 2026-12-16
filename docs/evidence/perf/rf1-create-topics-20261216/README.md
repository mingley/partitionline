# CreateTopics v2–4 on RF1 and Apache Kafka 4.4.0

On 16 December 2026 the ordinary RF1 listener at `7a2e660b` matched all
36 request and response pairs from a fresh Kafka 4.4.0 KRaft broker.
Both ran on Linux x86-64 over loopback PLAINTEXT with broker ID 7 and
one default partition. These checks cover API 19 and ordinary RF1 topics
without config overrides. They measure correctness only.

## When one topic fails validation

A failed name used to block a later topic in the same request when their
names differed only by a period and an underscore. For example, create
`a.b` with zero partitions followed by `a_b` with one partition. Both
request one replica. Check each result before retrying.

| Operation | RF1 `43dc478e` | RF1 `fc2ab7e5` and Apache Kafka 4.4.0 |
| --- | --- | --- |
| Validate only | 37, 17 | 37, 0 |
| Create | 37, 17 | 37, 0 |
| Retry creation | 37, 17 | 17, 36 |

Error 37 rejects the partition count. The valid topic can now succeed.
On retry, `a.b` conflicts with the persisted name (17) and `a_b` already
exists (36). RF1 still prevents two valid siblings from reserving the
same normalized name. The [operator test](../../../../partitionline-broker/tests/operator_server.rs)
checks that local rule, restarts after creation and compares the catalog
journal before and after retries.

The [Rust Admin probe](siblings.rs) verified those codes against fresh
local servers. [Nine additional calls per server](siblings.json) used
distinct name pairs for each wire version. Six validation and creation
frames matched Apache byte for byte after the fix. The three retry
responses have the same per-topic codes but different text. Apache
names the conflicting topics. RF1 gives a generic description. The
probe used the release client and original release server from
`43dc478e` and a debug build of the fixed server. It measures no timing.

From the repository root, `python3 -B docs/evidence/perf/rf1-create-topics-20261216/siblings.py`
checks the saved responses offline. For a fresh comparison, set `K` to the
Apache Kafka 4.4.0 distribution, then run these Bash commands.

```sh
here=docs/evidence/perf/rf1-create-topics-20261216
out=$(mktemp -d)
git archive 43dc478ea6f340085d5d2823879e6ab0a1a57973 Cargo.toml Cargo.lock clippy.toml README.md src examples partitionline-broker | tar xf - -C "$out"
cp "$here/siblings.rs" "$out/examples/"
CARGO_TARGET_DIR="$out/c" cargo build --locked --release --manifest-path "$out/Cargo.toml" --example siblings
CARGO_TARGET_DIR="$out/b" cargo build --locked --release --manifest-path "$out/partitionline-broker/Cargo.toml" --bin operator
mkdir "$out/fixed"
git archive fc2ab7e5ca064fbd970ac44c8ce697afa14e503d partitionline-broker | tar xf - -C "$out/fixed"
CARGO_TARGET_DIR="$out/a" cargo build --locked --manifest-path "$out/fixed/partitionline-broker/Cargo.toml" --bin operator
K="$K" python3 -B "$here/siblings.py" "$out/b/release/operator" "$out/a/debug/operator" "$out/c/release/examples/siblings"
```

## How to size a batch

Kafka has two limits. First, the
[controller](https://github.com/apache/kafka/blob/4.4.0/core/src/main/scala/kafka/server/ControllerApis.scala#L381-L408)
removes duplicate and reserved names. The
[partition check](https://github.com/apache/kafka/blob/4.4.0/metadata/src/main/java/org/apache/kafka/controller/ReplicationControlManager.java#L1151-L1167)
counts explicit assignments, requested partitions or the configured default.
The second limit is [10,000 controller records](https://github.com/apache/kafka/blob/4.4.0/metadata/src/main/java/org/apache/kafka/controller/QuorumController.java#L174-L180).
Each successful topic in this profile needs
[one topic record plus one per partition](https://github.com/apache/kafka/blob/4.4.0/metadata/src/main/java/org/apache/kafka/controller/ReplicationControlManager.java#L797-L809).
Both checks apply to validation and creation. Lower local resource limits still apply.

| New RF1 partitions | Result on both brokers |
| --- | --- |
| 6,000 + 3,998 | Validation succeeds with exactly 10,000 records |
| 6,000 + 3,999 or 4,000 | Error 44, controller record limit |
| 6,000 + 4,001 | Error 44, partition limit |

For a policy failure, split the batch before retrying. The response includes
every original row, even repeated names. The probes require the distinct
[batch](https://github.com/apache/kafka/blob/4.4.0/metadata/src/main/java/org/apache/kafka/controller/errors/EventHandlerExceptionInfo.java#L78-L83)
and partition messages. They also cover manual assignments, the v4 default
and a reserved name. Each version attempts two rejected writes, then creates
the same names with one partition each to check for partial creation.

At `6b0debfa` a 6,000 + 4,001 request created both topics in the operator
regression test. The [old wire run](before.json) therefore uses validation
only. The previous binary came from `48d0bef5` with identical broker sources,
manifest and lockfile. The [new RF1](after.json) and [Apache](apache.json)
files contain identical hex frames, including length prefixes. The
[operator regression](../../../../partitionline-broker/tests/operator_server.rs)
also checks that the catalog journal stays byte-identical across rejected
writes, successful dry runs and a bad topic name. These cases do not
qualify replicated writes, ACL filtering, other Kafka versions or flexible
CreateTopics versions. RF1 still rejects configuration overrides.

## Reproduce

From the repository root run the first command offline. For a fresh live
comparison use the second with Rust 1.100.1, JDK 21.0.12.1 and the
[Apache installation used for discovery](../rf1-discovery-20261216/README.md).
The script builds both revisions, starts isolated brokers and compares
each frame to the retained bytes. It prints the working directory.

```sh
bash docs/evidence/perf/rf1-create-topics-20261216/replay.sh verify
K=/path/to/kafka_2.13-4.4.0 bash docs/evidence/perf/rf1-create-topics-20261216/replay.sh live
cargo test --locked --manifest-path partitionline-broker/Cargo.toml --test operator_server rf1_create_topics_checks_the_partition_limit_before_any_mutation
python3 -B scripts/check-broker-api-matrix.py
```

The SHA-256 of `kafka-metadata-4.4.0.jar` was
`26ba6ebbf022a19e9420e18fa1d382fff1c007828b6bf32032c854dd00e81079`.
The RF1 operator hashes were
`77173eadb2cc679b79679d9f6f209dd582592666ad1775cf90c34a510aaeaae8`
and `fef1d21ee4c158bfdc4907c1afc674bdbe7a7009d19074f663c1612fd7ae8fbd`.
