# Contributing

Bug reports, fixes and benchmark results are welcome.

## Set up

You need the latest stable Rust, a C compiler and the `openssl` command, which
the tests use to make certificates.

```sh
git clone https://github.com/mingley/partitionline
cd partitionline
cargo test --lib
```

## Before you open a pull request

```sh
cargo fmt
cargo clippy --all-targets --all-features -- -D warnings
cargo build --locked --example verifiable_producer --example verifiable_consumer
RUST_TEST_THREADS=1 cargo test --locked --all-targets
bash scripts/ci-docs.sh
```

Build the two examples first, because some tests run them. The broker and
schema crates have their own manifests:

```sh
cargo test --locked --manifest-path partitionline-broker/Cargo.toml
cargo test --locked --manifest-path partitionline-schema/Cargo.toml --all-features
```

## Test against a real Kafka

| Check | Command |
|---|---|
| Basic client checks, with Docker | `bash scripts/ci-broker-smoke.sh` |
| TLS and SASL | `bash scripts/ci-auth-smoke.sh` |
| Without Docker | `bash scripts/ci-native-kafka.sh start`, then `SKIP_DOCKER=1 bash scripts/ci-broker-smoke.sh` |
| Fuzzing, with nightly Rust | `bash scripts/ci-fuzz-smoke.sh` |
| Dependencies | `bash scripts/ci-deny.sh` |

On macOS, install `coreutils` for its `gtimeout`.

## Ground rules

- No `unsafe` code in the client.
- No librdkafka and no C compression library in the default features.
- A speed claim needs numbers. Follow
  [these steps](docs/benchmark.md#get-a-result-worth-sharing).
- When you add a Java equivalent, name the Java method and the API versions in
  the commit message.
- Keep raw captures and logs out of `docs/evidence`. See its
  [README](docs/evidence/README.md).

## Write docs people can use

- Put the answer first. Use short sentences and everyday words.
- Use a table for facts that people look up.
- Every Rust example on the public pages is compiled in CI. Check yours with
  `python3 scripts/check-doc-examples.py`.
- Planning notes and work logs go in `docs/internal`, not on the public pages.

## Find your way around

| Looking for | Go to |
|---|---|
| How the client works | [docs/design.md](docs/design.md) |
| All the user docs | [docs/index.md](docs/index.md) |
| Planned work | [docs/plan/next-work.md](docs/plan/next-work.md) |
| Releases | [docs/RELEASE.md](docs/RELEASE.md) |

Contributions are licensed as MIT OR Apache-2.0, like the project.
