# Working on Partitionline

Three Cargo packages, each with its own manifest and lockfile:

| Path | Package |
|---|---|
| `.` | The Kafka client |
| `partitionline-broker/` | The experimental broker |
| `partitionline-schema/` | Schema Registry support |

## Where things are

| Task | Start here |
|---|---|
| Build, test and check style | [CONTRIBUTING.md](CONTRIBUTING.md) |
| Understand the client | [docs/design.md](docs/design.md) |
| Find a user page | [docs/index.md](docs/index.md) |
| See what is supported | [docs/support.md](docs/support.md), [tests/conformance/features.json](tests/conformance/features.json) |
| Pick up planned work | [docs/plan/next-work.md](docs/plan/next-work.md), [docs/plan/tasks.json](docs/plan/tasks.json) |
| Check speed against the 2× goal | `python3 -B scripts/benchmark-goal.py` |
| Look up a past experiment | [docs/evidence/README.md](docs/evidence/README.md) |
| Read work logs and old plans | [docs/internal](docs/internal/README.md) |

## Client code

| Behavior | Code | Tests |
|---|---|---|
| Producing and transactions | `src/producer.rs` | `tests/produce_cancel.rs`, `tests/producer_close_errors.rs` |
| Fetching and buffering | `src/consumer.rs` | `tests/fetch_buffer_budget.rs` |
| Groups | `src/group.rs` | `tests/consumer_close_commit.rs` |
| Share groups | `src/share.rs` | `tests/full_surface.rs` |
| Admin | `src/admin.rs` | `tests/list_transactions_routing.rs`, `tests/offset_client.rs` |
| Connections, TLS and SASL | `src/net.rs` | `tests/bootstrap_handshake.rs`, `tests/credential_redact.rs` |
| Wire formats | `src/protocol/` | `tests/protocol_oracles.rs` |

## Rules for the docs

- Public pages are `README.md` and `docs/*.md`. They ship in the crate, so they
  can only link to packaged files or full GitHub URLs.
- Logs, plans and proposals go in `docs/internal/`.
- `docs/benchmark.md` shows results. Raw data goes in `docs/evidence/`.
