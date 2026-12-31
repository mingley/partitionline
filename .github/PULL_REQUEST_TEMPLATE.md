## Summary

## Civilization plan

Which `docs/internal/CIVILIZATION.md` work package IDs does this move?

## Checklist

- [ ] `cargo fmt --all -- --check`
- [ ] `cargo clippy --all-targets --all-features -- -D warnings`
- [ ] `cargo test --all-targets`
- [ ] No new default C dependencies (librdkafka, OpenSSL, libzstd, Cyrus SASL)
- [ ] No unsigned Suite HOLD / signed-bench claim lifts
- [ ] CHANGELOG updated if user-facing
- [ ] Progress table in `docs/internal/CIVILIZATION.md` updated if a WP completes
