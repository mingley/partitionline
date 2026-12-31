#!/usr/bin/env bash
# Local civilization-bar checklist (docs/internal/CIVILIZATION.md success criteria).
# Does not publish. Broker/Docker steps skip cleanly when Docker overlay is
# unavailable unless REQUIRE_BROKER=1.
set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"

pass=0
fail=0
skip=0

ok() { echo "OK  $*"; pass=$((pass + 1)); }
bad() { echo "FAIL $*"; fail=$((fail + 1)); }
ski() { echo "SKIP $*"; skip=$((skip + 1)); }

echo "== Installable (pre-publish) =="
if grep -q '^rust-version = "1\.99"' Cargo.toml; then ok "Rust 1.99 minimum declared"; else bad "rust-version"; fi
if grep -q '^documentation = "https://docs.rs/partitionline"' Cargo.toml; then ok "docs.rs URL"; else bad "docs.rs URL"; fi
if bash scripts/ci-stable.sh >/tmp/pl-stable.log 2>&1; then
  ok "stable toolchain check"
else
  bad "stable toolchain check; see /tmp/pl-stable.log"
fi
if bash scripts/ci-docs.sh >/tmp/pl-docs.log 2>&1; then
  ok "rustdoc builds (docs.rs smoke)"
else
  bad "rustdoc build; see /tmp/pl-docs.log"
fi
if cargo package --allow-dirty --quiet; then ok "cargo package"; else bad "cargo package"; fi
if bash scripts/ci-crate-consumer.sh >/tmp/pl-crate-consumer.log 2>&1; then
  ok "packed crate downstream consumer"
else
  bad "packed crate downstream consumer; see /tmp/pl-crate-consumer.log"
fi
if cargo publish --dry-run --allow-dirty >/tmp/pl-publish-dry.log 2>&1; then
  ok "cargo publish --dry-run"
else
  bad "cargo publish --dry-run; see /tmp/pl-publish-dry.log"
fi
if DRY_RUN=1 bash scripts/post-publish-readme.sh >/tmp/pl-readme-dry.log 2>&1   && DRY_RUN=1 bash scripts/post-publish-adoption.sh >/tmp/pl-adoption-dry.log 2>&1   && DRY_RUN=1 bash scripts/post-publish-guide.sh >/tmp/pl-guide-dry.log 2>&1   && DRY_RUN=1 bash scripts/post-publish-migrate.sh >/tmp/pl-migrate-dry.log 2>&1; then
  ok "day1 README/ADOPTION/guide/migrate flip preflight (DRY_RUN=1)"
else
  bad "day1 four-file flip preflight; see /tmp/pl-{readme,adoption,guide,migrate}-dry.log"
fi
# Prefer shared API+sparse-index probe (User-Agent required; CDN 403 without it).
# shellcheck source=scripts/lib/crates-io.sh
source "$ROOT/scripts/lib/crates-io.sh"
name="$(sed -n 's/^name = "\(.*\)"/\1/p' Cargo.toml | head -1)"
ver="$(sed -n 's/^version = "\(.*\)"/\1/p' Cargo.toml | head -1)"
pl_crates_probe_version "$name" "$ver" "partitionline-civilization-check/1"
case "${PL_CRATES_IDENTITY_STATUS}" in
  present)
    ok "API and index identify ${name} ${ver}; consumer checked separately (${PL_CRATES_PROBE_DETAIL})"
    ;;
  absent)
    ok "${name} ${ver} not yet published (${PL_CRATES_PROBE_DETAIL}) — WP-0.5 owner token"
    ;;
  *)
    ski "crates.io probe inconclusive (${PL_CRATES_PROBE_DETAIL})"
    ;;
esac
if bash scripts/check-merge-ready.sh >/tmp/pl-merge-ready.log 2>&1; then
  ok "merge-ready (structural cut gate)"
else
  # Token WARN must not fail merge-ready; a hard FAIL here is a real blocker.
  if grep -q '^check-merge-ready: OK' /tmp/pl-merge-ready.log; then
    ok "merge-ready (structural cut gate)"
  else
    bad "merge-ready; see /tmp/pl-merge-ready.log"
  fi
fi
bash scripts/check-actions-hygiene.sh >/tmp/pl-actions-hygiene.log 2>&1 || true
if grep -q '^OK' /tmp/pl-actions-hygiene.log; then
  ok "actions hygiene (no stale queued zombies)"
elif grep -q '^WARN' /tmp/pl-actions-hygiene.log; then
  ski "actions hygiene: stale queued runs (owner cancel); see /tmp/pl-actions-hygiene.log"
else
  ski "actions hygiene inconclusive; see /tmp/pl-actions-hygiene.log"
fi

echo "== Verifiable =="
# Local mirror of Actions branch-lite (fmt/clippy/lib/fuzz_decode_smoke/docs) — evidence when GH is queued.
if bash scripts/ci-branch-lite.sh >/tmp/pl-branch-lite.log 2>&1; then
  ok "branch-lite gate (local mirror of Actions tip job)"
else
  bad "branch-lite gate; see /tmp/pl-branch-lite.log"
fi
if cargo test --lib --quiet; then ok "cargo test --lib"; else bad "cargo test --lib"; fi
if bash scripts/ci-deny.sh >/tmp/pl-deny.log 2>&1; then ok "cargo deny"; else bad "cargo deny; see /tmp/pl-deny.log"; fi
if [[ -f fuzz/fuzz_targets/decode_fetch_response.rs \
   && -f fuzz/fuzz_targets/decode_produce_response.rs \
   && -f fuzz/fuzz_targets/decode_metadata_response.rs \
   && -f fuzz/fuzz_targets/decode_group_responses.rs \
   && -f fuzz/fuzz_targets/decode_share_fetch_response.rs ]]; then
  ok "fuzz targets present (>=5: fetch/produce/metadata/group/share)"
else
  bad "fuzz targets missing"
fi
# Stable adversarial decode smoke (no nightly/libFuzzer). branch-lite also runs this.
if cargo test --test fuzz_decode_smoke --quiet >/tmp/pl-fuzz-decode.log 2>&1; then
  ok "fuzz decode smoke (group/share/txn + hot paths; no panic)"
else
  bad "fuzz decode smoke; see /tmp/pl-fuzz-decode.log"
fi
# Optional short libFuzzer smoke when toolchain is present (nightly + g++).
if command -v g++ >/dev/null 2>&1 && rustup toolchain list 2>/dev/null | grep -q nightly; then
  if FUZZ_SECONDS="${FUZZ_SECONDS:-5}" bash scripts/ci-fuzz-smoke.sh >/tmp/pl-fuzz-libfuzzer.log 2>&1; then
    ok "libFuzzer smoke (short)"
  else
    if [[ "${REQUIRE_FUZZ:-}" == "1" ]]; then
      bad "libFuzzer smoke; see /tmp/pl-fuzz-libfuzzer.log"
    else
      ski "libFuzzer smoke (failed soft); see /tmp/pl-fuzz-libfuzzer.log"
    fi
  fi
else
  ski "libFuzzer smoke (need nightly + g++; stable decode smoke still required)"
fi
broker_ok=0
if command -v docker >/dev/null 2>&1 && docker info >/dev/null 2>&1; then
  if bash scripts/ci-broker-smoke.sh >/tmp/pl-broker.log 2>&1 \
    && grep -q 'ci-broker-smoke: ok' /tmp/pl-broker.log; then
    ok "broker smoke (docker)"
    broker_ok=1
  elif grep -qiE 'overlay|invalid argument|failed to mount|docker run failed' /tmp/pl-broker.log; then
    echo "(docker overlay unavailable; trying native Kafka fallback)"
  elif [[ "${REQUIRE_BROKER:-}" == "1" ]]; then
    bad "broker smoke; see /tmp/pl-broker.log"
    broker_ok=1
  else
    # Soft-skip (exit 0 without "ok") is not evidence — fall through to native.
    echo "(docker smoke soft-skipped; trying native Kafka fallback)"
  fi
fi
if [[ "$broker_ok" -eq 0 ]]; then
  if bash scripts/ci-native-kafka.sh start >/tmp/pl-native-kafka.log 2>&1 \
    && SKIP_DOCKER=1 bash scripts/ci-broker-smoke.sh >/tmp/pl-broker.log 2>&1 \
    && grep -q 'ci-broker-smoke: ok' /tmp/pl-broker.log; then
    ok "broker smoke (native Kafka)"
    # Leave shared native broker up for later integrity/latency (Lab A / tip chain).
    # Stopping here forced Connection refused between broker → integrity and
    # greenwashed as a soft miss under agent load. Opt-in old behavior:
    # STOP_NATIVE_AFTER_BROKER=1.
    if [[ "${STOP_NATIVE_AFTER_BROKER:-0}" == "1" ]]; then
      bash scripts/ci-native-kafka.sh stop >/dev/null 2>&1 || true
    fi
  else
    if [[ "${REQUIRE_BROKER:-}" == "1" ]]; then
      bad "broker smoke; see /tmp/pl-broker.log /tmp/pl-native-kafka.log"
    else
      ski "broker smoke (no usable Docker/native broker)"
    fi
  fi
fi
# TLS + PLAIN/SCRAM/OAUTHBEARER (SASL_SSL) — isolated ports; soft-skips without Java/Kafka.
# Explicit "skipping" (missing tooling) may SKIP; any other failure is FAIL —
# soft-skip must not greenwash broken auth.
if bash scripts/ci-auth-smoke.sh >/tmp/pl-auth.log 2>&1 \
  && grep -q 'ci-auth-smoke: ok' /tmp/pl-auth.log; then
  ok "auth smoke (TLS + PLAIN/SCRAM/OAUTHBEARER SASL_SSL)"
elif grep -q 'ci-auth-smoke: skipping' /tmp/pl-auth.log; then
  if [[ "${REQUIRE_AUTH:-}" == "1" ]]; then
    bad "auth smoke skipped; see /tmp/pl-auth.log"
  else
    ski "auth smoke (missing Java/openssl/Kafka tooling)"
  fi
else
  bad "auth smoke; see /tmp/pl-auth.log"
fi

echo "== Operable =="
for f in docs/guide.md docs/migrate-from-rdkafka.md docs/security.md docs/RELEASE.md; do
  if [[ -f "$f" ]]; then ok "$f"; else bad "missing $f"; fi
done
if grep -qiE 'tracing|metrics' docs/guide.md; then
  ok "observability path documented"
else
  bad "observability path missing from guide"
fi

echo "== Honest =="
if grep -qiE 'unsigned|Suite HOLD|HOLD' docs/internal/STATUS.md docs/benchmark.md; then
  ok "bench honesty labels present"
else
  bad "bench honesty labels missing"
fi
# Produce → HW == acked → fetch → consumed == seeded (+ unsigned latency gate).
# Explicit "skipping" (no broker) may SKIP; any other failure is FAIL —
# soft-skip must not greenwash integrity regressions. REQUIRE_INTEGRITY=1
# still hard-fails the explicit skip path.
set +e
bash scripts/ci-integrity-smoke.sh >/tmp/pl-integrity.log 2>&1
integ_rc=$?
set -e
if [[ "$integ_rc" -eq 0 ]] && grep -q 'ci-integrity-smoke: ok' /tmp/pl-integrity.log \
  && ! grep -q 'latency gate failed (soft)' /tmp/pl-integrity.log; then
  ok "Lab A integrity smoke (HW+fetch+latency; unsigned)"
elif grep -q 'latency gate failed (soft)' /tmp/pl-integrity.log \
  || grep -q 'ci-integrity-smoke: PARTIAL' /tmp/pl-integrity.log; then
  # Soft latency under load is not full Verifiable evidence — never PASS as ok.
  if [[ "${REQUIRE_INTEGRITY:-}" == "1" ]]; then
    bad "Lab A integrity latency soft-miss (REQUIRE_INTEGRITY=1); see /tmp/pl-integrity.log"
  else
    ski "Lab A integrity smoke (latency soft-miss; unsigned — not full Verifiable evidence)"
  fi
elif grep -q 'ci-integrity-smoke: skipping' /tmp/pl-integrity.log; then
  if [[ "${REQUIRE_INTEGRITY:-}" == "1" ]]; then
    bad "Lab A integrity smoke skipped; see /tmp/pl-integrity.log"
  else
    ski "Lab A integrity smoke (no broker)"
  fi
else
  bad "Lab A integrity smoke; see /tmp/pl-integrity.log"
fi

echo "== Independent =="
if grep -q 'unsafe_code' Cargo.toml && grep -q 'forbid' Cargo.toml; then
  ok "unsafe_code forbid"
else
  bad "unsafe_code forbid"
fi
if grep -E '^\s*(rdkafka|openssl|zstd-sys)\s*=' Cargo.toml >/dev/null; then
  bad "C stack listed as dependency in Cargo.toml"
else
  ok "no C Kafka/OpenSSL/zstd deps in Cargo.toml"
fi

echo "== Stewarded =="
for f in CHANGELOG.md docs/internal/CIVILIZATION.md SECURITY.md .github/PULL_REQUEST_TEMPLATE.md .github/CODEOWNERS; do
  if [[ -f "$f" ]]; then ok "$f"; else bad "missing $f"; fi
done

echo
echo "civilization-check: pass=$pass fail=$fail skip=$skip"
echo
echo "== Civilization bars (pre-publish) =="
PRE_PUBLISH=1 bash scripts/audit-civilization-bars.sh
echo
echo "== Owner blocker probe (informational) =="
bash scripts/owner-status.sh || true
if [[ "$fail" -gt 0 ]]; then
  exit 1
fi
