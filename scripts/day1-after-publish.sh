#!/usr/bin/env bash
# Day-1 owner checklist after partitionline lands on crates.io (WP-0.5).
# Does not publish. Verifies the crate, flips README/ADOPTION/guide/migrate, prints remaining steps.
#
# Usage:
#   bash scripts/day1-after-publish.sh
#   DRY_RUN=1 bash scripts/day1-after-publish.sh   # one probe, no index wait; four-file dry-run
#   ATTEMPTS=5 SLEEP_SECS=5 bash scripts/day1-after-publish.sh
set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"

DRY_RUN="${DRY_RUN:-0}"
ATTEMPTS="${ATTEMPTS:-30}"
SLEEP_SECS="${SLEEP_SECS:-10}"

ver="$(sed -n 's/^version = "\(.*\)"/\1/p' Cargo.toml | head -1)"
echo "day1-after-publish: expecting crates.io partitionline ${ver}"
if [[ "$DRY_RUN" == "1" ]]; then
  echo "day1-after-publish: DRY_RUN=1 — single probe, no index wait loop"
  ATTEMPTS=1
  SLEEP_SECS=0
fi

ok=0
registry_rc=1
for i in $(seq 1 "$ATTEMPTS"); do
  registry_rc=0
  bash scripts/check-installable.sh >/tmp/pl-day1-installable.log 2>&1 || registry_rc=$?
  if [[ "$registry_rc" -eq 0 ]]; then
    ok=1
    break
  fi
  if [[ "$i" -lt "$ATTEMPTS" ]]; then
    echo "day1-after-publish: waiting for registry confirmation (${i}/${ATTEMPTS})..."
    sleep "$SLEEP_SECS"
  fi
done

if [[ "$ok" != "1" ]]; then
  cat /tmp/pl-day1-installable.log >&2 || true
  if [[ "$registry_rc" -eq 3 ]]; then
    echo "day1-after-publish: partitionline ${ver} is absent from the registry" >&2
  else
    echo "day1-after-publish: registry confirmation inconclusive; this version may already exist" >&2
  fi
  if [[ "$DRY_RUN" == "1" ]]; then
    echo "day1-after-publish: DRY_RUN=1 — would verify crates.io consumer + flip README/ADOPTION/guide/migrate after publish" >&2
    echo "day1-after-publish: rehearsing README + ADOPTION + guide + migrate flips (DRY_RUN=1)" >&2
    DRY_RUN=1 bash scripts/post-publish-readme.sh
    DRY_RUN=1 bash scripts/post-publish-adoption.sh
    DRY_RUN=1 bash scripts/post-publish-guide.sh
    DRY_RUN=1 bash scripts/post-publish-migrate.sh
    echo
    # Absent crate + DRY_RUN is rehearsal evidence, not Installable success.
    # Exit PARTIAL/2 so cut-path / set -e proxies cannot print final OK as if published.
    echo "day1-after-publish: PARTIAL — registry identity not confirmed (DRY_RUN rehearsal only)" >&2
    echo "  Preferred cut: bash scripts/owner-finish-installable.sh" >&2
    exit 2
  fi
  if [[ "$registry_rc" -eq 3 ]]; then
    echo "day1-after-publish: publish first (docs/RELEASE.md / scripts/owner-publish.sh)." >&2
  else
    echo "day1-after-publish: retry confirmation before any publication." >&2
  fi
  exit 1
fi
echo "day1-after-publish: crates.io has partitionline ${ver}"

echo "day1-after-publish: verify adopter crates.io consumer compiles"
if [[ "$DRY_RUN" == "1" ]]; then
  echo "day1-after-publish: DRY_RUN=1 — would run verify-crates-io-consumer.sh"
else
  MODE=registry VER="$ver" bash scripts/verify-crates-io-consumer.sh
fi

if [[ "$DRY_RUN" == "1" ]]; then
  DRY_RUN=1 bash scripts/post-publish-readme.sh
  DRY_RUN=1 bash scripts/post-publish-adoption.sh
  DRY_RUN=1 bash scripts/post-publish-guide.sh
  DRY_RUN=1 bash scripts/post-publish-migrate.sh
else
  bash scripts/post-publish-readme.sh
  bash scripts/post-publish-adoption.sh
  bash scripts/post-publish-guide.sh
  bash scripts/post-publish-migrate.sh
fi

echo
echo "day1-after-publish: next owner steps"
echo "  Preferred one-shot (TP + parks + full bars — any cut path, including Actions first-publish):"
echo "       bash scripts/owner-post-installable-handoff.sh"
echo "       LAND_PARKS=1 bash scripts/owner-post-installable-handoff.sh   # if parks not yet landed"
echo "  1. Review and commit README + docs/internal/ADOPTION.md + docs/guide.md + docs/migrate-from-rdkafka.md crates.io install lines (+ badges)"
echo "  2. Prefer crates.io Trusted Publishing for later tags:"
echo "       bash scripts/owner-enable-trusted-publishing.sh"
echo "     (prints exact crates.io UI steps; verifies release.yml OIDC shape)."
echo "     Keep Actions secret CARGO_REGISTRY_TOKEN until one OIDC publish succeeds,"
echo "     then remove the long-lived secret."
echo "  3. Confirm docs.rs build for partitionline ${ver}"
echo "  4. Comment on adoption survey #85 that crates.io install works"
echo "  5. Update docs/internal/CIVILIZATION.md WP-0 → done when MSRV CI is also green"
echo "  6. Only then consider partitionline-schema companion (WP-6.3)"
echo "  7. Land parked post-cut parks: bash scripts/owner-land-post-cut-parks.sh"
echo "     (Verifiable auth/integrity/fuzz + flate2 + SCRAM + lz4_flex + actions/checkout v7)"
if [[ "$DRY_RUN" == "1" ]]; then
  echo
  echo "day1-after-publish: DRY_RUN complete — no README/ADOPTION/guide/migrate commit performed"
fi
