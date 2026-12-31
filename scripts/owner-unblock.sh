#!/usr/bin/env bash
# One-shot owner checklist after CARGO_REGISTRY_TOKEN is set and/or Actions runners recover.
# Safe to run anytime: prints status, dry-run cancel targets, then the merge → tag → day1 path.
#
# Usage:
#   bash scripts/owner-unblock.sh
set -euo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"

echo "========================================"
echo " partitionline owner unblock checklist"
echo "========================================"
echo

echo "== 1) Current status =="
bash scripts/owner-status.sh || true
echo

echo "== 2) Stale queued Actions (dry-run + hygiene) =="
bash scripts/check-actions-hygiene.sh || true
echo
DRY_RUN=1 bash scripts/owner-cancel-stuck-runs.sh || true
echo
echo "If targets listed above: cancel them as repo owner, then re-run this script."
echo "  bash scripts/owner-cancel-stuck-runs.sh"
echo
echo "Especially cancel zombie-rc-release runs (RC tags must not publish) and"
echo "stale tip CI queued from before tip auto-CI was disabled."
echo
echo "If hygiene WARN'd about missing label 'dependencies' (Dependabot):"
echo "  gh label create dependencies --repo mingley/partitionline \\"
echo "    --description 'Pull requests that update a dependency file' --color 0366d6"
echo "  (agents 403 on label create — owner-only; unblocks Dependabot label noise)"
echo

echo "== 3) Merge/tag readiness (no token required) =="
bash scripts/check-merge-ready.sh || true
echo
echo "== 3b) Installable preflight =="
bash scripts/check-installable-preflight.sh || true
echo

echo "== 3c) Post-cut parks stack (tip→Verifiable→SCRAM) =="
bash scripts/check-post-cut-parks-stack.sh || true
echo "  If stack FAIL (parks lagged tip / chain broken):"
echo "    bash scripts/refresh-post-cut-parks.sh"
echo

echo "== 4) Publish / post-Installable path =="
# Live tip/main relationship — do not hardcode "matches main" (tip often stays
# ahead on docs/scripts while Installable waits; thrash guard refuses sync).
git fetch origin main dev/civilization-plan-b686 >/dev/null 2>&1 || true
tip_sha="$(git rev-parse origin/dev/civilization-plan-b686 2>/dev/null || true)"
main_sha="$(git rev-parse origin/main 2>/dev/null || true)"
if [[ -n "$tip_sha" && -n "$main_sha" && "$tip_sha" == "$main_sha" ]]; then
  tip_main_note="Tip matches main."
elif [[ -n "$tip_sha" && -n "$main_sha" ]]; then
  ahead="$(git rev-list --count origin/main..origin/dev/civilization-plan-b686 2>/dev/null || echo '?')"
  tip_main_note="Tip ${tip_sha:0:7} is ahead of main ${main_sha:0:7} by ${ahead} commit(s) (intentional while Installable waits; do not tip→main thrash)."
else
  tip_main_note="Tip/main relationship unknown (fetch failed)."
fi

pf_rc=0
bash scripts/check-installable-preflight.sh >/tmp/pl-unblock-preflight.log 2>&1 || pf_rc=$?
if [[ "$pf_rc" -eq 2 ]]; then
  echo "Registry identity is confirmed; verify the external consumer before declaring completion."
  echo "${tip_main_note}"
  echo "Probe: bash scripts/check-installable-preflight.sh   # expect REGISTRY_CONFIRMED"
  echo "Token (optional): only for future cuts / Actions secret / Trusted Publishing rehearsals."
  echo "  bash scripts/owner-request-registry-token.sh   # future-cut ask; not an Installable blocker"
  echo "Owner next:"
  echo "  1. Trusted Publishing UI (OIDC) — bash scripts/check-trusted-publishing-ready.sh"
  echo "  2. Post-Installable re-entry: bash scripts/owner-post-installable-handoff.sh"
  echo "  3. Adoption survey #85; Suite HOLD stays until signed Lab A"
  echo "  4. If parks stack drifted after a tip move: bash scripts/refresh-post-cut-parks.sh"
  echo "Adopters: prefer crates.io partitionline = \"0.1\" (git rc pins are historical)."
  echo
elif [[ "$pf_rc" -eq 0 ]] && grep -qF 'READY — token present' /tmp/pl-unblock-preflight.log; then
  echo "Preflight reports a token is present; authorization and scope remain unverified."
  echo "Complete the release gates before publication."
elif [[ "$pf_rc" -ne 0 ]] || ! grep -qF 'READY_EXCEPT_TOKEN' /tmp/pl-unblock-preflight.log; then
  echo "owner-unblock: PARTIAL — preflight is inconclusive or failed; resolve its blockers before publication" >&2
  tail -12 /tmp/pl-unblock-preflight.log >&2 || true
  exit 1
else
  echo "Tracking issue (historical first-cut): https://github.com/mingley/partitionline/issues/86"
  echo
  echo "Token missing? Start here (one screen):"
  echo "  bash scripts/owner-request-registry-token.sh"
  echo
  echo "Preflight reports the token is outstanding. ${tip_main_note}"
  echo "Check exact-commit CI and the release guide before publication."
  echo "Probe: bash scripts/check-installable-preflight.sh   # expect READY_EXCEPT_TOKEN"
  echo
  echo "Inject token into this Cloud Agent (preferred for owner-finish-installable):"
  echo "  Cursor → Cloud Agents → Environments → this env → Secrets"
  # shellcheck source=scripts/lib/cursor-env-secrets-url.sh
  source "$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)/lib/cursor-env-secrets-url.sh"
  echo "  Direct: $PARTITIONLINE_CURSOR_ENV_SECRETS_URL"
  echo "  Add CARGO_REGISTRY_TOKEN for this existing crate; its scope remains unverified."
  echo "  Save, then restart/re-run the agent so the shell receives the secret."
  echo "  Also set the same name as a GitHub Actions repository secret."
  echo
  echo "Fastest once CARGO_REGISTRY_TOKEN is in this environment (bypasses starved Actions):"
  echo "  bash scripts/check-registry-token.sh   # exit 3 means present; scope is unverified"
  echo "  bash scripts/check-cut-path.sh         # full cut rehearsal"
  echo "  bash scripts/owner-finish-installable.sh"
  echo "  # After Installable, finish chains owner-land-post-cut-parks by default:"
  echo "  #   1) dev/verifiable-auth-integrity-fuzz-b686 (Actions auth+integrity + CGHeartbeat fuzz)"
  echo "  #   2) dev/scram-crypto-bumps-b686 (SCRAM crypto + flate2 bumps)"
  echo "  #   3) dev/lz4-flex-bump-b686 (lz4_flex 0.11 → 0.14)"
  echo "  #   4) dev/actions-checkout-bump-b686 (actions/checkout → v7)"
  echo "  # MERGE_PARKED_VERIFIABLE=0 / MERGE_POST_CUT_PARKS=0 skips parks land"
  echo "  # FF-merges civilization → main (includes any tip-ahead docs/scripts), cargo publish,"
  echo "  # day1, proves Installable. Real cuts default REQUIRE_MAIN_CI=1 — wait for"
  echo "  # green main CI if a docs/scripts push is still running, or override with 0."
  echo "  DRY_RUN=1 bash scripts/owner-finish-installable.sh"
  echo
  echo "Or stepwise (docs/RELEASE.md): merge civilization → main, then tag final only:"
  echo "  # open/merge PR: dev/civilization-plan-b686 → main"
  echo "  git fetch origin main && git checkout main && git pull origin main"
  echo "  bash scripts/owner-cut-release.sh          # token in-env → local publish (auto)"
  echo "  PUBLISH_LOCAL=0 bash scripts/owner-cut-release.sh  # force tag → Actions"
  echo "  DRY_RUN=1 bash scripts/owner-cut-release.sh"
  echo
  echo "If credentials are Actions-only, use the tag workflow after release gates pass:"
  echo "  PUBLISH_LOCAL=0 bash scripts/owner-cut-release.sh"
  echo
  echo "Until crates.io lands, adopters pin git tag v0.1.0-rc.6 (not floating main)."
  echo
fi

echo "== 4b) After Installable / PARTIAL re-entry =="
echo "  Finish calls cut with SKIP_HANDOFF=1, syncs Actions secrets, then one handoff"
echo "  (bare owner-cut-release syncs Actions secret + chains handoff itself)."
echo "  If finish/cut exited PARTIAL (parks/TP soft-fail): do NOT re-publish."
echo "  Re-enter: LAND_PARKS=1 bash scripts/owner-post-installable-handoff.sh"
echo "  If PARTIAL was Actions secret not synced:"
echo "    gh secret set CARGO_REGISTRY_TOKEN <<< \"\$CARGO_REGISTRY_TOKEN\""
echo "  If PARTIAL was parks not on main (only after Installable — pre-cut pending is expected):"
echo "    LAND_PARKS=1 bash scripts/owner-post-installable-handoff.sh"
echo "  Or: bash scripts/owner-finish-installable.sh  # already-Installable short-circuit"
echo
echo "  Note: parks-off-main before crates.io 0.1.0 is expected (post-cut parks)."
echo "  Pre-cut gate is tip⊆parks stack, not parks-on-main."
echo

echo "== 5) Day-1 after crates.io shows partitionline 0.1.0 =="
echo "  bash scripts/day1-after-publish.sh"
echo "  bash scripts/check-installable.sh"
echo "  # Preferred one-shot re-entry (TP + parks + full bars; Actions-alternate safe):"
echo "  bash scripts/owner-post-installable-handoff.sh"
echo "  LAND_PARKS=1 bash scripts/owner-post-installable-handoff.sh"
echo "  # Rehearse without waiting on crates.io index:"
echo "  DRY_RUN=1 bash scripts/day1-after-publish.sh"
echo "  DRY_RUN=1 bash scripts/owner-post-installable-handoff.sh"
echo "  # day1 flips README/ADOPTION/guide/migrate via post-publish-*.sh (DRY_RUN=1 preflight in publish-ready)"
echo "  # commit README + docs/internal/ADOPTION.md + docs/guide.md + docs/migrate-from-rdkafka.md if day1 changed them"
echo "  # then: crates.io → Settings → Trusted Publishing → GitHub"
echo "  #        owner=mingley repo=partitionline workflow=release.yml"
echo "  #        (later tags need no long-lived Actions secret)"
echo
echo "Installable is proven only when crates.io returns partitionline 0.1.0"
echo "and check-installable.sh exits 0."
