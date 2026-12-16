#!/usr/bin/env bash
# Run from the repository root on Linux. K=. is enough for RF1-only runs.
set -euo pipefail
here=$(cd "$(dirname "$0")" && pwd)
unset RECHECK_OFFSETS
export K=. PYTHONPATH="$here/../../rf1-discovery-20261216"
case ${1:-verify} in
    verify)
        python3 -B "$here/analyze_client.py" | cmp - "$here/summary.json"
        RECHECK_OFFSETS=1 python3 -B "$here/analyze_client.py" "$here"/repeat/cpu-*.csv.gz | cmp - "$here/repeat/summary.json"
        echo "Client schedules, first estimates and focused repeat verified."
        exit ;;
    live|repeat) ;;
    *) echo "Expected verify, live or repeat" >&2; exit 2 ;;
esac

work=$(mktemp -d)
echo "Outputs in $work"
if [[ -n ${BINS:-} ]]; then
    for name in before-real after-real operator; do
        cp "$BINS/$name" "$work/$name"
    done
else
    export CARGO_INCREMENTAL=0 CARGO_BUILD_JOBS=2
    unset CARGO_PROFILE_RELEASE_LTO CARGO_PROFILE_RELEASE_CODEGEN_UNITS
    build_client() {
        local name=$1 rev=$2 dst="$work/client-$1"
        mkdir "$dst"
        git archive "$rev" Cargo.toml Cargo.lock clippy.toml src examples README.md 'docs/*.md' \
            | tar -xf - -C "$dst"
        cp "$here/offset_keys.rs" "$dst/examples/"
        (cd "$dst" && CARGO_TARGET_DIR="$dst/build" cargo build --locked --release --example offset_keys)
        cp "$dst/build/release/examples/offset_keys" "$work/$name-real"
    }
    build_client before 3da70d9ae82fb9fbdeb5e0ada525a4665693b91f
    build_client after ab11dd8bcd602b3a827c46e30be4cc63865bec5e
    git archive f3683621e5b9ed22ccb01ca1f66e5ab1cb2e909e partitionline-broker | tar -xf - -C "$work"
    (cd "$work" && CARGO_TARGET_DIR="$work/server" cargo build --locked --release \
        --manifest-path partitionline-broker/Cargo.toml --bin operator)
    cp "$work/server/release/operator" "$work/operator"
fi

if [[ $1 == repeat ]]; then export RECHECK_OFFSETS=1; fi
cd "$work"
cat > strict <<'WRAPPER'
#!/usr/bin/env bash
exec "$(dirname "$0")/operator" "$@" --list-offsets-mode kafka
WRAPPER
chmod +x strict
sha256sum before-real after-real operator
for pair in ${PLACEMENTS:-0:1,2 4:2,3}; do
    python3 -B "$here/bench.py" "${pair%:*}" "${pair#*:}" ./strict ./before-real ./after-real
done
python3 -B "$here/analyze_client.py" cpu-*.csv.gz >summary.json
