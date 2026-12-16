#!/usr/bin/env bash
set -euo pipefail
here=$(cd "$(dirname "$0")" && pwd)
case ${1:-verify} in
    verify)
        python3 -B "$here/analyze.py" | cmp - "$here/summary.json"
        echo "Client scan timings and paired intervals verified."
        exit ;;
    live) ;;
    *) echo "Expected verify or live" >&2; exit 2 ;;
esac
out=$(mktemp -d)
echo "Outputs in $out"
if [[ -n ${BINS:-} ]]; then
    cp "$BINS"/{client-before,client-after} "$out/"
else
    export CARGO_INCREMENTAL=0 CARGO_BUILD_JOBS=2
    unset CARGO_PROFILE_RELEASE_LTO CARGO_PROFILE_RELEASE_CODEGEN_UNITS
    mkdir "$out/work"
    git archive bd36a0342080d44e89e216a3455cdbdb48d72992 \
        Cargo.toml Cargo.lock clippy.toml src examples tests/common/fetch_fixture.rs README.md \
        | tar -xf - -C "$out/work"
    cp "$here/../../fetch-framing-20261216/client/client_framing_probe.rs" "$out/work/examples/"
    export CARGO_TARGET_DIR="$out/build"
    for label in before after; do
        if [[ "$label" == after ]]; then
            git show 76295a16917cb31bed3cbee4036b759e28e3d532:src/consumer.rs > "$out/work/src/consumer.rs"
        fi
        (cd "$out/work" && cargo build --locked --release --example client_framing_probe)
        cp "$out/build/release/examples/client_framing_probe" "$out/client-$label"
        sha256sum "$out/work/src/consumer.rs" "$out/client-$label"
    done
fi
cd "$out"
python3 -B "$here/measure.py" ./client-before ./client-after "${CPU_A:-0}" "${CPU_B:-4}" | gzip -n -9 > scans.csv.gz
python3 -B "$here/analyze.py" scans.csv.gz > summary.json
