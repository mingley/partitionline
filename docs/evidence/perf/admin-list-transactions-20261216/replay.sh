#!/usr/bin/env bash
# Run at the root of a complete clone. K is the Kafka 4.4.0 installation.
set -euo pipefail
here=$(cd "$(dirname "$0")" && pwd)
before=6b0debfa88cda7974fbd1b7b6f3e1bd3dff2776e
after=4b094c76aa95a1be804a08be0b5db2c95874ea05
case ${1:-verify} in
    verify)
        for dataset in "$here" "$here/close"; do
            python3 -B "$here/analyze.py" "$dataset" | cmp - "$dataset/summary.json"
        done
        echo 'Routing and shutdown schedules and paired intervals verified.'
        exit ;;
    live) ;;
    close) before=$after; after=2d905bff27a61eb42a02933957bc71f06826f294 ;;
    *) echo "Use verify, live or close" >&2; exit 2 ;;
esac
: "${K:?Set K to the unpacked Kafka 4.4.0 directory}"
export K="$(cd "$K" && pwd)"
work=$(mktemp -d)
echo "Outputs in $work"
if [[ -n ${BINS:-} ]]; then
    cp "$BINS"/{before-timed,after-timed} "$work/"
else
    export CARGO_INCREMENTAL=0 CARGO_BUILD_JOBS=2
    unset CARGO_PROFILE_RELEASE_LTO CARGO_PROFILE_RELEASE_CODEGEN_UNITS
    build_admin() {
        local name=$1 rev=$2 dst="$work/client-$1"
        mkdir "$dst"
        git archive "$rev" Cargo.toml Cargo.lock clippy.toml src examples README.md 'docs/*.md' \
            | tar -xf - -C "$dst"
        cp "$here/list_live.rs" "$dst/examples/"
        (cd "$dst" && CARGO_TARGET_DIR="$dst/build" cargo build --locked --release --example list_live)
        cp "$dst/build/release/examples/list_live" "$work/$name-timed"
    }
    build_admin before "$before"
    build_admin after "$after"
fi
cd "$work"
sha256sum before-timed after-timed "$K/libs/kafka-clients-4.4.0.jar"
taskset -c 1,2,3 python3 -B "$here/run.py" before-timed after-timed
gzip -n cpu-*.jsonl
python3 -B "$here/analyze.py" . > summary.json
echo "See $work/summary.json"
