#!/usr/bin/env bash
# From the repository root. K points to the unpacked Kafka 4.4.0 distribution.
set -euo pipefail
here=$(cd "$(dirname "$0")" && pwd)
case ${1:-verify} in
    verify)
        python3 -B "$here/check.py" "$here/poll.jsonl"
        python3 -B "$here/check.py" "$here/repeat.jsonl"
        exit ;;
    live) ;;
    *) echo "Expected verify or live" >&2; exit 2 ;;
esac
K=$(realpath "${K:?set K to kafka_2.13-4.4.0}")
export K
test -f "$K/libs/kafka-clients-4.4.0.jar"
out=$(mktemp -d)
echo "Outputs in $out"
if [[ -n ${BINS:-} ]]; then
    cp "$BINS"/{before,after,client} "$out/"
else
    export CARGO_INCREMENTAL=0 CARGO_BUILD_JOBS=2
    unset CARGO_PROFILE_RELEASE_LTO CARGO_PROFILE_RELEASE_CODEGEN_UNITS
    build_operator() {
        local name=$1 rev=$2 dst="$out/server-$1"
        mkdir "$dst"
        git archive "$rev" partitionline-broker | tar -xf - -C "$dst"
        (cd "$dst" && CARGO_TARGET_DIR="$dst/build" cargo build --locked --release \
            --manifest-path partitionline-broker/Cargo.toml --bin operator)
        cp "$dst/build/release/operator" "$out/$name"
    }
    base=bd36a0342080d44e89e216a3455cdbdb48d72992
    build_operator before "$base"
    build_operator after 48d0bef5b1fdfa0b23bbd84b645cf330bdfbd82e
    mkdir "$out/rust"
    git archive "$base" Cargo.toml Cargo.lock clippy.toml src examples README.md | tar -xf - -C "$out/rust"
    cp "$here/../cold-producer-20261216/cold_send.rs" "$out/rust/examples/"
    (cd "$out/rust" && CARGO_TARGET_DIR="$out/rust/build" cargo build --locked --example cold_send)
    cp "$out/rust/build/debug/examples/cold_send" "$out/client"
fi
mkdir "$out/run"
cd "$out/run"
python3 -B "$here/poll.py" ../before ../after ../client > poll.jsonl
python3 -B "$here/check.py" poll.jsonl
