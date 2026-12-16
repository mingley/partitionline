#!/usr/bin/env bash
# Run from the repository root with an empty output directory as argument.
set -euo pipefail
out=$(realpath "${1:?provide an empty directory}")
here=$(dirname "$(realpath "$0")")
base=9c5262d0c4a7176f41a9eb6111906a1923fd8b41
root=$PWD
mkdir "$out/client-perf"
git archive "$base" Cargo.toml Cargo.lock clippy.toml src examples tests/common/fetch_fixture.rs |
    tar -x -C "$out/client-perf"
cd "$out/client-perf"
cp "$here/client_framing_probe.rs" examples/
export CARGO_TARGET_DIR=$out/client-perf-build CARGO_BUILD_JOBS=1 CARGO_INCREMENTAL=0 CARGO_PROFILE_RELEASE_LTO=off
for build in before after; do
    if [[ "$build" == after ]]; then
        cp "$root/src/protocol/records.rs" src/protocol/
    fi
    cargo build --locked --release --example client_framing_probe
    cp "$CARGO_TARGET_DIR/release/examples/client_framing_probe" "$out/client-perf-$build"
    sha256sum src/protocol/records.rs "$out/client-perf-$build"
done
