#!/usr/bin/env bash
# Run from the Partitionline repository root with Rust 1.100.1 and locked dependencies cached.
set -euo pipefail
here=$(dirname "$(realpath "$0")")
work=$(mktemp -d)
printf 'Scratch output in %s\n' "$work"
base=1a83afeb35e1b9a873bff860e09415841388daa6
mkdir "$work/code"
git archive "$base" Cargo.toml Cargo.lock clippy.toml src examples tests/common tests/consumer_fetch_semantics.rs tests/fixtures/protocol_oracles docs/evidence/perf/fetch-framing-20261216/client | tar -xf - -C "$work/code"
cd "$work/code"
export RUSTUP_TOOLCHAIN=1.100.1 CARGO_TARGET_DIR="$work/build" CARGO_BUILD_JOBS=2
export CARGO_INCREMENTAL=0 CARGO_PROFILE_RELEASE_LTO=off
export CARGO_PROFILE_TEST_DEBUG=0 CARGO_PROFILE_DEV_DEBUG=0 RUST_TEST_THREADS=1
probe=docs/evidence/perf/fetch-framing-20261216/client
cp "$probe/client_framing_probe.rs" examples/
cpu_a=${1:-3}
cpu_b=${2:-4}
for variant in before after; do
    if [[ "$variant" == after ]]; then
        git apply "$here/experiment.patch"
    fi
    taskset -c "$cpu_a,$cpu_b" cargo build --locked --offline --release --example client_framing_probe
    cp "$CARGO_TARGET_DIR/release/examples/client_framing_probe" "$work/$variant"
    sha256sum src/consumer.rs src/protocol/records.rs "$work/$variant"
done
taskset -c "$cpu_a,$cpu_b" python3 -B "$probe/controls.py" "$work/before" "$work/after" "$cpu_a" "$cpu_b" > "$work/controls.csv"
taskset -c "$cpu_a,$cpu_b" python3 -B "$probe/summary.py" --controls <"$work/controls.csv" >"$work/controls.json"
cat "$work/controls.json"
git apply "$here/test.patch"
taskset -c "$cpu_a,$cpu_b" cargo test --locked --offline --lib --test consumer_fetch_semantics -- an_empty_fetch_does_not_allocate applying_many_one_record_fetch_batches reserve_hint short_visit framing_accumulates encoded_batch_declared cancelling_retained capped_ pause seek fetch_offset_filter fetch_metadata_limit fetch_session_metadata_exhaustion fetch_session_recovery_cancelled crc_valid_inflated_counts
