#!/usr/bin/env bash
# Run from a full checkout with K pointing to the unpacked Kafka 4.4.0.
set -euo pipefail
: "${K:?Set K to the Apache Kafka 4.4.0 directory}"
export K=$(cd "$K" && pwd)
scripts=$(cd "$(dirname "$0")" && pwd)
work=$(mktemp -d)
echo "Outputs in $work"
export CARGO_TARGET_DIR="$work/build" CARGO_INCREMENTAL=0 CARGO_PROFILE_DEV_DEBUG=0
export CARGO_BUILD_JOBS=2
unset CARGO_PROFILE_RELEASE_LTO CARGO_PROFILE_RELEASE_CODEGEN_UNITS
for name in before after; do
    if [[ $name == before ]]; then
        rev=1bb04b878a91dd68c4a0e036a8061c1067a21cb3
    else
        rev=12d342a28a9de8ba7702b25e2eb8dfaa46fc9961
    fi
    mkdir "$work/broker-$name"
    git archive "$rev" partitionline-broker | tar -xf - -C "$work/broker-$name"
    (cd "$work/broker-$name" && cargo build --locked --offline --release \
        --manifest-path partitionline-broker/Cargo.toml --bin operator)
    cp "$CARGO_TARGET_DIR/release/operator" "$work/$name"
done
for name in cold-before check_rejoin; do
    if [[ $name == cold-before ]]; then
        rev=a76af88c916fc1df459140b03c21bfc0b59c5f03
    else
        rev=29664a7c8adf0c1f534b857fdef2cb33e1cc9281
    fi
    mkdir "$work/client-$name"
    git archive "$rev" Cargo.toml Cargo.lock clippy.toml src examples README.md 'docs/*.md' \
        | tar -xf - -C "$work/client-$name"
    cp "$scripts/check_rejoin.rs" "$work/client-$name/examples/"
    (cd "$work/client-$name" && cargo build --locked --offline --example check_rejoin)
    cp "$CARGO_TARGET_DIR/debug/examples/check_rejoin" "$work/$name"
done
cd "$work"
sha256sum before after cold-before check_rejoin >sha256.txt
mkdir flow cold initial grid descending
(cd flow && python3 -B "$scripts/verify.py" ../before ../after ../check_rejoin | tee result.txt)
(cd cold && taskset -c 2,3,4 python3 -B "$scripts/cold.py" ../cold-before ../check_rejoin | tee cold.txt)
(cd initial && taskset -c 1,2 python3 -B "$scripts/timing.py" ../before ../after)
(cd grid && taskset -c 1,2 python3 -B "$scripts/timing.py" ../before ../after grid)
(cd descending && taskset -c 2,3 python3 -B "$scripts/timing.py" ../before ../after descending)
for trial in initial grid descending; do
    python3 -B "$scripts/analyze.py" "$trial/timings.csv" > "$trial/summary.json"
done
