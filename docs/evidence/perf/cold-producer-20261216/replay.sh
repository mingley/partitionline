#!/usr/bin/env bash
# Run at the repo root. Verification only needs Python, NumPy, Git and standard utilities.
set -euo pipefail
scripts=$(cd "$(dirname "$0")" && pwd)
meta="$scripts/../rf1-empty-metadata-20261216"
export PYTHONPATH="$scripts/../rf1-discovery-20261216"
before=e5c5d7acffcfc277de62dcea720de9a628a390e8
after=c368df0708c6375a60fa0d5c7708cd91ac5e0b43
work=$(mktemp -d)
echo "Outputs in $work"
case ${1:-verify} in
    verify)
        tar -xzf "$scripts/receipts.tar.gz" -C "$work"
        (cd "$work" && K=. python3 -B "$scripts/analyze.py" | cmp - "$scripts/summary.json")
        python3 -B "$meta/analyze.py" "$meta/cpu-1.csv.gz" "$meta/cpu-3.csv.gz" | cmp - "$meta/summary.json"
        git archive "$before" partitionline-broker/src/metadata.rs | tar -xf - -C "$work"
        (cd "$work" && gzip -dc "$meta/candidate.patch.gz" | git apply --check)
        mkdir "$work/close"
        tar -xzf "$scripts/close/receipts.tar.gz" -C "$work/close"
        (cd "$work/close" && K=. python3 -B "$scripts/analyze.py" 32 | cmp - "$scripts/close/summary.json")
        echo "All summaries match and the experimental patch applies to the recorded source."
        exit 0 ;;
    client|close) K=$(cd "${K:?Set K to the Kafka 4.4.0 directory}" && pwd) ;;
    broker) K=. ;;
    *) echo "Expected verify, client, close or broker" >&2; exit 2 ;;
esac
export K CARGO_INCREMENTAL=0 CARGO_BUILD_JOBS=2
unset CARGO_PROFILE_RELEASE_LTO CARGO_PROFILE_RELEASE_CODEGEN_UNITS

# Each revision gets a distinct build directory. Git archive preserves commit mtimes.
build_client() {
    local name=$1 rev=$2 src="$work/client-$1"
    mkdir "$src"
    git archive "$rev" Cargo.toml Cargo.lock clippy.toml src examples README.md 'docs/*.md' \
        | tar -xf - -C "$src"
    cp "$scripts/cold_send.rs" "$src/examples/"
    (cd "$src" && CARGO_TARGET_DIR="$src/build" cargo build --locked --offline --release --example cold_send)
    cp "$src/build/release/examples/cold_send" "$work/$name"
}

build_operator() {
    local name=$1 src="$work/operator-$1"
    mkdir "$src"
    git archive "$before" partitionline-broker | tar -xf - -C "$src"
    if [[ $name == experimental ]]; then
        (cd "$src" && gzip -dc "$meta/candidate.patch.gz" | git apply)
    fi
    (cd "$src" && CARGO_TARGET_DIR="$src/build" cargo build --locked --offline --release \
        --manifest-path partitionline-broker/Cargo.toml --bin operator)
    cp "$src/build/release/operator" "$work/$name"
}

if [[ $1 == close ]]; then
    build_client before 469ec5c2addaa1cf8a0ff9789b4391eb9f9f22ea
    rev=4b9f68b4d3d83524f27a666f7177595d46130832
    build_client after "$rev"
    git archive "$rev" tests/common tests/init_producer_id_v6.rs tests/fixtures/init-producer-id-v6 \
        | tar -xf - -C "$work/client-after"
    cd "$work"
    python3 -B "$scripts/run.py" . 32 | tee run.log
    python3 -B "$scripts/analyze.py" 32 >summary.json

    export CARGO_TARGET_DIR="$work/client-after/build" CARGO_PROFILE_TEST_DEBUG=0
    (cd client-after && cargo test --locked --offline --test init_producer_id_v6 --no-run &&
        cargo test --locked --offline --all-features --test init_producer_id_v6 --no-run)
    taskset -c 1,2,3 python3 -B "$scripts/close/transactions.py" client-after after | tee history.txt
    cmp history.txt "$scripts/close/history.txt"
    exit 0
fi

build_client after "$after"
build_operator operator
if [[ $1 == client ]]; then
    build_client before "$before"
    cd "$work"
    mkdir offsets bursts
    (cd offsets && python3 -B "$scripts/check.py" ../operator ../before ../after | tee result.txt)
    (cd bursts && python3 -B "$scripts/run.py" .. | tee run.log && python3 -B "$scripts/analyze.py" >summary.json)
else
    build_operator experimental
    cd "$work"
    sha256sum operator experimental after
    for cpu in 1 3; do
        mkdir "$cpu"
        (cd "$cpu" && taskset -c "$cpu" python3 -B "$meta/metadata_probe.py" \
            ../operator-operator/partitionline-broker/tests/fixtures ../operator ../experimental ../after)
    done
    python3 -B "$meta/analyze.py" 1/metadata.csv 3/metadata.csv >summary.json
fi
