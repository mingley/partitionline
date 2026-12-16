#!/usr/bin/env bash
# From the repository root. The alternate implementation runs only in a new archive.
set -euo pipefail
here=$(cd "$(dirname "$0")" && pwd)
perf=$(dirname "$(dirname "$here")")
out=$(mktemp -d)
echo "Working directory $out"
case ${1:-verify} in
    verify)
        (cd "$here" && sha256sum -c sha256.txt)
        for cpu in 4 1; do
            python3 -B "$here/probe.py" "$here/cpu$cpu" > "$out/cpu$cpu.txt"
            cmp "$out/cpu$cpu.txt" "$here/cpu$cpu/report.txt"
        done
        echo "Both RF1 read comparisons verified."
        exit ;;
    live) ;;
    *) echo "Use verify or live" >&2; exit 2 ;;
esac

K=$(realpath "${K:?set K to kafka_2.13-4.4.0}")
export K
include=$(realpath "${RDKAFKA_INCLUDE:?set the directory containing rdkafka.h}")
library=$(realpath "${RDKAFKA_LIBRARY:?set the path to the shared library}")
export LD_LIBRARY_PATH="$(dirname "$library")${LD_LIBRARY_PATH:+:$LD_LIBRARY_PATH}"
export CARGO_BUILD_JOBS=2 CARGO_INCREMENTAL=0 CARGO_TARGET_DIR="$out/build"
unset CARGO_PROFILE_RELEASE_LTO CARGO_PROFILE_RELEASE_CODEGEN_UNITS
git archive 3cb21b9ad01e4fc036c238086da051286047a1c6 partitionline-broker | tar -xf - -C "$out"
manifest="$out/partitionline-broker/Cargo.toml"
build_operator() {
    cargo build --locked --manifest-path "$manifest" --release --bin operator
    cp "$CARGO_TARGET_DIR/release/operator" "$out/$1"
}
build_operator before
for version in observe trial; do
    patch -F0 -d "$out" -p1 < "$here/$version.patch"
    cargo test --locked --manifest-path "$manifest" --lib direct_large_fetch -- --nocapture
done
build_operator trial
python3 -B "$perf/stable-fetch-20261204/build.py" --drivers "$perf/client-fetch-pages-20261203" \
    --output "$out/readers" --target "$out/readers-build" peers --kafka "$K" \
    --include "$include" --librdkafka "$library"
for cpu in 4 1; do
    taskset -c "$((cpu - 1))" python3 -B "$here/probe.py" "$out/before" "$out/trial" \
        "$out/readers" "$out/cpu$cpu" "$cpu"
    python3 -B "$here/probe.py" "$out/cpu$cpu"
done
