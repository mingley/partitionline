#!/usr/bin/env bash
# Run from the repository root. All builds and listeners stay under a new directory.
set -euo pipefail
here=$(cd "$(dirname "$0")" && pwd)
parent=$(dirname "$here")
out=$(mktemp -d)
echo "Working directory $out"
case ${1:-verify} in
    verify)
        (cd "$here" && sha256sum -c sha256.txt)
        for result in "$here/initial" "$here"; do
            python3 -B "$here/report.py" "$result" > "$out/recomputed.txt"
            cmp "$out/recomputed.txt" "$result/results.txt"
        done
        python3 -B "$here/paced.py" "$here" > "$out/pace.txt"
        cmp "$out/pace.txt" "$here/pace.txt"
        python3 -B "$here/paced.py" --rate 100 "$here/100" > "$out/100.txt"
        cmp "$out/100.txt" "$here/100/pace.txt"
        echo "Verified both offset comparisons, paced results, recovery and populated partitions."
        exit ;;
    initial) after=45f381dcc2f96f90c5cc8c64fa6a020156fb8462 ;;
    live) after=47146dbba14e4be8a9214df95ae50d85d903777a ;;
    *) echo "Use verify, initial or live" >&2; exit 2 ;;
esac

before=3cb21b9ad01e4fc036c238086da051286047a1c6
export CARGO_INCREMENTAL=0 CARGO_BUILD_JOBS=2 K="$out"
unset CARGO_PROFILE_RELEASE_LTO CARGO_PROFILE_RELEASE_CODEGEN_UNITS
git archive "$before" partitionline-broker | tar -xf - -C "$out"
CARGO_TARGET_DIR="$out/broker-build" cargo build --locked --release --bin operator \
    --manifest-path "$out/partitionline-broker/Cargo.toml"
operator="$out/broker-build/release/operator"
for name in before after; do
    src="$out/src-$name"
    mkdir "$src"
    git archive "${!name}" Cargo.toml Cargo.lock clippy.toml README.md src examples tests/common/fetch_fixture.rs |
        tar -xf - -C "$src"
    cp "$parent/leader_offsets.rs" "$src/examples/"
    (cd "$src" && CARGO_TARGET_DIR="$src/build" cargo build --locked --release --example leader_offsets)
    cp "$src/build/release/examples/leader_offsets" "$out/$name"
done
cp "$here/sparse.rs" "$out/src-after/examples/"
(cd "$out/src-after" && CARGO_TARGET_DIR="$out/src-after/build" cargo build --locked --release --example sparse)
clients=("$operator" "$out/before" "$out/after")
python3 -B "$here/sparse.py" "$operator" "$out/src-after/build/release/examples/sparse" "$out/sparse"
python3 -B "$here/recovery.py" "${clients[@]}" "$out/attempts"
python3 -B "$parent/offsets.py" "${clients[@]}" "$out/healthy"
cp "$out/sparse/sparse.json" "$out/attempts/recovery.json" "$out/healthy/"
python3 -B "$here/report.py" "$out/healthy" | tee "$out/healthy/results.txt"
if [[ $1 == live ]]; then
    for rate in 200 100; do
        python3 -B "$here/paced.py" --rate "$rate" "${clients[@]}" "$out/pace-$rate"
        python3 -B "$here/paced.py" --rate "$rate" "$out/pace-$rate" | tee "$out/pace-$rate/pace.txt"
    done
fi
