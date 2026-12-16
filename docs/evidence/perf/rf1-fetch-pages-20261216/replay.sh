#!/usr/bin/env bash
# Run from the repository root. Live runs only use new private directories.
set -euo pipefail
here=$(cd "$(dirname "$0")" && pwd)
perf=$(dirname "$here")
client="$perf/consumer-leader-lookups-20261216"
base=7b0e8fabb2b5a46868d51f703b6322d886469904
current=2a6f667e3c1bc2b14df00fc3d73184b7006c0afd
case ${1:-verify} in
    verify)
        (cd "$perf" && sha256sum -c "$here/sha256.txt")
        python3 -B "$here/diagnose.py"
        echo "Previous RF1 vs rejected cache experiment"
        python3 -B "$here/report.py" "$here/cpu-4" "$here/cpu-1"
        echo "Previous RF1 vs updated operator"
        python3 -B "$here/report.py" "$here/final-4" "$here/final-1"
        python3 -B "$client/offset_report.py"
        exit ;;
    limits|pages) ;;
    *) echo "Choose verify, limits or pages" >&2; exit 2 ;;
esac
K=$(realpath "${K:?set K to kafka_2.13-4.4.0}")
export K CARGO_INCREMENTAL=0 CARGO_BUILD_JOBS=2
unset CARGO_PROFILE_RELEASE_LTO CARGO_PROFILE_RELEASE_CODEGEN_UNITS
out=$(mktemp -d)
echo "Working directory $out"
build_operator() {
    local name=$1
    CARGO_TARGET_DIR="$out/$name/broker-target" cargo build --locked --release --bin operator \
        --manifest-path "$out/$name/partitionline-broker/Cargo.toml"
    cp "$out/$name/broker-target/release/operator" "$out/$name/operator"
}
for name in base current; do
    mkdir "$out/$name"
    git archive "${!name}" partitionline-broker Cargo.toml Cargo.lock clippy.toml src examples README.md |
        tar -xf - -C "$out/$name"
    build_operator "$name"
done
before="$out/base/operator"
after="$out/current/operator"
if [[ $1 == limits ]]; then
    python3 -B "$here/wait.py" "$out/waits" "before=$before" "after=$after" apache=apache
    for name in base current; do
        cp "$client/leader_offsets.rs" "$out/$name/examples/"
        (cd "$out/$name" && CARGO_TARGET_DIR="$out/$name/client-target" \
            cargo build --locked --release --example leader_offsets)
        cp "$out/$name/client-target/release/examples/leader_offsets" "$out/$name/offsets"
    done
    readers=("$out/base/offsets" "$out/current/offsets")
    python3 -B "$client/limit.py" "$after" "${readers[@]}" "$out/limit"
    python3 -B "$client/oversize.py" "$before" "${readers[@]}" "$out/oversize"
    python3 -B "$client/offsets.py" "$before" "${readers[@]}" "$out/offsets"
    cp "$out/oversize/oversize.json" "$out/limit/limit.json" "$out/offsets/"
    python3 -B "$client/offset_report.py" "$out/offsets"
    exit
fi

# Replay the rejected cache experiment only against the original broker.
mkdir "$out/trial"
git archive "$base" partitionline-broker | tar -xf - -C "$out/trial"
(cd "$out/trial" && git apply "$here/borrow.patch")
build_operator trial
python3 -B "$perf/rf1-catchup-20261204/prepare.py" --kafka "$K" --operator "$before" \
    --output "$out/seed" --broker-cpu 3 --client-cpu 4
printf '\nlog.retention.ms=-1\n' >> "$out/seed/server.properties"
for mode in cpu final; do
    candidate="$out/trial/operator"
    if [[ $mode == final ]]; then candidate="$after"; fi
    for cpu in 4 1; do
        python3 -B "$here/pages.py" --results "$out/seed" --output "$out/$mode-$cpu" \
            --broker-cpu "$((cpu-1))" --client-cpu "$cpu" --operator "$before" \
            --candidate "$candidate" --kafka "$K"
    done
    python3 -B "$here/report.py" "$out/$mode-4" "$out/$mode-1"
done
