#!/usr/bin/env bash
# Run from a checkout of the repository. No existing server or study is modified.
set -euo pipefail
here=$(cd "$(dirname "$0")" && pwd)
parent=$(dirname "$here")
perf=$(dirname "$parent")
base=9173559bc5d47389d122e6c5e1333f465363122b
case ${1:-verify} in
    verify)
        (cd "$here" && sha256sum -c sha256.txt)
        python3 -B "$here/native_report.py" "$here/native-4" "$here/native-1"
        python3 -B "$parent/report.py" "$here/dispatch-4" "$here/dispatch-1"
        exit ;;
    live) ;;
    *) echo "Expected verify or live" >&2; exit 2 ;;
esac

kafka=$(realpath "${K:?set K to kafka_2.13-4.4.0}")
include=$(realpath "${RDKAFKA_INCLUDE:?directory containing rdkafka.h}")
library=$(realpath "${RDKAFKA_LIBRARY:?librdkafka shared object}")
export LD_LIBRARY_PATH="$(dirname "$library")${LD_LIBRARY_PATH:+:$LD_LIBRARY_PATH}"
export CARGO_INCREMENTAL=0 CARGO_BUILD_JOBS=2
unset CARGO_PROFILE_RELEASE_LTO CARGO_PROFILE_RELEASE_CODEGEN_UNITS
out=$(mktemp -d)
echo "Working directory $out"
for version in base dispatch; do
    mkdir "$out/$version"
    git archive "$base" partitionline-broker | tar -xf - -C "$out/$version"
    if [[ $version == dispatch ]]; then
        (cd "$out/$version" && git apply "$here/dispatch.patch")
    fi
    CARGO_TARGET_DIR="$out/$version/build" cargo build --locked --release --bin operator \
        --manifest-path "$out/$version/partitionline-broker/Cargo.toml"
done
operator="$out/base/build/release/operator"
python3 -B "$perf/stable-fetch-20261204/build.py" --drivers "$perf/client-fetch-pages-20261203" \
    --output "$out/readers" --target "$out/bin" peers --include "$include" \
    --librdkafka "$library" --kafka "$kafka"
cp "$out/readers/readback.c" "$out/"
(cd "$out" && git apply "$here/reader.patch")
cc -std=c11 -O3 -Wall -Wextra -Werror -isystem "$include" "$out/readback.c" "$library" \
    "-Wl,-rpath,$(dirname "$library")" -o "$out/traced"
python3 -B "$perf/rf1-catchup-20261204/prepare.py" --kafka "$kafka" --operator "$operator" \
    --output "$out/seed" --broker-cpu 3 --client-cpu 4
printf '\nlog.retention.ms=-1\n' >> "$out/seed/server.properties"
args=(--operator "$operator" --results "$out/seed" --kafka "$kafka")
for mode in native dispatch; do
    for c in 4 1; do
        placement=(--broker-cpu "$((c-1))" --client-cpu "$c" --output "$out/$mode-$c")
        if [[ $mode == native ]]; then
            python3 -B "$here/native.py" "${args[@]}" "${placement[@]}" \
                --plain "$out/readers/bin/librdkafka" --traced "$out/traced" \
                --header "$include/rdkafka.h" --library "$library"
        else
            python3 -B "$parent/pages.py" "${args[@]}" "${placement[@]}" \
                --candidate "$out/dispatch/build/release/operator"
        fi
    done
done
python3 -B "$here/native_report.py" "$out/native-4" "$out/native-1"
python3 -B "$parent/report.py" "$out/dispatch-4" "$out/dispatch-1"
