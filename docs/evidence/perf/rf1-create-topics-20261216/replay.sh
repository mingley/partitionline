#!/usr/bin/env bash
# From the root of a complete checkout. The offline check needs only Python 3.
set -euo pipefail
here=$(cd "$(dirname "$0")" && pwd)
case ${1:-verify} in
    verify) exec python3 -B "$here/probe.py" ;;
    live) ;;
    *) echo "Use verify or live" >&2; exit 2 ;;
esac
: "${K:?Set K to the Kafka 4.4.0 directory}"
export K="$(cd "$K" && pwd)"
work=$(mktemp -d)
echo "Outputs in $work"
export CARGO_INCREMENTAL=0 CARGO_BUILD_JOBS=2
unset CARGO_PROFILE_RELEASE_LTO CARGO_PROFILE_RELEASE_CODEGEN_UNITS
build_operator() {
    local name=$1 rev=$2 dst="$work/server-$1"
    mkdir "$dst"
    git archive "$rev" partitionline-broker | tar -xf - -C "$dst"
    (cd "$dst" && CARGO_TARGET_DIR="$dst/build" cargo build --locked --release \
        --manifest-path partitionline-broker/Cargo.toml --bin operator)
    cp "$dst/build/release/operator" "$work/$name"
}
build_operator before 6b0debfa88cda7974fbd1b7b6f3e1bd3dff2776e
build_operator after 7a2e660b26d16ac9deec47c129d448cba749967d
cd "$work"
sha256sum before after "$K/libs/kafka-metadata-4.4.0.jar"
python3 -B "$here/probe.py" before after
for label in before after apache; do
    cmp "$label.json" "$here/$label.json"
done
