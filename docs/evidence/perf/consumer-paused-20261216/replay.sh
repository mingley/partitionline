#!/usr/bin/env bash
# Run at repository root. Builds stay in private temporary directories.
set -euo pipefail
here=$(cd "$(dirname "$0")" && pwd)
controls=$(dirname "$here")/fetch-framing-20261216/client
before=f27d5362573d36474a551ed659a94ec1c69c1a1a
after=658f6c91950f2f7de152b6f967175048cfdc91c5
case ${1:-verify} in
    verify)
        (cd "$here" && sha256sum -c sha256.txt)
        for study in skip held final; do
            echo "$study"
            gzip -dc "$here/$study.csv.gz" | python3 -B "$here/paused_report.py"
            gzip -dc "$here/$study-controls.csv.gz" | python3 -B "$controls/summary.py" |
                cmp - "$here/$study-controls.json"
        done
        gzip -dc "$here/repeat.csv.gz" | python3 -B "$here/paused_report.py" --repeat
        gzip -dc "$here/repeat-resources.csv.gz" | python3 -B "$here/resources.py"
        gzip -dc "$here/drain.csv.gz" | python3 -B "$here/drain_report.py"
        exit ;;
    final|skip|held) ;;
    *) echo "Expected verify, final, skip or held" >&2; exit 2 ;;
esac
out=$(mktemp -d)
echo "Working directory $out"
export CARGO_INCREMENTAL=0 CARGO_BUILD_JOBS=2 CARGO_TARGET_DIR="$out/build"
unset CARGO_PROFILE_RELEASE_LTO CARGO_PROFILE_RELEASE_CODEGEN_UNITS
for name in before after; do
    source="$out/$name"
    mkdir "$source"
    revision="$before"
    if [[ $name == after && $1 == final ]]; then revision="$after"; fi
    git archive "$revision" src examples Cargo.lock Cargo.toml clippy.toml README.md \
        tests/common/fetch_fixture.rs | tar -xf - -C "$source"
    if [[ $name == after && $1 != final ]]; then
        (cd "$source" && git apply "$here/$1.patch")
    fi
    cp "$here/paused.rs" "$controls/client_framing_probe.rs" "$source/examples/"
    (cd "$source" && touch src/consumer.rs && cargo build --locked --release \
        --example paused --example client_framing_probe)
    for program in paused client_framing_probe; do
        cp "$CARGO_TARGET_DIR/release/examples/$program" "$out/$name-$program"
    done
    sha256sum "$out/$name-"* "$source/src/consumer.rs"
done
python3 -B "$here/run_paused.py" "$out/before-paused" "$out/after-paused" > "$out/paired.csv"
python3 -B "$here/paused_report.py" < "$out/paired.csv"
python3 -B "$controls/run.py" "$out/before-client_framing_probe" "$out/after-client_framing_probe" \
    0 4 > "$out/controls.csv"
python3 -B "$controls/summary.py" < "$out/controls.csv" > "$out/controls.json"
if [[ $1 == final ]]; then
    python3 -B "$here/run_paused.py" "$out/before-paused" "$out/after-paused" --repeat \
        > "$out/repeat.csv" 2> "$out/repeat-resources.csv"
    python3 -B "$here/paused_report.py" --repeat < "$out/repeat.csv"
    python3 -B "$here/resources.py" < "$out/repeat-resources.csv"
    python3 -B "$here/drain.py" "$out/before-paused" "$out/after-paused" > "$out/drain.csv"
    python3 -B "$here/drain_report.py" < "$out/drain.csv"
fi
