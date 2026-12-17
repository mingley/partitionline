#!/usr/bin/env bash
# Run from the repository root. Live comparisons only listen on loopback.
set -euo pipefail
here=$(cd "$(dirname "$0")" && pwd)
case ${1:-verify} in
    verify)
        (cd "$here" && sha256sum -c sha256.txt)
        python3 -B "$here/study.py" "$here/samples" | cmp - "$here/results.txt"
        echo "Verified raw samples, server counts, paired intervals and missed schedules."
        exit ;;
    live) ;;
    *) echo "Use verify or live" >&2; exit 2 ;;
esac

before=c37018d1db3007f41c0d2872eb067b145728d845
after=cd01fe222552374d3e194f0b8d68a8b13bdf9dcc
out=$(mktemp -d)
echo "Working directory $out"
export CARGO_INCREMENTAL=0 CARGO_BUILD_JOBS=2
for name in before after; do
    src="$out/$name"
    mkdir "$src"
    git archive "${!name}" Cargo.toml Cargo.lock src examples tests/common README.md \
        clippy.toml benchmarks/codec/src/lib.rs | tar -xf - -C "$src"
    (
        cd "$src"
        export CARGO_TARGET_DIR="$src/target"
        cargo build --release --locked --lib --message-format=json >build.jsonl
        cp "$CARGO_TARGET_DIR/release/libpartitionline.rlib" .
    )
    python3 -B "$here/link.py" "$src" reader
done
python3 -B "$here/link.py" "$out/before" fixture
(cd "$out" && sha256sum before/fixture before/reader after/reader >builds.txt)
python3 -B "$here/study.py" "$out/samples" "$out" | tee "$out/results.txt"
