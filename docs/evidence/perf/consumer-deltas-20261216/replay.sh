#!/usr/bin/env bash
# Run at the root of a complete checkout. Default to local artifact verification.
set -euo pipefail
here=$(cd "$(dirname "$0")" && pwd)
perf=$(dirname "$here")
paused="$perf/consumer-paused-20261216"
framing="$perf/fetch-framing-20261216/client"
out=$(mktemp -d)
echo "Working directory $out"

report() {
    python3 -B "$here/pace_report.py" < "$out/pace.csv" > "$out/pace.txt"
    python3 -B "$paused/drain_report.py" < "$out/drain.csv" > "$out/drain.txt"
    python3 -B "$paused/paused_report.py" < "$out/both.csv" > "$out/both.txt"
    python3 -B "$framing/summary.py" < "$out/small.csv" > "$out/small.json"
    python3 -B "$here/summarize.py" "$out" > "$out/clients-and-brokers.txt"
    for mode in committed uncommitted; do
        python3 -B "$framing/summary.py" --controls < "$out/$mode.csv" > "$out/$mode.json"
    done
    for cpu in 1 4; do
        python3 -B "$here/rf1_control.py" < "$out/cpu$cpu/control.jsonl" > "$out/cpu$cpu/control.txt"
    done
}
case ${1:-verify} in
    verify)
        (cd "$here" && sha256sum -c sha256.txt)
        for f in pace drain both small committed uncommitted; do
            gzip -dc "$here/$f.csv.gz" > "$out/$f.csv"
        done
        for cpu in 4 1; do
            mkdir "$out/cpu$cpu"
            cp "$here/cpu$cpu/"{layout,receipts}.json "$out/cpu$cpu/"
            for level in read_uncommitted read_committed control; do
                gzip -dc "$here/cpu$cpu/$level.jsonl.gz" > "$out/cpu$cpu/$level.jsonl"
            done
        done
        report
        for f in pace.txt drain.txt both.txt small.json clients-and-brokers.txt committed.json uncommitted.json cpu{1,4}/control.txt; do
            cmp "$out/$f" "$here/$f"
        done
        echo "Verified retained public consumer, client and broker comparisons."
        exit ;;
    live) ;;
    *) echo "Use verify or live" >&2; exit 2 ;;
esac

K=$(realpath "${K:?set K to kafka_2.13-4.4.0}")
export K
include=$(realpath "${RDKAFKA_INCLUDE:?set the directory containing rdkafka.h}")
library=$(realpath "${RDKAFKA_LIBRARY:?set the path to the shared library}")
export LD_LIBRARY_PATH="$(dirname "$library")${LD_LIBRARY_PATH:+:$LD_LIBRARY_PATH}"
export CARGO_INCREMENTAL=0 CARGO_BUILD_JOBS=2
unset CARGO_PROFILE_RELEASE_LTO CARGO_PROFILE_RELEASE_CODEGEN_UNITS
before=43dc478ea6f340085d5d2823879e6ab0a1a57973
after=c62d68280435d46ac709bb513bfb51abf5b96c57
drivers="$perf/client-fetch-pages-20261203"
readers="$out/readers"
git archive "$before" partitionline-broker | tar -xf - -C "$out"
CARGO_TARGET_DIR="$out/broker-build" cargo build --locked --release --bin operator \
    --manifest-path "$out/partitionline-broker/Cargo.toml"
op="$out/broker-build/release/operator"
python3 -B "$perf/stable-fetch-20261204/build.py" --drivers "$drivers" --output "$readers" \
    --target "$out/build" peers --kafka "$K" --include "$include" --librdkafka "$library"
for name in before after; do
    src="$out/src-$name"
    mkdir "$src"
    git archive "${!name}" src examples Cargo.toml Cargo.lock clippy.toml README.md tests/common/fetch_fixture.rs |
        tar -xf - -C "$src"
    cp "$framing/client_framing_probe.rs" "$paused/paused.rs" "$here/paced.rs" "$src/examples/"
    python3 -B - "$src" "$drivers" <<'PY'
from pathlib import Path
import sys
src, drivers = map(Path, sys.argv[1:])
text = (drivers / "readback.rs").read_text()
assert text.count("IsolationLevel::ReadUncommitted") == 1
(src / "examples/committed_fetch_reader.rs").write_text(text.replace(
    "IsolationLevel::ReadUncommitted",
    'match std::env::var("PL_READER_ISOLATION")?.as_str() { "read_committed" => IsolationLevel::ReadCommitted, "read_uncommitted" => IsolationLevel::ReadUncommitted, value => return Err(format!("unknown isolation level {value}").into()) }'))
PY
    (cd "$src" && CARGO_TARGET_DIR="$src/build" cargo build --locked --release --example paused \
        --example client_framing_probe --example paced --example committed_fetch_reader)
    for e in paused client_framing_probe paced; do
        cp "$src/build/release/examples/$e" "$out/$name-$e"
    done
    cp "$src/build/release/examples/committed_fetch_reader" "$readers/bin/$name"
done
sha256sum "$op" "$out/"{before,after}-* "$readers/bin/"* "$readers/java/Readback.class"
python3 -B "$here/pace.py" "$paused" "$out/before-paced" "$out/after-paced" > "$out/pace.csv"
python3 -B "$paused/drain.py" "$out/before-paused" "$out/after-paused" > "$out/drain.csv"
python3 -B "$paused/run_paused.py" "$out/before-paused" "$out/after-paused" > "$out/both.csv"
python3 -B "$framing/run.py" "$out/before-client_framing_probe" "$out/after-client_framing_probe" 0 4 > "$out/small.csv"
export PYTHONPATH="$perf/rf1-discovery-20261216${PYTHONPATH:+:$PYTHONPATH}"
for c in 4 1; do
    taskset -c "$((c - 1))" python3 -B "$here/live.py" "$drivers" "$op" "$readers" "$out/cpu$c" "$c"
done
for mode in committed uncommitted; do
    python3 -B "$here/controls.py" "$out/before-client_framing_probe" "$out/after-client_framing_probe" "$mode" > "$out/$mode.csv"
done
for c in 1 4; do
    taskset -c "$((c - 1))" python3 -B "$here/rf1_control.py" "$drivers" "$op" "$readers/bin" "$out/control-$c" "$c" > "$out/cpu$c/control.jsonl"
done
report
