#!/usr/bin/env bash
# Run from the repository root. All live data and builds stay in a fresh directory.
set -euo pipefail
here=$(cd "$(dirname "$0")" && pwd)
perf=$(dirname "$here")
out=$(mktemp -d)
echo "Working directory $out"
framing="$perf/fetch-framing-20261216/client"
case ${1:-verify} in
    verify)
        python3 -B - "$here" <<'PY'
import hashlib, json, sys
from pathlib import Path
here = Path(sys.argv[1])
digest = hashlib.sha256((here / "raw.tar.gz").read_bytes()).hexdigest()
if digest != json.loads((here / "builds.json").read_text())["sha256"]["archive"]:
    raise ValueError("unexpected raw archive")
PY
        tar -xzf "$here/raw.tar.gz" -C "$out"
        python3 -B "$here/summarize.py" "$out" > "$out/replay.json"
        cmp "$out/replay.json" "$here/summary.json"
        gzip -dc "$here/loopback.csv.gz" | python3 -B "$framing/summary.py" > "$out/loopback.json"
        cmp "$out/loopback.json" "$here/loopback.json"
        echo "Verified serial, scheduled and loopback results"
        exit ;;
    live) ;;
    *) echo "Expected verify or live" >&2; exit 2 ;;
esac

kafka=$(realpath "${K:?set K to kafka_2.13-4.4.0}")
include=$(realpath "${RDKAFKA_INCLUDE:?set the directory containing rdkafka.h}")
library=$(realpath "${RDKAFKA_LIBRARY:?set the path to the shared library}")
export LD_LIBRARY_PATH="$(dirname "$library")${LD_LIBRARY_PATH:+:$LD_LIBRARY_PATH}"
export CARGO_INCREMENTAL=0 CARGO_BUILD_JOBS=2
unset CARGO_PROFILE_RELEASE_LTO CARGO_PROFILE_RELEASE_CODEGEN_UNITS
stable="$perf/stable-fetch-20261204"
drivers="$perf/client-fetch-pages-20261203"
readers="$out/readers"
before=a64a220265051a220a4c3733d2f069cb020ed365
candidate=d5e2a7fba09d36c7e8c7daf0e9d9c9d1973cfd32
broker=7a2e660b26d16ac9deec47c129d448cba749967d
git archive "$broker" partitionline-broker | tar -xf - -C "$out"
CARGO_TARGET_DIR="$out/broker-build" cargo build --locked --release --bin operator \
    --manifest-path "$out/partitionline-broker/Cargo.toml"
op="$out/broker-build/release/operator"

# Use the same source driver and isolation selection as the December 4 readers.
python3 -B "$stable/build.py" --drivers "$drivers" --output "$readers" --target "$out/build" \
    peers --kafka "$kafka" --include "$include" --librdkafka "$library"
for name in before candidate; do
    src="$out/$name"
    mkdir "$src"
    git archive "${!name}" Cargo.toml Cargo.lock clippy.toml src examples tests/common/fetch_fixture.rs |
        tar -xf - -C "$src"
    cp "$framing/client_framing_probe.rs" "$src/examples/"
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
    (cd "$src" && CARGO_TARGET_DIR="$src/build" cargo build --locked --release \
        --example client_framing_probe --example committed_fetch_reader)
    cp "$src/build/release/examples/committed_fetch_reader" "$readers/bin/$name"
    cp "$src/build/release/examples/client_framing_probe" "$out/loop-$name"
    python3 -B - "$src" "$readers" "$name" <<'PY'
from pathlib import Path
import hashlib, json, sys
src, dst, name = Path(sys.argv[1]), Path(sys.argv[2]), sys.argv[3]
files = dict(records=src / "src/protocol/records.rs", consumer=src / "src/consumer.rs",
             driver=src / "examples/committed_fetch_reader.rs", executable=dst / "bin" / name,
             lock=src / "Cargo.lock")
hashes = {k + "_sha256": hashlib.sha256(v.read_bytes()).hexdigest() for k, v in files.items()}
(dst / (name + ".json")).write_text(json.dumps(dict(recompiled=True, **hashes), indent=2) + "\n")
PY
done

python3 -B "$framing/run.py" "$out/loop-before" "$out/loop-candidate" 0 4 > "$out/loopback.csv"
python3 -B "$framing/summary.py" < "$out/loopback.csv" > "$out/loopback.json"
python3 -B "$perf/rf1-catchup-20261204/prepare.py" --kafka "$kafka" --operator "$op" \
    --output "$out/seed" --broker-cpu 3 --client-cpu 4
printf '\nlog.retention.ms=-1\n' >> "$out/seed/server.properties"
cp "$out/seed/layout.json" "$out/"
common=(--results "$out/seed" --kafka "$kafka" --operator "$op" --readers "$readers")
for phase in 0 1; do
    if [[ $phase == 0 ]]; then
        placement=(--broker-cpu 3 --client-cpu 4)
        levels=(read_committed read_uncommitted)
    else
        placement=(--broker-cpu 0 --client-cpu 1)
        levels=(read_uncommitted read_committed)
    fi
    for level in "${levels[@]}"; do
        python3 -B "$stable/run.py" "${common[@]}" "${placement[@]}" --output "$out/$level-$phase" \
            --mode compare --phase "$phase" --rounds 12 --warmups 2 --isolation "$level"
    done
done
for phase in 0 1; do
    if [[ $phase == 0 ]]; then bc=3; cc=4; else bc=0; cc=1; fi
    python3 -B "$here/pace.py" "${common[@]}" --output "$out/pace-$phase" \
        --phase "$phase" --broker-cpu "$bc" --client-cpu "$cc"
done
python3 -B "$here/summarize.py" "$out" > "$out/summary.json"
