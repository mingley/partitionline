#!/usr/bin/env bash
# Run at the repository root. Verification uses only Python, NumPy and cmp.
set -euo pipefail
here=$(cd "$(dirname "$0")" && pwd)
case ${1:-verify} in
    verify)
        python3 -B "$here/wire.py"
        python3 -B "$here/analyze.py" | cmp - "$here/summary.json"
        echo "Wire cases, receipts, schedules and summaries verified."
        exit ;;
    wire|timing|all) ;;
    *) echo "Expected verify, wire, timing or all" >&2; exit 2 ;;
esac

export PYTHONPATH="$here/../rf1-discovery-20261216"
K=$(cd "${K:?Set K to an Apache Kafka 4.4.0 distribution}" && pwd)
export K
work=$(mktemp -d)
echo "Outputs in $work"
if [[ -n ${BINS:-} ]]; then
    for name in before after client offsets-020; do
        cp "$BINS/$name" "$work/$name"
    done
else
    export CARGO_INCREMENTAL=0 CARGO_BUILD_JOBS=2
    unset CARGO_PROFILE_RELEASE_LTO CARGO_PROFILE_RELEASE_CODEGEN_UNITS
    operator() {
        local name=$1 rev=$2 dst="$work/build-$1"
        mkdir "$dst"
        git archive "$rev" partitionline-broker | tar -xf - -C "$dst"
        (cd "$dst" && CARGO_TARGET_DIR="$dst/build" cargo build --release --locked \
            --manifest-path partitionline-broker/Cargo.toml --bin operator)
        cp "$dst/build/release/operator" "$work/$name"
    }
    operator before c28db2491af798ad2402cba44f8ffa89af3301e6
    operator after f3683621e5b9ed22ccb01ca1f66e5ab1cb2e909e

    mkdir "$work/split"
    git archive 4b9f68b4d3d83524f27a666f7177595d46130832 Cargo.toml Cargo.lock clippy.toml \
        src examples README.md 'docs/*.md' | tar -xf - -C "$work/split"
    cp "$here/../cold-producer-20261216/cold_send.rs" "$work/split/examples/"
    (cd "$work/split" && CARGO_TARGET_DIR="$PWD/build" cargo build --release --locked --example cold_send)
    cp "$work/split/build/release/examples/cold_send" "$work/client"

    mkdir "$work/published"
    cp -R "${PUBLISHED:?Set PUBLISHED to the unpacked partitionline 0.2.0 crate}/." "$work/published/"
    (
        cd "$work/published"
        grep -q '87eb1b824c97943207d3de36c6683402fe52d316' .cargo_vcs_info.json
        sha256sum -c <<'SUMS'
79eff2bb6d284a30ece5a2d32d4d9ab04f7bfd8a3a6cbd70a82c3ba867269373  src/admin.rs
016ce012bc3e3e390fc2269b0428a6a147a0ad5ef8be7b1a1ed80e6bd8d25e3c  Cargo.lock
SUMS
        cp "$here/probe.rs" examples/offsets020.rs
        printf '\n[[example]]\nname = "offsets020"\npath = "examples/offsets020.rs"\n' >> Cargo.toml
        CARGO_TARGET_DIR="$PWD/build" cargo build --release --locked --example offsets020
    )
    cp "$work/published/build/release/examples/offsets020" "$work/offsets-020"
fi
cd "$work"
cat > strict <<'WRAPPER'
#!/usr/bin/env bash
exec "$(dirname "$0")/after" "$@" --list-offsets-mode kafka
WRAPPER
chmod +x strict
sha256sum before after client offsets-020

if [[ $1 != timing ]]; then
    mkdir wire
    (cd wire && python3 -B "$here/wire.py" ../client ../offsets-020 ../before ../after ../strict)
fi
if [[ $1 != wire ]]; then
    for pair in ${PLACEMENTS:-0:1,2 4:2,3}; do
        cpu=${pair%:*}
        mkdir "speed-$cpu"
        (cd "speed-$cpu" && python3 -B "$here/timing.py" "$cpu" "${pair#*:}" \
            ../client ../before ../after ../strict)
    done
    python3 -B "$here/analyze.py" speed-*/cpu-*.csv.gz > summary.json
fi
