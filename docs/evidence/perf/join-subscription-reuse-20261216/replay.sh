#!/usr/bin/env bash
# Run from the Partitionline repository root with rustc 1.100.1, cached deps and CPUs 0,1.
set -euo pipefail
tools=$(cd "$(dirname "$0")" && pwd)
root=$(mktemp -d)
echo "Probe results: $root"
git archive 1bb04b878a91dd68c4a0e036a8061c1067a21cb3 Cargo.toml Cargo.lock clippy.toml rust-toolchain.toml tests src examples README.md 'docs/*.md' | tar -x -C "$root"
git show a76af88c916fc1df459140b03c21bfc0b59c5f03:src/group.rs > "$root/candidate.rs"
cd "$root"
cp "$tools"/{counts.c,probe-setup.py,probe-build.sh,probe-run.sh,paired.sh,verify.py,qualification.sh} .
cp "$tools/join_probe.rs" tests
cat > env <<'VARS'
export CARGO_TARGET_DIR="$PWD/target"
export CARGO_NET_OFFLINE=true
export CARGO_BUILD_JOBS=2 CARGO_INCREMENTAL=0 CARGO_PROFILE_TEST_DEBUG=0 CARGO_PROFILE_DEV_DEBUG=0 RUST_TEST_THREADS=1
VARS
source ./env
python3 -B probe-setup.py
taskset -c 0,1 cc -O2 -c counts.c -o counts.o
bash probe-build.sh old
cp candidate.rs src/group.rs
bash probe-build.sh new
bash paired.sh
python3 -B verify.py > summary.json
bash qualification.sh
