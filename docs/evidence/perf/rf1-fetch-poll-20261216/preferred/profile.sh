#!/usr/bin/env bash
# Build an isolated test binary. The original responsiveness test stays unchanged.
set -euo pipefail
here=$(cd "$(dirname "$0")" && pwd)
base=76295a16917cb31bed3cbee4036b759e28e3d532
out=$(mktemp -d)
echo "Outputs in $out"
git archive "$base" Cargo.toml Cargo.lock src tests examples clippy.toml README.md | tar -xf - -C "$out"
cp "$out/src/consumer.rs" "$out/previous.rs"
git show c847c10b5a60c3f216b6781720144e7183953609:src/consumer.rs > "$out/src/consumer.rs"
cd "$out"
python3 -B - "$here/measure.rs" <<'PY'
from pathlib import Path
import sys
old = Path("previous.rs").read_text()
start = old.index("async fn snapshot_preferred_epochs(")
end = old.index("\n}", start) + 2
previous = old[start:end].replace("snapshot_preferred_epochs", "previous_snapshot", 1)
with Path("src/consumer.rs").open("a") as output:
    output.write("\n#[cfg(test)]\n" + previous + "\n" + Path(sys.argv[1]).read_text())
PY
export CARGO_INCREMENTAL=0 CARGO_PROFILE_TEST_DEBUG=0 CARGO_BUILD_JOBS=2 CARGO_TARGET_DIR="$out/build"
cargo test --locked --lib --no-run --message-format=json > build.jsonl
python3 -B - <<'PY'
from pathlib import Path
import json, shutil
binary, = (v["executable"] for v in map(json.loads, Path("build.jsonl").read_text().splitlines())
           if v["reason"] == "compiler-artifact" and v.get("executable"))
shutil.copy2(binary, "runner")
PY
if [[ "${1:-}" != build ]]; then bash "$here/run.sh" "$out" "${CPU:-0}"; fi
