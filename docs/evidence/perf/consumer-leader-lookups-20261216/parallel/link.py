"""Link isolated probe programs using the exact locked Cargo library artifacts."""
from pathlib import Path
import json
import subprocess
import sys

target = Path(sys.argv[1]).resolve()
source = Path(__file__).resolve().parent
counter = (target / "benchmarks/codec/src/lib.rs").read_text()
(target / "counter.rs").write_text(
    "use std::alloc::{GlobalAlloc, Layout, System};\n"
    "use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};\n"
    + counter[counter.index("/// Allocation census counts"):]
)
flags = ["--extern=partitionline=" + str(target / "libpartitionline.rlib")]
for line in (target / "build.jsonl").read_text().splitlines():
    item = json.loads(line)
    if item.get("reason") != "compiler-artifact":
        continue
    name = item["target"]["name"]
    for filename in item["filenames"]:
        if filename.endswith((".rlib", ".so")):
            flags.append("-Ldependency=" + str(Path(filename).parent))
        if filename.endswith(".rlib") and name in ("bytes", "parking_lot", "rustls", "tokio_rustls", "tokio", "base64", "serde_json", "crc32c", "sha2", "hmac", "url"):
            flags.append(f"--extern={name}={filename}")
for name in sys.argv[2:]:
    (target / f"{name}.rs").write_bytes((source / f"{name}.rs").read_bytes())
    subprocess.run(["rustc", "--edition=2021", "-Copt-level=3", "-Cdebuginfo=0",
                    f"{name}.rs", *dict.fromkeys(flags), "-o", name], cwd=target, check=True)
