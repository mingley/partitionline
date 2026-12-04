#!/usr/bin/env bash
# Build the same public consumer driver on three Rust sources and both peers.
set -euo pipefail
if [[ $# != 6 ]]; then
  echo "usage: bash build.sh NEW_BUILD_DIR PUBLISHED_CRATE CANDIDATE_CRATE KAFKA_DIST RDKAFKA_INCLUDE_DIR RDKAFKA_SHARED_LIBRARY" >&2
  exit 2
fi
here=$(cd "$(dirname "$0")" && pwd)
out=$(realpath -m "$1")
published=$(realpath "$2")
candidate=$(realpath "$3")
kafka=$(realpath "$4")
rd_include=$(realpath "$5")
rd_library=$(realpath "$6")
before=$(git rev-parse --verify --end-of-options "${BEFORE_REV:-8e807843e407ab04f057d5d623c8f2ae4f2a1912}^{commit}")
mkdir "$out"
mkdir "$out/bin" "$out/java"
printf '%s  %s\n' 64a0f75a8c9b3c9854f90bc0760949e1e6b1bdd6e25c740c446f2b11314b0713 "$published" | sha256sum -c -
printf '%s  %s\n' 09f5d9bf81240b985d1adb83d1cb4e84faa7d0591de01478b2a47e776550cd1a "$rd_include/rdkafka.h" | sha256sum -c -
for name in published before candidate; do
  src="$out/source-$name"
  mkdir "$src"
  if [[ $name == before ]]; then
    git archive "$before" Cargo.toml Cargo.lock src examples clippy.toml | tar -xf - -C "$src"
  else
    archive=$published
    if [[ $name == candidate ]]; then archive=$candidate; fi
    tar -xf "$archive" --strip-components=1 -C "$src"
    printf '\n[workspace]\n' >> "$src/Cargo.toml"
  fi
  cp "$here/readback.rs" "$src/examples/comparison_reader.rs"
  printf '\n[[example]]\nname = "comparison_reader"\npath = "examples/comparison_reader.rs"\n' >> "$src/Cargo.toml"
  cargo build --locked --release --manifest-path "$src/Cargo.toml" --target-dir "$out/target-$name" --example comparison_reader
  cp "$out/target-$name/release/examples/comparison_reader" "$out/bin/$name"
done
java -m jdk.compiler/com.sun.tools.javac.Main -cp "$kafka/libs/kafka-clients-4.4.0.jar" -d "$out/java" "$here/Readback.java"
cc -std=c11 -O3 -Wall -Wextra -Werror -isystem "$rd_include" "$here/readback.c" "$rd_library" \
  "-Wl,-rpath,$(dirname "$rd_library")" -o "$out/bin/librdkafka"
python3 - "$out" "$published" "$candidate" "$kafka" "$rd_library" "$before" <<'PY'
import hashlib, json, subprocess, sys
from pathlib import Path
out, published, candidate, kafka, rd = map(Path, sys.argv[1:6])
def digest(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()
def vcs(name):
    return json.loads((out / f"source-{name}/.cargo_vcs_info.json").read_text())["git"]
data = {"published_git": vcs("published"), "before_git": sys.argv[6], "candidate_git": vcs("candidate"),
        "archive_sha256": {"published": digest(published), "candidate": digest(candidate)},
        "binary_sha256": {p.name: digest(p) for p in sorted((out/"bin").iterdir())},
        "java_class_sha256": digest(out/"java/Readback.class"),
        "kafka_clients_jar_sha256": digest(kafka/"libs/kafka-clients-4.4.0.jar"),
        "librdkafka_so_sha256": digest(rd),
        "rustc": subprocess.check_output(["rustc","--version"],text=True).strip(),
        "java": subprocess.check_output(["java","-version"],stderr=subprocess.STDOUT,text=True).strip(),
        "cc": subprocess.check_output(["cc","--version"],text=True).splitlines()[0]}
(out/"builds.json").write_text(json.dumps(data,indent=2)+"\n")
PY
