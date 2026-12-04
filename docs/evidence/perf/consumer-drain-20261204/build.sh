#!/usr/bin/env bash
# Build both public drivers with each crate's locked release profile.
set -euo pipefail
if [[ $# -ne 5 ]]; then
  echo "usage: bash build.sh PUBLISHED.crate BEFORE.crate CANDIDATE.crate KAFKA_DIR OUTPUT" >&2
  exit 2
fi
here=$(cd "$(dirname "$0")" && pwd)
kafka=$(realpath "$4")
output=$(realpath -m "$5")
mkdir -p "$output/bin" "$output/java"
for name in published before candidate; do
  case "$name" in
    published) archive=$1 ;;
    before) archive=$2 ;;
    candidate) archive=$3 ;;
  esac
  src="$output/source-$name"
  mkdir "$src"
  tar -xf "$archive" --strip-components=1 -C "$src"
  cp "$here/../client-fetch-pages-20261203/readback.rs" "$src/examples/comparison_reader.rs"
  cp "$here/multipart.rs" "$src/examples/drain_multipart.rs"
  cat >> "$src/Cargo.toml" <<'TOML'

[workspace]

[[example]]
name = "comparison_reader"
path = "examples/comparison_reader.rs"

[[example]]
name = "drain_multipart"
path = "examples/drain_multipart.rs"
TOML
  cargo build --locked --release --manifest-path "$src/Cargo.toml" --target-dir "$output/target" --example comparison_reader --example drain_multipart
  cp "$output/target/release/examples/comparison_reader" "$output/bin/$name"
  cp "$output/target/release/examples/drain_multipart" "$output/bin/multi-$name"
  if [[ $name == candidate ]]; then
    cp "$here/pause.rs" "$src/examples/check_drain_pause.rs"
    cat >> "$src/Cargo.toml" <<'TOML'

[[example]]
name = "check_drain_pause"
path = "examples/check_drain_pause.rs"
TOML
    cargo build --locked --release --manifest-path "$src/Cargo.toml" --target-dir "$output/target" --example check_drain_pause
    cp "$output/target/release/examples/check_drain_pause" "$output/bin/pause"
  fi
done
java -m jdk.compiler/com.sun.tools.javac.Main -cp "$kafka/libs/kafka-clients-4.4.0.jar" -d "$output/java" "$here/Multipart.java"
