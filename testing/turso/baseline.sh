#!/usr/bin/env bash
# Build the same probes against the exact pre-upgrade lock and v1 DDL.
set -euo pipefail
cd "$(dirname "$0")"
dest=$(mktemp -d)
trap 'rm -rf "$dest"' EXIT
base=aba6a45a9347ab09af1b74a01efba221548ec390
mkdir -p "$dest"/{crates,testing/turso}
cp -R ../../crates/engine-api "$dest/crates/"
out="$dest/testing/turso"
cp -R src examples "$out/"
for file in Cargo.toml Cargo.lock; do
    git show "$base:testing/turso/$file" > "$out/$file"
done
sed -i "s/ with (tokenizer = 'ru_stem')//;s/SCHEMA_VERSION: i64 = 2/SCHEMA_VERSION: i64 = 1/;s/user_version=2/user_version=1/" "$out/src/lib.rs"
export CARGO_TARGET_DIR="${CARGO_TARGET_DIR:-$PWD/target}"
cargo +stable build --release --locked --manifest-path "$out/Cargo.toml" --example latency --example plans --example formats
cp "$CARGO_TARGET_DIR/release/examples/latency" "$CARGO_TARGET_DIR/old-latency"
cp "$CARGO_TARGET_DIR/release/examples/plans" "$CARGO_TARGET_DIR/old-plans"
cp "$CARGO_TARGET_DIR/release/examples/formats" "$CARGO_TARGET_DIR/old-formats"
