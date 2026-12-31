#!/usr/bin/env bash
# Use the current checkout for both protocols. The RESP overlay only changes the client.
set -euo pipefail
here=$(cd "$(dirname "$0")" && pwd)
cd "$here/../../../.."
work="$PWD/target/demand-comparison/warm-redis"
mkdir -p "$work/bin"
source_dir=$(mktemp -d "$work/resp.XXXXXXXX")
trap 'rm -rf -- "$source_dir"' EXIT
export CARGO_NET_OFFLINE=true
cargo build --offline --release --locked --bin uring-kv --target-dir target
cp target/release/uring-kv "$work/bin/uring-kv"
cp -r Cargo.toml Cargo.lock src lsm-reader "$source_dir/"
unzip -p experiments/redis-why-7cddb366/measurements.zip resp.rs > "$source_dir/src/resp.rs"
patch -s -F0 -d "$source_dir" -p1 < "$here/../resp.patch"
export CARGO_TARGET_DIR="$work/resp-target"
cargo test --offline --release --locked --manifest-path "$source_dir/Cargo.toml" --bin uring-kv resp::
cargo build --offline --release --locked --manifest-path "$source_dir/Cargo.toml" --bin uring-kv
cp "$CARGO_TARGET_DIR/release/uring-kv" "$work/bin/bench-redis"
sha256sum "$work/bin/"{uring-kv,bench-redis}
