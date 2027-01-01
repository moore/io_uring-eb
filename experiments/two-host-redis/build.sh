#!/usr/bin/env bash
# Build the current Rust client twice. Only the temporary copy uses RESP.
set -euo pipefail
here=$(cd "$(dirname "$0")" && pwd)
cd "$here/../.."
work="$PWD/target/two-host-redis"
mkdir -p "$work/bin"
source_dir=$(mktemp -d "$work/resp.XXXXXXXX")
trap 'rm -rf -- "$source_dir"' EXIT
cargo build --offline --release --locked --bin uring-kv --target-dir target
cp target/release/uring-kv "$work/bin/uring-kv"
cp -r Cargo.toml Cargo.lock build.rs src lsm-reader "$source_dir/"
cp "$here/resp.rs" "$source_dir/src/"
patch -s -F0 -d "$source_dir" -p1 < "$here/resp.patch"
opts=(--offline --release --locked --manifest-path "$source_dir/Cargo.toml"
      --target-dir "$work/resp-target" --bin uring-kv)
cargo test "${opts[@]}" resp::
cargo build "${opts[@]}"
cp "$work/resp-target/release/uring-kv" "$work/bin/bench-redis"
sha256sum "$work/bin/"{uring-kv,bench-redis}
