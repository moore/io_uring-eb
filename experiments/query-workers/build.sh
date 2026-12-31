#!/usr/bin/env bash
# Keep the ordinary release client constant, including when the server is
# built with tuning-lab for the polling controls.
set -euo pipefail
here=$(cd "$(dirname "$0")" && pwd)
cd "$here/../.."
out=target/query-workers/bin
mkdir -p "$out"
cargo build --offline --locked --release --bin uring-kv --target-dir target
cp target/release/uring-kv "$out/uring-kv"
cargo build --offline --locked --release --bin uring-kv --target-dir target --features tuning-lab
cp target/release/uring-kv "$out/uring-lab"
# Keep the standard binary in target/release for interactive use.
cargo build --offline --locked --release --bin uring-kv --target-dir target
sha256sum "$out/uring-kv" "$out/uring-lab"
