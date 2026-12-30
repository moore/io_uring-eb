#!/usr/bin/env bash
# Build the two-worker experiment in isolation after ../build.sh.
set -euo pipefail
here=$(cd "$(dirname "$0")" && pwd)
root=$(cd "$here/../../../.." && pwd)
cache="$root/target/bpf-lab"
perf="$cache/perf"
out="$perf/cores/scale"
mkdir -p "$out"
export CARGO_NET_OFFLINE=true
export CARGO_TARGET_DIR="$perf/project/target"
project=$(mktemp -d "$perf/cores/experiment.XXXXXXXX")
trap 'rm -rf -- "$project"' EXIT
cp -r "$root"/{Cargo.toml,Cargo.lock,src,lsm-reader} "$project/"
patch -s -d "$project" -p1 < "$here/../worker.patch"
cp "$here/../bpf.rs" "$project/src/server/worker/"
mkdir -p "$project/src/bin/kvm-init"
cp "$here/../init.rs" "$project/src/bin/kvm-init/main.rs"
cp "$here/../redis.rs" "$here/pmu.rs" "$project/src/bin/kvm-init/"
patch -s -d "$project" -p1 < "$here/scale.patch"

# A private copy of the existing bridge keeps the ring, buffers, registration
# and libbpf objects local to worker two. Both load identical BPF bytecode.
objcopy --redefine-sym group_open=other_open --redefine-sym group_run=other_run \
    "$perf/group.o" "$out/other.o"
ar rcs "$out/libother.a" "$out/other.o"
cargo rustc --manifest-path "$project/Cargo.toml" --release --locked --features tuning-lab --bin uring-kv -- \
    -Lnative="$perf" -Lnative="$out" -Lnative="$cache/out/libbpf" \
    -Lnative="$cache/tools/usr/lib/x86_64-linux-gnu" \
    -lstatic=bridge -lstatic=other -lstatic=bpf -lstatic=elf -lstatic=zstd -lz
cargo build --manifest-path "$project/Cargo.toml" --locked --release --bin kvm-init
cp "$CARGO_TARGET_DIR/release/"{uring-kv,kvm-init} "$out/"
