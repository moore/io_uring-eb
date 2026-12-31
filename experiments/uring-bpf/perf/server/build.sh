#!/usr/bin/env bash
# Package unmodified release servers and their TCP tests. Only the guest
# supervisor, Redis client framing, and historical controls use overlays.
set -euo pipefail
here=$(cd "$(dirname "$0")" && pwd)
perf=$(dirname "$here")
root=$(cd "$here/../../../.." && pwd)
cd "$root"
work="$root/target/bpf-lab/perf"
out="$work/integrated"
mkdir -p "$out"
export CARGO_NET_OFFLINE=true CARGO_TARGET_DIR="$root/target"
case ${1:-} in
    ""|--cold-init|--guest-only|--window-only|--layout-only) ;;
    *) echo "Usage: $0 [--cold-init|--guest-only|--window-only|--layout-only]" >&2; exit 2 ;;
esac
build() {
    local name=$1
    shift
    cargo build --release --locked --offline --bin uring-kv "$@"
    cp target/release/uring-kv "$out/$name"
    if [[ $name != ebpf-lab ]]; then
        UKV_TEST_BINARY="/$name" cargo test --offline --locked --release --test lsm --no-run \
            --message-format=json "$@" > "$out/$name-tests.json"
        exe=$(python3 -c 'import json,sys
print(next(r["executable"] for r in map(json.loads,sys.stdin)
    if r.get("executable") and r["target"]["name"]=="lsm"))' < "$out/$name-tests.json")
        cp "$exe" "$out/$name-test"
    fi
}
if [[ -z ${1:-} ]]; then
    build uring-kv
    build uring-ebpf --features ebpf
    build ebpf-lab --features ebpf,tuning-lab
    "$perf/build.sh" --unrolled
    cp "$work/uring-kv" "$out/old-server"
    cp "$work/group/obj/lookup.bpf.o" "$out/group.bpf.o"
fi
project=$(mktemp -d "$out/guest.XXXXXXXX")
trap 'rm -rf -- "$project"' EXIT
cp -r "$root"/{Cargo.toml,Cargo.lock,src,lsm-reader} "$project/"
init="$project/src/bin/kvm-init"
mkdir -p "$init"
cp "$perf/init.rs" "$init/main.rs"
cp "$perf/redis.rs" "$perf/cores/pmu.rs" "$here/check.rs" "$init/"
patch -s -d "$init" -p1 < "$here/guest.patch"
export CARGO_TARGET_DIR="$work/project/target"
if [[ ${1:-} == --cold-init ]]; then
    cargo build --manifest-path "$project/Cargo.toml" --offline --locked --release --bin kvm-init
    cp "$CARGO_TARGET_DIR/release/kvm-init" "$out/cold-init"
    exit 0
fi
# Repeat the sibling controls at one and three writers.
cp -r "$init" "$project/src/bin/layout-init"
patch -s -d "$project/src/bin/layout-init" -p1 < "$here/layout.patch"
cargo build --manifest-path "$project/Cargo.toml" --offline --locked --release --bin layout-init
cp "$CARGO_TARGET_DIR/release/layout-init" "$out/layout-init"
if [[ ${1:-} == --layout-only ]]; then exit 0; fi
# Only the client-window suite varies the per-stream cap.
cp -r "$init" "$project/src/bin/window-init"
patch -s -d "$project/src/bin/window-init" -p1 < "$here/window.patch"
cargo build --manifest-path "$project/Cargo.toml" --offline --locked --release --bin window-init
cp "$CARGO_TARGET_DIR/release/window-init" "$out/window-init"
if [[ ${1:-} == --window-only ]]; then exit 0; fi
cargo build --manifest-path "$project/Cargo.toml" --offline --locked --release --bin kvm-init
cp "$CARGO_TARGET_DIR/release/kvm-init" "$out/init"
unzip -p "$root/experiments/redis-why-7cddb366/measurements.zip" resp.rs > "$project/src/resp.rs"
patch -s -d "$project" -p1 < "$perf/resp.patch"
cargo build --manifest-path "$project/Cargo.toml" --offline --locked --release --bin uring-kv
cp "$CARGO_TARGET_DIR/release/uring-kv" "$out/bench-redis"
