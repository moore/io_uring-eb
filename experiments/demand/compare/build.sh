#!/usr/bin/env bash
# Compile both unmodified servers and their black-box tests. Use a throwaway
# source copy for the supervisor, RESP adapter and diagnostic controls.
set -euo pipefail
here=$(cd "$(dirname "$0")" && pwd)
root=$(cd "$here/../../.." && pwd)
cd "$root"
perf="$root/experiments/uring-bpf/perf"
work="$root/target/demand-comparison"
out="$work/bin"
if [[ ${1:-} == --records || ${1:-} == --probe || ${1:-} == --whole ]]; then
    out="$work/records-bin"
fi
mkdir -p "$out"
export CARGO_TARGET_DIR="$root/target" CARGO_NET_OFFLINE=true
server() {
    local name=$1 exe
    shift
    cargo build --release --locked --offline --bin uring-kv "$@"
    cp "$CARGO_TARGET_DIR/release/uring-kv" "$out/$name"
    UKV_TEST_BINARY="/$name" cargo test --offline --locked --release --test lsm --no-run \
        --message-format=json "$@" > "$out/$name-tests.json"
    exe=$(python3 -c 'import json,sys
print(next(r["executable"] for r in map(json.loads,sys.stdin)
    if r.get("executable") and r["target"]["name"]=="lsm"))' < "$out/$name-tests.json")
    cp "$exe" "$out/$name-test"
}
case ${1:-} in
    ""|--records) server uring-ebpf --features ebpf; server uring-kv ;;
    --controls|--workloads|--probe|--whole) ;;
    *) echo "Usage: $0 [--controls|--workloads|--records|--probe|--whole]" >&2; exit 2 ;;
esac

project=$(mktemp -d "$work/overlay.XXXXXXXX")
trap 'rm -rf -- "$project"' EXIT
cp -r Cargo.toml Cargo.lock src lsm-reader "$project/"
init="$project/src/bin/kvm-init"
mkdir -p "$init"
cp "$perf/init.rs" "$init/main.rs"
cp "$perf/redis.rs" "$perf/cores/pmu.rs" "$perf/server/check.rs" "$init/"
patch -s -F0 -d "$init" -p1 < "$perf/server/guest.patch"
patch -s -F0 -d "$init" -p1 < "$here/guest.patch"
export CARGO_TARGET_DIR="$work/overlay-target"
if [[ ${1:-} == --whole ]]; then
    patch -s -F0 -d "$project" -p1 < "$here/whole.patch"
    cargo build --manifest-path "$project/Cargo.toml" --offline --locked --release --bin uring-kv
    cp "$CARGO_TARGET_DIR/release/uring-kv" "$out/whole"
    exit 0
fi
if [[ -n ${1:-} ]]; then
    suite=${1#--}
    patch -s -F0 -d "$init" -p1 < "$here/$suite.patch"
    cargo build --manifest-path "$project/Cargo.toml" --offline --locked --release --bin kvm-init
    cp "$CARGO_TARGET_DIR/release/kvm-init" "$out/$suite-init"
    if [[ $suite == probe ]]; then
        cp "$here/records/probe.rs" "$project/src/bin/probe.rs"
        cargo build --manifest-path "$project/Cargo.toml" --offline --locked --release --bin probe
        cp "$CARGO_TARGET_DIR/release/probe" "$out/probe"
    elif [[ $suite == records ]]; then
        # Only the temporary binary gains the synchronous, unguarded mmap
        # and forced io-wq variants. Real benchmark runs use the plain build.
        patch -s -F0 -d "$project" -p1 < "$here/dispatch.patch"
        cargo build --manifest-path "$project/Cargo.toml" --offline --locked --release --bin uring-kv
        cp "$CARGO_TARGET_DIR/release/uring-kv" "$out/dispatch"
    fi
    exit 0
fi
unzip -p experiments/redis-why-7cddb366/measurements.zip resp.rs > "$project/src/resp.rs"
patch -s -F0 -d "$project" -p1 < "$here/resp.patch"
cargo test --manifest-path "$project/Cargo.toml" --offline --locked --release --bin uring-kv resp::
cargo build --manifest-path "$project/Cargo.toml" --offline --locked --release --bin kvm-init --bin uring-kv
cp "$CARGO_TARGET_DIR/release/kvm-init" "$out/init"
cp "$CARGO_TARGET_DIR/release/uring-kv" "$out/bench-redis"
