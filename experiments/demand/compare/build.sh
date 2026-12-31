#!/usr/bin/env bash
# Rebuild the archived record strategies without changing the working tree.
# The archived overlays and original TCP controls depend on the old CLI.
set -euo pipefail
here=$(cd "$(dirname "$0")" && pwd)
root=$(cd "$here/../../.." && pwd)
cd "$root"
perf="$root/experiments/uring-bpf/perf"
work="$root/target/demand-comparison"
out="$work/bin"
if [[ ${1:-} == --records || ${1:-} == --probe || ${1:-} == --whole || ${1:-} == --storage || ${1:-} == --native ]]; then
    out="$work/records-bin"
fi
mkdir -p "$out"
revision=9a62a61f0f1191439cb032e2d86d196b9fb07c733350a14ba7a41bb189d441ba
project=$(mktemp -d "$work/overlay.XXXXXXXX")
trap 'rm -rf -- "$project"' EXIT
# Reset modification times on extraction. Otherwise Cargo can mistake
# a prior patched binary for the unmodified source in the shared target.
git archive "$revision" -- Cargo.toml Cargo.lock src lsm-reader tests | tar -xm -C "$project"
export CARGO_TARGET_DIR="$work/overlay-target" CARGO_NET_OFFLINE=true
server() {
    local name=$1 exe
    shift
    cargo build --manifest-path "$project/Cargo.toml" --release --locked --offline --bin uring-kv "$@"
    cp "$CARGO_TARGET_DIR/release/uring-kv" "$out/$name"
    UKV_TEST_BINARY="/$name" cargo test --manifest-path "$project/Cargo.toml" --offline --locked --release --test lsm --no-run \
        --message-format=json "$@" > "$out/$name-tests.json"
    exe=$(python3 -c 'import json,sys
print(next(r["executable"] for r in map(json.loads,sys.stdin)
    if r.get("executable") and r["target"]["name"]=="lsm"))' < "$out/$name-tests.json")
    cp "$exe" "$out/$name-test"
}
case ${1:-} in
    --baseline) server baseline; exit 0 ;;
    ""|--records)
        git archive "$revision" -- build.rs experiments/uring-bpf/{Cargo.toml,Cargo.lock,server.sh,program.sh,attach.h,ring.h,shared.h,loop.bpf.c,oracle.rs,search.rs} | tar -xm -C "$project"
        mkdir -p "$project/target"
        ln -s "$root/target/bpf-lab" "$project/target/bpf-lab"
        # The BPF linker expects exactly one bitcode file per crate.
        # A new source directory gives these files new Cargo hashes.
        CARGO_TARGET_DIR="$project/target" server uring-ebpf --features ebpf
        server uring-kv
        ;;
    --controls|--workloads|--probe|--whole|--storage|--native) ;;
    *) echo "Usage: $0 [--baseline|--controls|--workloads|--records|--probe|--whole|--storage|--native]" >&2; exit 2 ;;
esac

if [[ ${1:-} == --whole || ${1:-} == --storage || ${1:-} == --native ]]; then
    patch -s -F0 -d "$project" -p1 < "$here/whole.patch"
    if [[ $1 != --whole ]]; then
        patch -s -F0 -d "$project" -p1 < "$here/random.patch"
    fi
    if [[ $1 == --native ]]; then
        patch -s -F0 -d "$project" -p1 < "$here/direct.patch"
        mkdir -p "$project/src/bin"
        cp "$here/records/native_bursts.rs" "$project/src/bin/native-bursts.rs"
        sed -n '/^pub fn pattern(/,/^}/p' "$project/src/fixture.rs" > "$project/src/bin/pattern.inc"
        cargo build --manifest-path "$project/Cargo.toml" --offline --locked --release --bin native-bursts
        cp "$CARGO_TARGET_DIR/release/native-bursts" "$out/native-bursts"
    fi
    cargo build --manifest-path "$project/Cargo.toml" --offline --locked --release --bin uring-kv
    cp "$CARGO_TARGET_DIR/release/uring-kv" "$out/${1#--}"
    exit 0
fi
init="$project/src/bin/kvm-init"
mkdir -p "$init"
cp "$perf/init.rs" "$init/main.rs"
cp "$perf/redis.rs" "$perf/cores/pmu.rs" "$init/"
git show "$revision:experiments/uring-bpf/perf/server/check.rs" > "$init/check.rs"
patch -s -F0 -d "$init" -p1 < "$perf/server/guest.patch"
patch -s -F0 -d "$init" -p1 < "$here/guest.patch"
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
