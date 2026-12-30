#!/usr/bin/env bash
# Requires the unprivileged tool and header cache from ../run.sh.
set -euo pipefail
here=$(cd "$(dirname "$0")" && pwd)
lab=$(dirname "$here")
root=$(cd "$here/../../.." && pwd)
cache="$root/target/bpf-lab"
tools="$cache/tools/usr"
out="$cache/out"
work="$cache/perf"
libs="$tools/lib/x86_64-linux-gnu"
export PATH="$tools/lib/llvm-22/bin:$tools/bin:$PATH"
export LD_LIBRARY_PATH="$libs:$tools/lib/llvm-22/lib${LD_LIBRARY_PATH:+:$LD_LIBRARY_PATH}"
export LIBRARY_PATH="$libs${LIBRARY_PATH:+:$LIBRARY_PATH}"
export C_INCLUDE_PATH="$tools/include:$tools/include/x86_64-linux-gnu${C_INCLUDE_PATH:+:$C_INCLUDE_PATH}"
export CARGO_NET_OFFLINE=true
mkdir -p "$work"/{project,fixture/obj,wide/obj,group/obj}
cd "$work"

# The archived unrolling comparison needs the byte-load reader and one
# start or completion per callback. Keep its bitcode cache separate.
program="$lab/program.sh"
objects="$work"
if [[ ${1:-} == --unrolled ]]; then
    objects="$work/unrolled-control"
    src="$objects/experiments/uring-bpf"
    mkdir -p "$objects/lsm-reader" "$src"
    cp -r "$root/lsm-reader/"{Cargo.toml,src} "$objects/lsm-reader/"
    cp "$lab"/{Cargo.lock,Cargo.toml,program.sh,loop.bpf.c,shared.h,search.rs,oracle.rs} "$src/"
    "$here/search/control.sh" "$objects"
    program="$src/program.sh"
fi

# Compile the two-lane fixture, a wider counter-only version and grouped SQEs.
for variant in fixture wide group; do
    (
        mkdir -p "$objects/$variant/obj"
        cd "$objects/$variant"
        ln -sfn "$out/include" include
        ln -sfn "$out/guest" guest
        bench=0
        flags=()
        group=0
        if [[ $variant != fixture ]]; then bench=1; flags=(-DUKV_BENCH); fi
        if [[ $variant == group ]]; then group=1; flags+=(-DUKV_GROUP); fi
        UKV_GROUP=$group UKV_BENCH=$bench "$program" "$(rustc --print sysroot)/lib/rustlib/src/rust/library"
        if [[ $objects != "$work" ]]; then cp obj/* "$work/$variant/obj/"; fi
        gcc -O3 -Wall -Wextra -Werror -fPIC -Iinclude -isystem guest/usr/include \
            "${flags[@]}" -c "$here/bridge.c" -o "$work/$variant.o"
    )
done
ar rcs libbridge.a fixture.o wide.o group.o
if [[ ${1:-} == --objects-only ]]; then exit; fi

# Isolate the experimental FFI and worker integration from ordinary builds.
project=$(mktemp -d "$work/source.XXXXXX")
trap 'rm -rf -- "$project"' EXIT
cp -r "$root"/{Cargo.toml,Cargo.lock,src,lsm-reader} "$project/"
patch -s -d "$project" -p1 < "$here/worker.patch"
mkdir -p "$project/src/bin/kvm-init"
cp "$here/bpf.rs" "$project/src/server/worker/"
cp "$here/init.rs" "$project/src/bin/kvm-init/main.rs"
cp "$here/redis.rs" "$here/cores/pmu.rs" "$project/src/bin/kvm-init/"
export CARGO_TARGET_DIR="$work/project/target"
build_kv() {
    cargo rustc --manifest-path "$project/Cargo.toml" --locked --release --bin uring-kv -- \
        -Lnative="$work" -Lnative="$out/libbpf" -Lnative="$libs" \
        -lstatic=bridge -lstatic=bpf -lstatic=elf -lstatic=zstd -lz
}
build_kv
cargo build --manifest-path "$project/Cargo.toml" --locked --release --bin kvm-init
cp "$CARGO_TARGET_DIR/release/"{uring-kv,kvm-init} "$work/"
if [[ ${1:-} == --with-redis ]]; then
    # Reuse the project's RESP adapter and change only the generator's framing.
    unzip -p "$root/experiments/redis-why-7cddb366/measurements.zip" resp.rs > "$project/src/resp.rs"
    patch -s -d "$project" -p1 < "$here/resp.patch"
    build_kv
    cp "$CARGO_TARGET_DIR/release/uring-kv" "$work/bench-redis"
fi
