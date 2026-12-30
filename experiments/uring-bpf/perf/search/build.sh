#!/usr/bin/env bash
# Only the standalone drivers, the shared LSM reader and the BPF objects.
set -euo pipefail
here=$(cd "$(dirname "$0")" && pwd)
lab=$(cd "$here/../.." && pwd)
root=$(cd "$lab/../.." && pwd)
cache="$root/target/bpf-lab"
base="$cache/out"
out="$cache/perf/search"
tools="$cache/tools/usr"
libs="$tools/lib/x86_64-linux-gnu"
all=0
check=0
for arg in "$@"; do
    case $arg in
        --all) all=1 ;;
        --check-kvm) check=1 ;;
        *) echo "usage: $0 [--all] [--check-kvm]" >&2; exit 2 ;;
    esac
done

export CARGO_TARGET_DIR="$out/cargo" CARGO_NET_OFFLINE=true
cargo build --offline --locked --manifest-path "$here/Cargo.toml" --release
cp "$CARGO_TARGET_DIR/release/lookup-bench" "$out/init"

export PATH="$tools/lib/llvm-22/bin:$tools/bin:$PATH"
export LD_LIBRARY_PATH="$libs:$tools/lib/llvm-22/lib${LD_LIBRARY_PATH:+:$LD_LIBRARY_PATH}"
export LIBRARY_PATH="$libs${LIBRARY_PATH:+:$LIBRARY_PATH}"
export C_INCLUDE_PATH="$tools/include:$tools/include/x86_64-linux-gnu${C_INCLUDE_PATH:+:$C_INCLUDE_PATH}"
export QEMU="$tools/bin/qemu-system-x86_64" QEMU_MODULE_DIR="$libs/qemu"
export QEMU_DATA_DIR="$tools/share/qemu" QEMU_BIOS="$tools/share/seabios/bios-256k.bin"
kernel="$cache/ubuntu-packages/26.10-eval/7.3.0-27-generic/boot/vmlinuz-7.3.0-27-generic"
if [[ -n ${UKV_KVM_KERNEL:-} ]]; then kernel=$(realpath "$UKV_KVM_KERNEL"); fi
rustsrc="$(rustc --print sysroot)/lib/rustlib/src/rust/library"

# Use one build path for cargo's BPF bitcode cache. Older variants are
# reconstructed only in this private copy, after the current reader builds.
project="$out/src"
src="$project/experiments/uring-bpf"
mkdir -p "$out/build/obj" "$out/programs" "$src" "$project/lsm-reader"
cp -r "$root/lsm-reader/"{Cargo.toml,src} "$project/lsm-reader/"
cp "$lab"/{Cargo.lock,Cargo.toml,program.sh,loop.bpf.c,shared.h,search.rs,oracle.rs} "$src/"
cd "$out/build"
ln -sfn "$base/include" include
ln -sfn "$base/guest" guest

program() {
    local name=$1 bench=1
    local flags=(-DUKV_BENCH)
    shift
    if [[ $name == trace ]]; then bench=0; flags=(); fi
    echo "Building $name"
    UKV_GROUP=1 UKV_BENCH=$bench "$src/program.sh" "$rustsrc" -DUKV_SEARCH "$@"
    cp obj/lookup.bpf.o "$out/programs/$name.o"
    if (( check )); then
        local dest="$out/check/$name"
        mkdir -p "$dest/obj"
        cp "$out/programs/$name.o" "$dest/obj/lookup.bpf.o"
        sha256sum "$out/programs/$name.o" | sed 's|  .*/|  |'
        gcc -O2 -Wall -Wextra -Werror -static -Iinclude -isystem guest/usr/include \
            -DUKV_SEARCH "${flags[@]}" -DUKV_GROUP "$@" "$lab/guest.c" \
            "$base/libbpf/libbpf.a" -lelf -lzstd -lz -pthread -o "$dest/obj/init"
        ln -sfn "$base/corpus" "$dest/corpus"
        ln -sfn "$base/data" "$dest/data"
        python3 -B "$lab/boot.py" "$dest" --kernel-build "$base/guest" --kvm-kernel "$kernel"
        # Keep the serial log and the exact object. The per-program image
        # embeds a copy of the same 40 MiB corpus and can be regenerated.
        rm -f -- "$dest/initrd"
    fi
}

program tuned_file -DUKV_FIXED_FILE
program tuned
if (( check )); then
    # Two lanes, full traces, the same per-callback event limit. The
    # fixture can hold a real page in a pipe to force an asynchronous read.
    program trace -DUKV_STEP_LIMIT=16
fi
if (( all )); then
    program tuned_buf -DUKV_FIXED_BUFFERS
    program tuned_both -DUKV_FIXED_FILE -DUKV_FIXED_BUFFERS
    program single -DUKV_SINGLE_STEP
    program wave -DUKV_YIELD_AFTER_SUBMIT
    program limit32 -DUKV_STEP_LIMIT=32
    "$here/control.sh" "$project" words
    program grouped -DUKV_YIELD_AFTER_SUBMIT
    program words -DUKV_SINGLE_STEP
    patch --batch --fuzz=0 -s -d "$project" -p1 < "$here/before-words.patch"
    program drain -DUKV_YIELD_AFTER_SUBMIT
    program base -DUKV_SINGLE_STEP
    program base_file -DUKV_SINGLE_STEP -DUKV_FIXED_FILE
fi
