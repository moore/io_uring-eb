#!/usr/bin/env bash
# Experimental build only. Reuse the toolchain, corpus and cpio tool from run.sh.
set -euo pipefail
here=$(cd "$(dirname "$0")" && pwd)
lab=$(cd "$here/../../.." && pwd)
root=$(cd "$lab/../.." && pwd)
cache="$root/target/bpf-lab"
base="$cache/out"
work="$cache/perf/cores/unroll"
tools="$cache/tools/usr"
libs="$tools/lib/x86_64-linux-gnu"
export PATH="$tools/lib/llvm-22/bin:$tools/bin:$PATH"
export LD_LIBRARY_PATH="$libs:$tools/lib/llvm-22/lib${LD_LIBRARY_PATH:+:$LD_LIBRARY_PATH}"
export LIBRARY_PATH="$libs${LIBRARY_PATH:+:$LIBRARY_PATH}"
export C_INCLUDE_PATH="$tools/include:$tools/include/x86_64-linux-gnu${C_INCLUDE_PATH:+:$C_INCLUDE_PATH}"
export CARGO_NET_OFFLINE=true
export QEMU="$tools/bin/qemu-system-x86_64" QEMU_MODULE_DIR="$libs/qemu"
export QEMU_DATA_DIR="$tools/share/qemu" QEMU_BIOS="$tools/share/seabios/bios-256k.bin"
kernel="$cache/ubuntu-packages/26.10-eval/7.3.0-27-generic/boot/vmlinuz-7.3.0-27-generic"
check=0
prototype=0
for arg in "$@"; do
    case $arg in
        --check-kvm) check=1 ;;
        --prototype) prototype=1 ;;
        *) echo "usage: $0 [--check-kvm] [--prototype]" >&2; exit 2 ;;
    esac
done

# Keep the source path stable in the BPF debug metadata.
project="$work/src"
src="$project/experiments/uring-bpf"
mkdir -p "$src" "$work/out/obj" "$project/lsm-reader"
cp -r "$root"/lsm-reader/{Cargo.toml,src} "$project/lsm-reader/"
cp "$lab"/{Cargo.lock,Cargo.toml,program.sh,loop.bpf.c,shared.h,search.rs,oracle.rs} "$src/"
if (( prototype )); then
    "$here/../../search/control.sh" "$project"
    patch --batch --fuzz=0 -s -d "$project" -p1 < "$here/../previous.patch"
    patch --batch --fuzz=0 -s -d "$project" -p1 < "$here/flat.patch"
    builds=(flat trace)
else
    # Run the host bounds test against both the loop and the BPF-specific
    # source path. The VM then loads the exact objects used by the server.
    sed -i 's/target_arch = "bpf"/all()/g' "$project"/lsm-reader/src/*.rs
    builds=(group wide fixture)
fi
for tree in "$root" "$project"; do
    rustc --crate-name lsm_reader --crate-type lib --edition=2024 -O \
        "$tree/lsm-reader/src/lib.rs" -o "$work/liblsm_reader.rlib"
    abi=()
    if [[ $tree == "$project" && $prototype == 0 ]]; then abi=(--cfg ukv_word_page); fi
    rustc "${abi[@]}" --extern lsm_reader="$work/liblsm_reader.rlib" --edition=2024 -O \
        "$here/bounds.rs" -o "$work/bounds"
    "$work/bounds"
done

cd "$work/out"
ln -sfn "$base/include" include
ln -sfn "$base/guest" guest
for kind in "${builds[@]}"; do
    dest="$work/$kind"
    mkdir -p "$dest/obj"
    flags=()
    case $kind in
        flat|group) flags=(-DUKV_BENCH -DUKV_GROUP) ;;
        wide) flags=(-DUKV_BENCH) ;;
    esac
    if (( prototype )); then
        bench=0
        if [[ $kind == flat ]]; then bench=1; fi
        UKV_GROUP=$bench UKV_BENCH=$bench "$src/program.sh" "$(rustc --print sysroot)/lib/rustlib/src/rust/library"
        objects="$work/out/obj"
        cp "$objects/lookup.bpf.o" "$dest/lookup.bpf.o"
    else
        objects="$cache/perf/$kind/obj"
    fi
    echo "Checking $kind"
    cp "$objects/lookup.bpf.o" "$dest/obj/"
    opt -passes='print<loops>' -disable-output "$objects/final.bc" 2>"$dest/loops.txt"
    gcc -O2 -Wall -Wextra -Werror -static -Iinclude -isystem guest/usr/include \
        "${flags[@]}" "$lab/guest.c" "$base/libbpf/libbpf.a" -lelf -lzstd -lz -pthread -o "$dest/obj/init"
    if (( check )); then
        ln -sfn "$base/corpus" "$dest/corpus"
        ln -sfn "$base/data" "$dest/data"
        python3 -B "$lab/boot.py" "$dest" --kernel-build "$base/guest" --kvm-kernel "$kernel"
    fi
done
