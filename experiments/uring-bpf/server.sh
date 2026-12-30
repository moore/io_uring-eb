#!/usr/bin/env bash
# Called by Cargo only for the ebpf feature. No downloads or privileged setup.
set -euo pipefail
lab=$(cd "$(dirname "$0")" && pwd)
root="$CARGO_MANIFEST_DIR"
cache="$root/target/bpf-lab"
base="$cache/out"
tools="$cache/tools/usr"
libs="$tools/lib/x86_64-linux-gnu"
if [[ $TARGET != x86_64-unknown-linux-gnu || $HOST != "$TARGET" ||
      ! -f $base/libbpf/libbpf.a || ! -f $base/guest/usr/include/linux/io_uring.h ]]; then
    echo 'The ebpf feature requires the x86_64 Linux lab headers and libbpf. See docs/lsm.md.' >&2
    exit 1
fi
# Match the fixture setup for both a project-local and a system LLVM.
if [[ -d $tools/lib/llvm-22/bin ]]; then
    export PATH="$tools/lib/llvm-22/bin:$tools/bin:$PATH"
elif [[ -d /usr/lib/llvm-22/bin ]]; then
    export PATH="/usr/lib/llvm-22/bin:$PATH"
fi
export LD_LIBRARY_PATH="$libs:$tools/lib/llvm-22/lib${LD_LIBRARY_PATH:+:$LD_LIBRARY_PATH}"
export C_INCLUDE_PATH="$tools/include:$tools/include/x86_64-linux-gnu${C_INCLUDE_PATH:+:$C_INCLUDE_PATH}"
export CARGO_NET_OFFLINE=true
unset CARGO_ENCODED_RUSTFLAGS RUSTFLAGS
cd "$OUT_DIR"
mkdir -p obj
ln -sfn "$base/include" include
ln -sfn "$base/guest" guest
# The user region and the program must agree about lane count and alignment.
flags=(-DUKV_SEARCH -DUKV_FIXED_FILE)
UKV_GROUP=1 UKV_BENCH=1 "$lab/program.sh" "$(rustc --print sysroot)/lib/rustlib/src/rust/library" "${flags[@]}" >&2
gcc -O3 -Wall -Wextra -Werror -fPIC -I"$lab" -Iinclude -isystem guest/usr/include \
    -DUKV_BENCH -DUKV_GROUP "${flags[@]}" -c "$root/src/server/worker/ebpf.c" -o obj/ebpf.o
ar rcs libukv_ebpf.a obj/ebpf.o
for dir in "$OUT_DIR" "$base/libbpf" "$libs"; do
    echo "cargo:rustc-link-search=native=$dir"
done
for lib in ukv_ebpf bpf elf zstd; do
    echo "cargo:rustc-link-lib=static=$lib"
done
echo "cargo:rustc-link-lib=z"
