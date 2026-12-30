#!/usr/bin/env bash
# Build the guest and run the isolated verifier/lookup tests, as an ordinary user.
set -euo pipefail
lab=$(cd "$(dirname "$0")" && pwd)
root=$(cd "$lab/../.." && pwd)
cache="$root/target/bpf-lab"
out="$cache/out"
mkdir -p "$cache/download" "$out"/{guest,obj,libbpf,include}
cd "$out"

if [[ $# == 1 && $1 == --bootstrap-ubuntu ]]; then
    python3 "$lab/ubuntu.py" "$cache"
elif [[ $# != 0 ]]; then
    echo "usage: $0 [--bootstrap-ubuntu]" >&2
    exit 2
fi

# Optional private packages. Do not install anything into the host.
tools="$cache/tools/usr"
if [[ -d $tools ]]; then
    export PATH="$tools/lib/llvm-22/bin:$tools/bin:$PATH"
    export BISON_PKGDATADIR="$tools/share/bison" M4="$tools/bin/m4"
    libs="$tools/lib/x86_64-linux-gnu"
    export LD_LIBRARY_PATH="$libs:$tools/lib/llvm-22/lib${LD_LIBRARY_PATH:+:$LD_LIBRARY_PATH}"
    export LIBRARY_PATH="$libs${LIBRARY_PATH:+:$LIBRARY_PATH}"
    export C_INCLUDE_PATH="$tools/include:$tools/include/x86_64-linux-gnu${C_INCLUDE_PATH:+:$C_INCLUDE_PATH}"
    export PKG_CONFIG_PATH="$libs/pkgconfig${PKG_CONFIG_PATH:+:$PKG_CONFIG_PATH}"
    export QEMU_MODULE_DIR="$libs/qemu" QEMU_DATA_DIR="$tools/share/qemu"
    export QEMU_BIOS="$tools/share/seabios/bios-256k.bin"
elif [[ -d /usr/lib/llvm-22/bin ]]; then
    export PATH="/usr/lib/llvm-22/bin:$PATH"
fi
for prog in gcc make flex bison pahole clang llvm-link llvm-nm opt llc qemu-system-x86_64 rustc cargo python3; do
    command -v "$prog" >/dev/null || { echo "Missing $prog. See $lab/README.md" >&2; exit 1; }
done
rustsrc=$(rustc --print sysroot)/lib/rustlib/src/rust/library
[[ -f $rustsrc/core/Cargo.toml ]] || { echo 'Install rust-src for the active toolchain' >&2; exit 1; }
export ARCH=x86_64 KBUILD_BUILD_USER=fixture KBUILD_BUILD_HOST=local
export KBUILD_BUILD_TIMESTAMP='2026-12-20T12:00:00+0000'
jobs=${JOBS:-$(nproc)}
if [[ -z ${JOBS:-} && $jobs -gt 10 ]]; then jobs=10; fi

version=7.4
source_dir="$cache/linux-$version"
archive="$cache/download/linux-$version.tar.xz"
digest=59e4a4492710120c2bbbb4308a230137d40e5c3addfda656ef443153f02c5db6
if [[ ! -d $source_dir ]]; then
    if [[ ! -f $archive ]]; then
        curl -fL --retry 3 "https://cdn.kernel.org/pub/linux/kernel/v7.x/linux-$version.tar.xz" -o "$archive.tmp"
        mv "$archive.tmp" "$archive"
    fi
    printf '%s  %s\n' "$digest" "$archive" | sha256sum -c -
    unpack=$(mktemp -d "$cache/unpack.XXXXXXXX")
    tar -xJf "$archive" -C "$unpack"
    mv "$unpack/linux-$version" "$source_dir"
    rmdir "$unpack"
fi

echo "Building x86 Linux $version with io_uring BPF ops"
kernel=(make -s -C "$source_dir" O="$out/guest")
if [[ ! -f guest/.config || ! -f config.used ]] || ! cmp -s "$lab/kernel.config" config.used; then
    "${kernel[@]}" tinyconfig >config.log
    (cd guest && "$source_dir/scripts/kconfig/merge_config.sh" -m .config "$lab/kernel.config") >>config.log
    "${kernel[@]}" olddefconfig >>config.log
    cp "$lab/kernel.config" config.used
fi
for option in IO_URING_BPF_OPS BPF_JIT DEBUG_INFO_BTF; do
    grep -qx "CONFIG_$option=y" guest/.config || { echo "Missing guest CONFIG_$option" >&2; exit 1; }
done
"${kernel[@]}" -j"$jobs" bzImage headers >kernel.log 2>&1 || { tail -40 kernel.log; exit 1; }
make -s -C "$source_dir/tools/lib/bpf" -j"$jobs" OUTPUT="$out/libbpf/" DESTDIR="$out" \
    prefix= install_headers "$out/libbpf/libbpf.a" >libbpf.log 2>&1 || { tail -40 libbpf.log; exit 1; }

"$lab/program.sh" "$rustsrc"
gcc -O2 -Wall -Wextra -Werror -static -Iinclude -isystem guest/usr/include \
    "$lab/guest.c" libbpf/libbpf.a -lelf -lzstd -lz -pthread -o obj/init

export CARGO_TARGET_DIR="$out/native"
cargo build --manifest-path "$root/Cargo.toml" --release --locked --bin uring-kv
cargo build --manifest-path "$lab/Cargo.toml" --release --locked --offline --bin oracle
python3 "$lab/fixtures.py" "$out" native/release/uring-kv native/release/oracle
python3 "$lab/boot.py" "$out" --timeout "${GUEST_TIMEOUT:-120}"
