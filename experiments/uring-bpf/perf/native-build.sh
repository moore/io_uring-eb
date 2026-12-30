#!/usr/bin/env bash
# Native test overlay. Normal builds and the guest's executables are untouched.
set -euo pipefail
here=$(cd "$(dirname "$0")" && pwd)
root=$(cd "$here/../../.." && pwd)
cache="$root/target/bpf-lab"
out="$cache/out"
tools="$cache/tools/usr"
libs="$tools/lib/x86_64-linux-gnu"
work="$cache/native"
mkdir -p "$work"
cd "$work"
export CARGO_NET_OFFLINE=true
export CARGO_TARGET_DIR="$work/target"
export C_INCLUDE_PATH="$tools/include:$tools/include/x86_64-linux-gnu"
cflags=(-O3 -Wall -Wextra -Werror -fPIC -I"$out/include" -isystem "$out/guest/usr/include")
gcc "${cflags[@]}" -c "$here/native-start.c" -o start.o
for variant in fixture wide group; do
    obj="$cache/perf/$variant/obj/lookup.bpf.o"
    [[ -s $obj ]] || { echo "Run $here/build.sh --objects-only first" >&2; exit 1; }
    # Link exactly the BPF object used in the guest. No runtime object path.
    mkdir -p "$variant"
    xxd -i -n program "$obj" | sed 's/^unsigned char program/static const unsigned char program/; /unsigned int program_len/d' > "$variant/embedded.h"
    flags=(-DUKV_NATIVE)
    if [[ $variant != fixture ]]; then flags+=(-DUKV_BENCH); fi
    if [[ $variant == group ]]; then flags+=(-DUKV_GROUP); fi
    gcc "${cflags[@]}" "${flags[@]}" -I"$work/$variant" -c "$here/bridge.c" -o "$variant.o"
done
ar rcs libnative.a start.o fixture.o wide.o group.o
project=$(mktemp -d "$work/build.XXXXXXXX")
trap 'rm -rf -- "$project"' EXIT
cp -r "$root"/{Cargo.toml,Cargo.lock,src,lsm-reader} "$project/"
cp "$here/bpf.rs" "$project/src/server/worker/"
patch -s -d "$project" -p1 < "$here/worker.patch"
patch -s -d "$project" -p1 < "$here/native.patch"
cargo rustc --manifest-path "$project/Cargo.toml" --locked --release --bin uring-kv -- \
    -Lnative="$work" -Lnative="$out/libbpf" -Lnative="$libs" \
    -lstatic=native -lstatic=bpf -lstatic=elf -lstatic=zstd -lz
install -m 0755 "$CARGO_TARGET_DIR/release/uring-kv" "$work/uring-kv.new"
mv "$work/uring-kv.new" "$work/uring-kv"
for variant in fixture wide group; do
    ln -sfn uring-kv "kv-$variant"
done
sha256sum "$work/uring-kv" "$cache"/perf/{fixture,wide,group}/obj/lookup.bpf.o > build.sha256
