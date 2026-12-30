#!/usr/bin/env bash
# Called from run.sh in the build directory with Linux headers and libbpf ready.
set -euo pipefail
lab=$(cd "$(dirname "$0")" && pwd)
rustsrc=$1
rust_llvm=$(rustc -vV | awk -F'[ .]' '/^LLVM version:/ {print $3}')
llvm=$(llvm-link --version | awk -F'version ' '/LLVM version/ {split($2,v,"."); print v[1]; exit}')
[[ $llvm == "$rust_llvm" && $llvm == 22 ]] || {
    echo "Use rustc and LLVM tools built with LLVM 22 (found rustc $rust_llvm, llvm-link $llvm)" >&2
    exit 1
}
flags=()
if [[ ${UKV_BENCH:-0} == 1 ]]; then flags+=(-DUKV_BENCH); fi
if [[ ${UKV_GROUP:-0} == 1 ]]; then flags+=(-DUKV_GROUP); fi
clang "${flags[@]}" "${@:2}" -target bpfel -mcpu=v3 -O2 -g -Wall -Werror -Iinclude -Iguest/usr/include \
    -emit-llvm -c "$lab/loop.bpf.c" -o obj/loop.bc

# Stable rustc has the BPF target, but building core for it requires Cargo's
# build-std flag. Scope the opt-in to this dedicated, dependency-free build.
cargo_config=()
if [[ -d $rustsrc/vendor ]]; then
    cargo_config+=(--config 'source.crates-io.replace-with="rust-src"'
                   --config "source.rust-src.directory=\"$rustsrc/vendor\"" --offline)
fi
export CARGO_TARGET_DIR="$PWD/rust-$(rustc --version | cut -d' ' -f2)"
export CARGO_TARGET_BPFEL_UNKNOWN_NONE_RUSTFLAGS='--emit=llvm-bc -Cpanic=abort -Ccodegen-units=1'
RUSTC_BOOTSTRAP=1 cargo build "${cargo_config[@]}" --manifest-path "$lab/Cargo.toml" \
    --locked -Zbuild-std=core --lib --release --target bpfel-unknown-none
deps="$CARGO_TARGET_DIR/bpfel-unknown-none/release/deps"
bc=("$deps"/uring_search_fixture-*.bc "$deps"/lsm_reader-*.bc)
[[ ${#bc[@]} == 2 ]] || { echo "Expected one .bc file per crate under $deps" >&2; exit 1; }
llvm-link obj/loop.bc "${bc[@]}" -o obj/combined.bc

# Retain the C entry points and their BTF signatures. Inline Rust's private
# ABI before code generation so no aggregate returns or stack arguments cross
# a BPF subprogram boundary.
mapfile -t attrs < <(llvm-nm --defined-only obj/combined.bc |
    awk '$2 ~ /^[tT]$/ && $3 !~ /^(lookup_loop|advance)$/ {
            print "-force-attribute=" $3 ":alwaysinline"
         }')
opt "${attrs[@]}" -passes='internalize,forceattrs,globaldce,default<O2>,globaldce' \
    -internalize-public-api-list=lookup_loop,advance,kv_ops,LICENSE \
    -o obj/final.bc obj/combined.bc
llc -march=bpfel -mcpu=v3 -filetype=obj obj/final.bc -o obj/lookup.bpf.o
llvm-nm --undefined-only obj/lookup.bpf.o | awk '{ print $NF }' | sort >obj/imports
diff -u <(printf '%s\n' bpf_io_uring_get_region bpf_io_uring_submit_sqes) obj/imports
