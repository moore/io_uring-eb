#!/usr/bin/env bash
# A local guest overlay. Use the server's search/Reads machinery and the KVM
# grouped object. The extra target compiles the BPF cursor ABI to native x86.
set -euo pipefail
here=$(cd "$(dirname "$0")" && pwd)
root=$(cd "$here/../../../.." && pwd)
cache="$root/target/bpf-lab"
perf="$cache/perf"
out="$perf/cores/work"
mkdir -p "$out"
export CARGO_NET_OFFLINE=true CARGO_TARGET_DIR="$perf/project/target"
project=$(mktemp -d "$perf/cores/work.XXXXXXXX")
trap 'rm -rf -- "$project"' EXIT
cp -r "$root"/{Cargo.toml,Cargo.lock,src,lsm-reader} "$project/"
patch -s -d "$project" -p1 < "$here/../worker.patch"
src="$project/src"
w="$src/server/worker"
cp "$here/../bpf.rs" "$w/"
cat "$here/group.rs" >> "$w/bpf.rs"
mkdir -p "$w/lookup" "$src/bin/kvm-init" "$project/lsm-cursor"
cp "$here/lookup.rs" "$w/"
# Reuse the reader without its calibration routine in the child.
sed '/^\/\/ Before the timed trials/,$d' "$here/pmu.rs" > "$w/lookup/pmu.rs"
cat "$here/batch.rs" >> "$w/runs.rs"
sed 's/use lsm_reader::{Action, Header, KEY_READ, PAGE, Search};/use lsm_reader::{Action, Header, KEY_READ, PAGE}; use super::step::Step as Search;/' \
    "$w/runs.rs" > "$w/cursor_runs.rs"
grep -Fq 'use super::step::Step as Search;' "$w/cursor_runs.rs"
# Keep the native one-probe ABI as a fixed control after the eBPF change.
previous="$project/previous"
mkdir -p "$previous/experiments/uring-bpf"
cp -r "$project/lsm-reader" "$previous/"
cp "$here"/../../{search.rs,loop.bpf.c,shared.h} "$previous/experiments/uring-bpf/"
"$here/../search/control.sh" "$previous"
patch --batch --fuzz=0 -s -d "$previous" -p1 < "$here/previous.patch"
cp -r "$previous/lsm-reader/src" "$project/lsm-cursor/"
grep -Fq 'if cfg!(target_arch = "bpf") { 1 } else { 10 }' "$project/lsm-cursor/src/lib.rs"
sed -i 's/target_arch = "bpf"/all()/g' "$project"/lsm-cursor/src/*.rs
rustc --edition=2024 -C opt-level=3 -C codegen-units=1 --crate-name lsm_cursor --crate-type=rlib \
    "$project/lsm-cursor/src/lib.rs" -o "$out/liblsm_cursor.rlib"
sed -e '/^#!\[no_std\]/d; /^#!\[cfg(target_arch/d' \
    -e 's/^use lsm_reader::/use lsm_cursor::/' -e '/^pub extern "C" fn rust_next/i #[inline(never)]' \
    "$previous/experiments/uring-bpf/search.rs" > "$w/step.rs"
grep -Fq '#[inline(never)]' "$w/step.rs"
grep -Fq 'use lsm_cursor::' "$w/step.rs"
cat "$here/step.rs" >> "$w/step.rs"
printf '\nmod step;\nmod cursor_runs;\npub(crate) mod lookup;\n' >> "$src/server/worker.rs"
printf '\npub(crate) use worker::lookup;\n' >> "$src/server.rs"
sed -i '/^fn main() -> Result<()> {/a\    if std::env::args().nth(1).as_deref() == Some("lookup") {return server::lookup::run();}' "$src/main.rs"
# Reuse the guest setup, CPU pinning, launcher and result transport.
init="$src/bin/kvm-init"
cp "$here/pmu.rs" "$here/../redis.rs" "$init/"
{
    echo '#![allow(dead_code)]'
    sed '/^fn run() -> Result<()>/,$d' "$here/../init.rs"
    cat "$here/work-init.rs"
    sed -n '/^fn main() {/,$p' "$here/../init.rs"
} > "$init/main.rs"
cargo rustc --manifest-path "$project/Cargo.toml" --locked --release --bin uring-kv -- \
    --extern "lsm_cursor=$out/liblsm_cursor.rlib" \
    -Lnative="$perf" -Lnative="$cache/out/libbpf" -Lnative="$cache/tools/usr/lib/x86_64-linux-gnu" \
    -lstatic=bridge -lstatic=bpf -lstatic=elf -lstatic=zstd -lz
cargo build --manifest-path "$project/Cargo.toml" --locked --release --bin kvm-init
cp "$CARGO_TARGET_DIR/release/"{uring-kv,kvm-init} "$out/"
