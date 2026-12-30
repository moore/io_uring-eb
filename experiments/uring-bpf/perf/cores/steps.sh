#!/usr/bin/env bash
# Rebuild the former loop for the paired KVM control or a historical step sweep.
set -euo pipefail
root=$(cd "$(dirname "$0")/../../../.." && pwd)
lab="$root/experiments/uring-bpf"
cache="$root/target/bpf-lab"
work="$cache/perf/cores"
tools="$cache/tools/usr"
libs="$tools/lib/x86_64-linux-gnu"
export PATH="$tools/lib/llvm-22/bin:$tools/bin:$PATH"
export LD_LIBRARY_PATH="$libs:$tools/lib/llvm-22/lib${LD_LIBRARY_PATH:+:$LD_LIBRARY_PATH}"
export CARGO_NET_OFFLINE=true
n=${1:-10}
[[ $n =~ ^([1-9]|10)$ ]] || { echo "Choose 1 to 10 comparisons per transition." >&2; exit 2; }
out="$work/steps-$n"
mkdir -p "$out/obj"
project=$(mktemp -d "$work/steps.XXXXXXXX")
trap 'rm -rf -- "$project"' EXIT
src="$project/experiments/uring-bpf"
mkdir -p "$src"
cp -r "$root/lsm-reader" "$project/"
cp "$lab"/{Cargo.lock,Cargo.toml,program.sh,loop.bpf.c,shared.h,search.rs,oracle.rs} "$src/"
"$lab/perf/search/control.sh" "$project"
patch --batch --fuzz=0 -s -d "$project" -p1 < "$lab/perf/cores/previous.patch"
file="$project/lsm-reader/src/lib.rs"
grep -q 'const STEPS: usize =.*{ 1 } else { 10 }' "$file"
sed -i "/const STEPS: usize =/s/{ 1 } else/{ $n } else/" "$file"
# Cargo hashes the temporary source path into its bitcode filenames.
# Isolate this invocation so a second build cannot link a stale crate.
cd "$project"
mkdir obj
ln -sfn "$cache/out/include" include
ln -sfn "$cache/out/guest" guest
rustsrc="$(rustc --print sysroot)/lib/rustlib/src/rust/library"
if [[ $n == 1 ]]; then
    # Also retain the previous individual-submission variants for archived runs.
    UKV_GROUP=0 UKV_BENCH=0 "$src/program.sh" "$rustsrc"
    cp obj/lookup.bpf.o obj/fixture.bpf.o
    UKV_GROUP=0 UKV_BENCH=1 "$src/program.sh" "$rustsrc"
    cp obj/lookup.bpf.o obj/wide.bpf.o
fi
UKV_GROUP=1 UKV_BENCH=1 "$src/program.sh" "$rustsrc"
cp obj/* "$out/obj/"
