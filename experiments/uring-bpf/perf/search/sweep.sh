#!/usr/bin/env bash
# The optional full series. For a quick iteration use build.sh and run.py.
set -euo pipefail
here=$(cd "$(dirname "$0")" && pwd)
root=$(cd "$here/../../../.." && pwd)
work="$root/target/bpf-lab/perf/search"
tag=${1:-"sweep-$(date +%Y%m%d-%H%M%S)"}
[[ $tag =~ ^[a-zA-Z0-9_-]+$ ]] || { echo "Choose a short name without slashes." >&2; exit 2; }
out="$work/$tag-report"
mkdir -p "$work"
mkdir "$out"
"$here/build.sh" --all --check-kvm | tee "$out/verification.txt"
runs=()
measure() {
    runs+=("$work/$tag-$1")
    local name=$tag-$1
    shift
    python3 -B "$here/run.py" "$name" "$@"
}
measure main --paths rust-file base-file tuned-file rust-file-ring base-file-ring tuned-file-ring --widths 1 2 4 8 16 --count 40960 --reps 6
measure register --paths rust tuned rust-file tuned-file rust-buf tuned-buf rust-both tuned-both --count 32768 --reps 8
measure parts --paths base words drain grouped single wave tuned limit32 --count 32768 --reps 8
measure probes --paths rust-file-ring base-file-ring tuned-file-ring --probes --widths 16 --count 40960 --reps 6
measure misses --paths rust-file-ring tuned-file-ring --misses 1 --count 32768 --reps 6
measure repeat --paths tuned-file-ring rust-file-ring tuned-file rust-file --count 65536 --reps 8
python3 -B "$here/results.py" --archive "$out" "${runs[@]}"
python3 -B "$here/charts.py" "$out"
echo "Offline report at $out/index.html"
