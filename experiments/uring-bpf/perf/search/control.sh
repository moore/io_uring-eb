#!/usr/bin/env bash
# Restore the byte-at-a-time, unrolled reader in a disposable source tree.
# The intermediate "words" control only undoes the cursor and key changes.
set -euo pipefail
here=$(cd "$(dirname "$0")" && pwd)
project=$(cd "$1" && pwd)
[[ "$project" != "$(cd "$here/../../../.." && pwd)" ]] || exit 2
patch --batch --fuzz=0 -s -d "$project" -p1 < "$here/before-cursor.patch"
case ${2:-unrolled} in
    words) exit ;;
    bytes|unrolled) patch --batch --fuzz=0 -s -d "$project" -p1 < "$here/before-words.patch" ;;
    *) exit 2 ;;
esac
if [[ ${2:-unrolled} == unrolled ]]; then
    sed -i '1a #define UKV_SINGLE_STEP' "$project/experiments/uring-bpf/loop.bpf.c"
fi
