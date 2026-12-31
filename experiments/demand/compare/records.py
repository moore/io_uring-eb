#!/usr/bin/env python3
"""Compare two buffered reads to one whole-record population on the same traces."""
import argparse
import itertools
import json
import random
from pathlib import Path

from run import WORK, kvm, progress

BIN = WORK / "records-bin"
RATES = (100000, 200000, 700000, 1000000)
MODES = ("read", "populate", "reuse")
DIAGNOSTICS = ("read", "forced", "populate", "inline", "direct")
WHOLE = ("read", "whole", "populate")
HYBRID = ("reuse", "hybrid", "whole")
BUFFERED = ("buffered-reuse", "buffered-hybrid")


def suite_option(parser):
    group = parser.add_mutually_exclusive_group()
    group.add_argument("--dispatch", action="store_const", dest="modes", const=DIAGNOSTICS,
                       help="Isolate worker dispatch in the lab build")
    group.add_argument("--whole", action="store_const", dest="modes", const=WHOLE,
                       help="Compare one buffered read of a known numeric fixture record")
    group.add_argument("--hybrid", action="store_const", dest="modes", const=HYBRID,
                       help="Compare whole-read then mmap against populate then mmap and always reading")
    group.add_argument("--buffered", action="store_const", dest="modes", const=BUFFERED,
                       help="Compare the two reuse strategies with default buffered indexes and no directory")
    parser.set_defaults(modes=MODES)


def cases(trace=False, modes=MODES):
    # Balance both position and immediate predecessor at each load.
    tests = []
    rates = {MODES: RATES, DIAGNOSTICS: (100000, 700000), WHOLE: RATES[:3], HYBRID: RATES,
             BUFFERED: (20000, 50000, 200000)}[modes]
    if trace:
        rates = (200000,) if modes == BUFFERED else (700000,)
    if modes == DIAGNOSTICS:
        orders = [tuple(DIAGNOSTICS[(offset + i) % 5] for i in order)
                  for offset in range(5)
                  for order in ((0, 1, -1, 2, -2), (-2, 2, -1, 1, 0))]
    else:
        orders = list(itertools.permutations(modes))
        orders *= 12 // len(orders)
    order = {rate: orders.copy() for rate in rates}
    for rate in rates:
        random.Random(rate + 607).shuffle(order[rate])
    for i in range(1 if trace else len(orders)):
        seed = 61999 if trace else 60100 + i
        for rate in random.Random(seed).sample(rates, len(rates)):
            for name in order[rate][i]:
                tests.append(dict(name=("trace-" if trace else "") + name, mode="rust",
                                  variant="auto", connections=128, records=65536,
                                  bytes=4096, tables=8, rate=rate, miss=20, ms=2000, seed=seed))
    return tests


def run(tag, trace, modes):
    if Path(tag).name != tag or tag in ("", ".", ".."):
        raise ValueError("Expected one fresh directory name")
    output = WORK / tag
    output.mkdir()
    tests = cases(trace, modes)
    (output / "plan.json").write_text(json.dumps(tests, indent=2) + "\n")
    names = ("uring-kv", "uring-ebpf", "uring-kv-test", "uring-ebpf-test")
    files = {"/" + name: BIN / name for name in names}
    if modes != MODES:
        files["/uring-kv"] = BIN / ("dispatch" if modes == DIAGNOSTICS else "whole")
    files["/init"] = BIN / "records-init"
    executables = list(files.values())
    files["/ukv-plan.json"] = output / "plan.json"
    digests = kvm.pack(output, files, executables, fs_mib=512)
    print(f"Running {len(tests)} trials in {output}", flush=True)
    kvm.run_guest(output, tests, kvm.KERNEL, digests, progress=progress)


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("tag")
    p.add_argument("--trace", action="store_true", help="Count async work in a separate boot")
    suite_option(p)
    args = p.parse_args()
    run(args.tag, args.trace, args.modes)
