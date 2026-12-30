#!/usr/bin/env python3
"""Run a checked, fixed sequence through the guest lookup paths."""
import argparse
from itertools import permutations
from pathlib import Path
import re
import sys

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import kvm


def matrix(scopes, widths, reps, count, misses, probes=False, compare=False):
    orders = list(permutations(("rust", "checkpoint" if compare else "cursor", "group")))
    if probes:
        # Same first index page, same candidate length, 1/3/6/8/10 entry probes.
        configs = [(scope, 1, w, 0, key) for scope in scopes for w in widths
                   for key in (0, 127, 16, 4, 1)]
    else:
        configs = [(scope, t, w, m, None) for scope in scopes for t in (1, 8)
                   for w in widths for m in misses]
    for i in range(reps):
        for scope, tables, width, miss, key in configs[::1 if i % 2 == 0 else -1]:
            for mode in orders[i % len(orders)]:
                yield dict(scope=scope, tables=tables, width=width, count=count, mode=mode,
                           seed=42+i, miss=miss, key=key)


def show(i, row):
    c, v = row["config"], row["lookup"]
    n = v["verified"]
    counts = {k: round((b["count"] - v["before"][k]["count"]) / n, 2)
              for k, b in (v["after"] or {}).items()}
    print(f'{i+1} {c["scope"]} t{c["tables"]} w{c["width"]} {c["mode"]} '
          f'{n} verified {counts}', flush=True)


def main():
    cli = argparse.ArgumentParser()
    cli.add_argument("name")
    cli.add_argument("--scopes", nargs="+", choices=["cpu", "task", "off"], default=["cpu"])
    cli.add_argument("--widths", nargs="+", type=int, choices=(1, 2, 4, 8, 16), default=[1, 16])
    cli.add_argument("--misses", nargs="+", type=int, choices=(1, 20), default=[20])
    program = cli.add_mutually_exclusive_group()
    program.add_argument("--steps", type=int, choices=range(1, 11),
                         help="use the previous eBPF loop, built with steps.sh")
    program.add_argument("--compare", action="store_true",
                         help="interleave Rust, the previous grouped search and the current one")
    program.add_argument("--unroll", choices=["flat"], help="use the earlier unrolling prototype")
    cli.add_argument("--probes", action="store_true", help="vary comparisons on a single index page")
    cli.add_argument("--reps", type=int, default=6)
    cli.add_argument("--count", type=int, default=40960)
    args = cli.parse_args()
    if (not re.fullmatch("[a-zA-Z0-9_-]+", args.name) or args.reps < 1
            or args.count < 4096 or args.count % 16):
        cli.error("use a new run name, a positive repeat count and a multiple of 16 >=4096")
    cases = list(matrix(args.scopes, args.widths, args.reps, args.count, args.misses,
                        args.probes, args.compare))
    out = kvm.WORK / args.name
    out.mkdir()
    obj = None
    if args.steps:
        obj = kvm.WORK / f"cores/steps-{args.steps}/obj/lookup.bpf.o"
    elif args.unroll:
        obj = kvm.WORK / f"cores/unroll/{args.unroll}/lookup.bpf.o"
    for c in cases:
        c["steps"] = 1
        if c["mode"] == "group":
            if args.steps:
                c["steps"] = args.steps
            else:
                c.update(steps=10, unroll=args.unroll or "default")
    files = kvm.prepare(out, cases, "ext4", kvm.WORK / "cores/work", obj)
    kvm.run_guest(out, cases, kvm.KERNEL, files, progress=show)


if __name__ == "__main__":
    main()
