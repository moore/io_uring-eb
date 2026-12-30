#!/usr/bin/env python3
"""Run paired search-only trials in one private KVM guest."""
import argparse
from itertools import product
import json
import os
from pathlib import Path
import re
import sys
from datetime import datetime

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import kvm
from results import PATHS, calibration, path, save

WORK = kvm.WORK / "search"


def matrix(names, widths, tables, scopes, reps, count, probes, misses):
    if probes:
        configs = [(s, 1, w, k, 0) for s, w, k in product(scopes, widths, (0, 127, 16, 4, 1))]
    else:
        configs = [(s, t, w, None, m) for s, t, w, m in product(scopes, tables, widths, misses)]
    # For an even number of drivers, each occupies every position and
    # follows every other driver once per full rotation (Williams design).
    n = len(names)
    positions = [(i + 1) // 2 if i % 2 else -(i // 2) for i in range(n)]
    for rep in range(reps):
        order = [names[(k + rep) % n] for k in positions]
        if rep // n % 2:
            order.reverse()
        for scope, t, w, key, m in configs[::1 if rep % 2 == 0 else -1]:
            for name in order:
                yield dict(**path(name), scope=scope, tables=t, width=w, key=key, miss=m,
                           seed=42 + rep, count=count)


def show(i, row):
    c, r = row["config"], row["lookup"]
    n = r["verified"]
    pmu = " ".join(f'{(v["count"] - r["before"][k]["count"]) / n:.0f} {k}'
                   for k, v in (r["after"] or {}).items() if k in ("instructions", "cycles"))
    print(f'{i+1:4}  t{c["tables"]} w{c["width"]:<2} {c["variant"]:<16} {c["scope"]:<4} '
          f'{r["elapsed_ns"]/n:>6.0f} ns/lookup  {r["stats"]["callbacks"]/n:.2f} callbacks  {pmu}',
          flush=True)


def main():
    cli = argparse.ArgumentParser(description=__doc__,
                                  formatter_class=argparse.ArgumentDefaultsHelpFormatter)
    cli.add_argument("name", nargs="?", default=datetime.now().strftime("run-%Y%m%d-%H%M%S"),
                     help="fresh name under target/bpf-lab/perf/search, defaults to a timestamp")
    cli.add_argument("--verbose", action="store_true", help="print individual trials")
    cli.add_argument("--kernel", type=Path, default=os.environ.get("UKV_KVM_KERNEL", kvm.KERNEL),
                     help="path to the compatible guest kernel image")
    cli.add_argument("--paths", nargs="+", choices=PATHS, metavar="PATH",
                     default=["rust-file", "tuned-file"],
                     help="rust or tuned with optional -file, -buf, -both, -file-ring. "
                          "See README for eBPF controls")
    cli.add_argument("--widths", nargs="+", type=int, choices=(1, 2, 4, 8, 16),
                     default=[1, 16], help="independent lookups per batch")
    cli.add_argument("--tables", nargs="+", type=int, choices=(1, 8), default=[1, 8],
                     help="tables per snapshot")
    cli.add_argument("--misses", nargs="+", type=int, choices=(1, 20), default=[20],
                     help="make every Nth lookup a miss (1 for all misses, 20 for 5%%)")
    cli.add_argument("--scopes", nargs="+", choices=["task", "off"], default=["task", "off"],
                     help="task for hardware counters, off for elapsed time")
    cli.add_argument("--reps", type=int, default=2, help="matched repetitions")
    cli.add_argument("--count", type=int, default=8192, help="measured lookups per trial")
    cli.add_argument("--probes", action="store_true",
                     help="fixed keys with two reads, overrides --tables and --misses")
    args = cli.parse_args()
    if (not re.fullmatch(r"[a-zA-Z0-9_-]+", args.name) or args.reps < 1 or args.count < 4096
            or args.count % max(args.widths) or any(len(set(x)) != len(x) for x in
                                     (args.paths, args.widths, args.tables, args.scopes, args.misses))):
        cli.error("use distinct options, positive repeats and a count >= 4096 divisible by every width")
    if not args.kernel.is_file():
        cli.error(f"missing guest kernel {args.kernel}, set --kernel")
    cases = list(matrix(args.paths, args.widths, args.tables, args.scopes, args.reps,
                        args.count, args.probes, args.misses))
    folder = WORK / args.name
    if folder.exists():
        cli.error(f"{folder} exists, use a fresh name")
    files = {"/init": WORK / "init", "/ukv-plan.json": folder / "plan.json"}
    for name in args.paths:
        prog = path(name)["program"]
        if prog:
            files[f"/{prog}.bpf.o"] = WORK / "programs" / f"{prog}.o"
    for f in files.values():
        if f.name != "plan.json" and not f.is_file():
            cli.error(f"missing {f}, run build.sh --all")
    folder.mkdir()
    (folder / "plan.json").write_text(json.dumps(cases, indent=2))
    packaged = kvm.pack(folder, files, [files["/init"]])
    print(f"Running {len(cases)} trials in {folder.name}", flush=True)

    def observe(i, record):
        # Check the calibration on the first serial frame so a bad PMU
        # control stops a long run immediately. Replay checks it again.
        if i == 0 and "task" in args.scopes:
            calibration(folder.name, record["pmu_control"])
        if args.verbose:
            show(i, record)

    kvm.run_guest(folder, cases, args.kernel.resolve(), packaged, progress=observe)
    summary = save(folder, [folder])
    print("Tables Width Miss/N Key   Driver           ns/lookup  cycles  instructions  L2 misses")

    def fmt(value, width, precision=0):
        return f"{value:{width}.{precision}f}" if value is not None else "-".rjust(width)

    for v in summary:
        print(f'{v["tables"]:6} {v["width"]:5} {v["miss"]:6} {fmt(v["key"], 3)}   '
              f'{v["variant"]:<16} {fmt(v["ns"], 9)} {fmt(v["cycles"], 7)} '
              f'{fmt(v["instructions"], 13)} {fmt(v["l2_misses"], 10, 1)}')


if __name__ == "__main__":
    main()
