#!/usr/bin/env python3
"""Run a paired combined-demand comparison on pinned KVM, without a host disk or NIC."""
import argparse
import itertools
import json
import os
from pathlib import Path
import random
import sys

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parents[1] / "uring-bpf/perf"))
import kvm

WORK = kvm.ROOT / "target/demand-comparison"
BIN = WORK / "bin"
ARMS = ("rust", "ebpf", "redis")
RATES = (20000, 50000, 100000, 150000, 200000)
# Repeat 200k in the higher-load boot to measure run-to-run variation.
HIGH_RATES = (200000, 300000, 400000, 500000, 700000)
READERS = ("buffered", "buffered-directory", "locked", "locked-directory", "ebpf")


def matrix(smoke=False, *, rates=RATES):
    # Two complete sets of the six possible service orders, independently
    # shuffled at each rate. Keep the three trials of a schedule adjacent.
    cases = []
    if smoke:
        rates = (200000,)
    orders = {r: list(itertools.permutations(ARMS)) * 2 for r in rates}
    for rate in rates:
        random.Random(rate + 732).shuffle(orders[rate])
    for rep in range(1 if smoke else 12):
        seed = 61999 if smoke else 60100 + rep
        for rate in random.Random(seed).sample(rates, len(rates)):
            for mode in orders[rate][rep]:
                cases.append(dict(name=f"combined-{rate}", mode=mode, variant="auto",
                                  connections=128, records=65536, bytes=4096,
                                  tables=0 if mode == "redis" else 8, rate=rate, miss=20,
                                  ms=1000 if smoke else 2000, seed=seed))
    return cases


def controls():
    # Five arms. Cyclic rotations of one Williams order and its reverse
    # give each arm each position twice and balance predecessor effects.
    cases = []
    for rep in range(10):
        order = [0, 1, -1, 2, -2]
        if rep % 2:
            order.reverse()
        for pos in order:
            name = READERS[(pos + rep // 2) % len(READERS)]
            mode = "ebpf" if name == "ebpf" else "rust"
            cases.append(dict(name=name, mode=mode, variant="auto", connections=128, records=65536,
                              bytes=4096, tables=8, rate=200000, miss=20, ms=2000, seed=60100 + rep))
    return cases


def workloads():
    # Match the historical paced seeds and the first five arrival seeds.
    # Each workload appears in each position once across the five groups.
    arms = (("original", 700000), ("paced", 700000), ("paced", 200000),
            ("poisson", 200000), ("combined", 200000))
    cases = []
    for rep in range(5):
        for pos in (0, 1, -1, 2, -2):
            name, rate = arms[(pos + rep) % len(arms)]
            seed = (60100 if name in ("poisson", "combined") else 59100) + rep
            cases.append(dict(name=name, mode="rust", variant="auto", connections=128, bytes=4096,
                              records=65536, tables=8, rate=rate, miss=20, ms=2000, seed=seed))
    return cases


def package(run, cases):
    (run / "plan.json").write_text(json.dumps(cases, indent=2) + "\n")
    redis = kvm.ROOT / "target/redis-bin/extracted/usr"
    names = ("init", "uring-kv", "uring-ebpf", "uring-kv-test", "uring-ebpf-test")
    files = {"/" + name: BIN / name for name in names}
    fs_mib = 768  # Two fixtures with 256 MiB of values each in the three-way tests.
    if any(c["mode"] == "redis" for c in cases):
        files["/redis-server"] = redis / "bin/redis-server"
        files["/bench-redis"] = BIN / "bench-redis"
    elif any(c["name"] == "original" for c in cases):
        fs_mib = 512
        files["/init"] = BIN / "workloads-init"
        files["/original"] = kvm.ROOT / "target/read-path/base/uring-kv"
    else:
        files["/init"] = BIN / "controls-init"
    binaries = list(files.values())
    files["/ukv-plan.json"] = run / "plan.json"
    env = dict(os.environ, LD_LIBRARY_PATH=str(redis / "lib/x86_64-linux-gnu"))
    return kvm.pack(run, files, binaries, env=env, fs_mib=fs_mib)


def progress(idx, record):
    c = record["config"]
    p = [v for v in record["rows"] if v["kind"] == "phase"][1]
    detail = ""
    if "timely_offered_pct" in p:
        detail = (f" {p['timely_offered_pct']:.2f}% timely "
                  f"generator_late={100*p['generator_late']/p['offered']:.2f}%")
    print(f"{idx+1} {c['name']} {c['mode']} load={c['rate']} seed={c['seed']} "
          f"{p['goodput']:,.0f}/s p99={p['answer_p99_us']}us{detail}", flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("tag", help="Fresh directory name under target/demand-comparison")
    suite = parser.add_mutually_exclusive_group()
    suite.add_argument("--smoke", action="store_true", help="One shorter three-way test")
    suite.add_argument("--controls", action="store_true", help="Separate the page directory and index access")
    suite.add_argument("--high", action="store_true", help="Compare 200k to 700k/s of combined demand")
    suite.add_argument("--million", action="store_true", help="Run 1M/s with a 500k/s background")
    suite.add_argument("--workloads", action="store_true", help="Replay the original paced and new demand clients")
    args = parser.parse_args()
    if Path(args.tag).name != args.tag or args.tag in ("", ".", ".."):
        parser.error("Expected one directory name")
    run = WORK / args.tag
    run.mkdir()
    if args.controls:
        cases = controls()
    elif args.workloads:
        cases = workloads()
    elif args.million:
        cases = matrix(rates=(1000000,))
    else:
        cases = matrix(args.smoke, rates=HIGH_RATES if args.high else RATES)
    files = package(run, cases)
    print(f"Starting {len(cases)} trials in {run}", flush=True)
    kvm.run_guest(run, cases, kvm.KERNEL, files, progress=progress)


if __name__ == "__main__":
    main()
