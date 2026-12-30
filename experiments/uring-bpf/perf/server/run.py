#!/usr/bin/env python3
"""Matched end-to-end trials of the two shipped binaries and Redis under KVM."""
import argparse
import itertools
import json
import os
from pathlib import Path
import random
import sys

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent))
import kvm

OUT = kvm.WORK / "integrated"
SERVERS = [("ebpf", 1), ("rust", 1), ("ebpf", 8), ("rust", 8), ("redis", 0), ("hash", 0)]
SOCKETS = [1, 8, 32, 128, 1024, 4000]
RATES = [50000, 150000, 700000]
SAT = 700000
DEPTHS = (1, 8)
REPEATS = {"main": 6, "before": 8, "stage": 6, "smt": 8, "miss": 6, "idle": 6,
           "payload": 8, "window": 6, "single": 8, "triple": 8, "long": 6}


def duration(suite):
    return 6000 if suite == "long" else 1200


def blocks(suite):
    if suite == "smoke":
        yield 128, SAT, 20, SERVERS + [("old-ebpf", 1), ("old-rust", 1)]
        yield 4000, 50000, 20, [("ebpf", 8), ("redis", 0)]
        yield 1, SAT, 20, [("rust", 8), ("ebpf", 1)]
        yield 128, SAT, 1, [("ebpf", 8)]
    elif suite == "main":
        for c, rate in itertools.product(SOCKETS, RATES):
            yield c, rate, 20, SERVERS
    elif suite == "long":
        for c in (128, 4000):
            yield c, SAT, 20, SERVERS
    elif suite == "miss":
        for c in (128, 4000):
            yield c, SAT, 1, SERVERS
    elif suite in ("single", "triple"):
        for c in (128, 4000):
            yield c, SAT, 20, [("ebpf", 1, v) for v in ("auto", "rx", "query", "tx")]
    elif suite == "window":
        for c, live in itertools.product((1, 8), (1, 16, 64)):
            yield c, SAT, 20, [(m, t, "auto", 4096, live) for m, t in SERVERS]
    elif suite == "payload":
        for c, t in itertools.product((128, 4000), DEPTHS):
            yield c, SAT, 20, [("ebpf", t, "auto", size) for size in (0, 4096)]
    elif suite == "before":
        for c, t in itertools.product((8, 128, 4000), DEPTHS):
            yield c, SAT, 20, [(mode, t) for mode in ("ebpf", "old-ebpf", "rust", "old-rust")]
    elif suite in ("stage", "pilot", "smt", "idle"):
        variants = {
            "pilot": ["auto", "park", "lab", "wide", "one", "two", "query", "spare", "rx", "tx"],
            "stage": ["auto", "two", "one", "lab", "park", "wide"],
            "smt": ["spare", "rx", "query", "tx"],
            "idle": ["lab", "park"],
        }[suite]
        for c, t in itertools.product((128,) if suite == "pilot" else (128, 4000), DEPTHS):
            yield c, 50000 if suite == "idle" else SAT, 20, [("ebpf", t, v) for v in variants]
    else:
        raise ValueError(suite)


def matrix(suite, repeats, ms):
    result = []
    for rep in range(repeats):
        groups = list(blocks(suite))
        random.Random(9359 + rep).shuffle(groups)
        for c, rate, miss, arms in groups:
            # Williams design for even-sized blocks. Each arm gets every
            # position and each ordered predecessor once per full cycle.
            n = len(arms)
            order = [(rep + (i+1)//2 * (1 if i % 2 else -1)) % n for i in range(n)]
            for index in order:
                mode, t, *extra = arms[index]
                variant = extra[0] if extra else "auto"
                size = extra[1] if len(extra) > 1 else 4096
                result.append(dict(name=f"{suite}-c{c}-r{rate}-t{t}", mode=mode,
                                   variant=variant, connections=c, records=4096, bytes=size,
                                   tables=t, rate=rate, miss=miss, ms=ms, seed=42+rep))
                if suite == "window":
                    result[-1]["live"] = extra[2]
    return result


def package(run, cases):
    (run/"plan.json").write_text(json.dumps(cases, indent=2) + "\n")
    names = ["init", "uring-kv", "uring-ebpf", "uring-kv-test", "uring-ebpf-test"]
    if any(c["variant"] in ("park", "lab", "wide") for c in cases):
        names.append("ebpf-lab")
    if any(c["mode"].startswith("old-") for c in cases):
        names.append("old-server")
    files = {"/"+name: OUT/name for name in names}
    if cases[0]["name"].startswith(("single-", "triple-")):
        files["/init"] = OUT / "layout-init"
    if "live" in cases[0]:
        files["/init"] = OUT / "window-init"
    if any(c["mode"] == "redis" for c in cases):
        root = kvm.ROOT / "target/redis-bin/extracted/usr"
        files["/redis-server"] = Path(os.environ.get("REDIS_SERVER", root / "bin/redis-server"))
        files["/bench-redis"] = OUT / "bench-redis"
        env = dict(os.environ, LD_LIBRARY_PATH=str(root / "lib/x86_64-linux-gnu"))
    else:
        env = None
    binaries = list(files.values())
    files["/ukv-plan.json"] = run / "plan.json"
    if "/old-server" in files:
        files["/group.bpf.o"] = OUT / "group.bpf.o"
    return kvm.pack(run, files, binaries, env=env)


def progress(idx, record):
    c = record["config"]
    p = [v for v in record["rows"] if v["kind"] == "phase"][1]
    print(f"{idx+1} {c['name']} {c['mode']} {c['variant']} bytes={c['bytes']} "
          f"live={c.get('live', 16)} seed={c['seed']} "
          f"{p['goodput']:,.0f}/s p99={p['answer_p99_us']}us", flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("suites", nargs="+", choices=[*REPEATS, "smoke", "pilot"])
    parser.add_argument("--tag")
    parser.add_argument("--repeats", type=int)
    parser.add_argument("--ms", type=int, help="Override warmup and measurement duration per phase")
    args = parser.parse_args()
    if ((args.ms is not None and (args.ms < 500 or args.ms % 100 or args.ms > 60000))
            or (args.repeats is not None and args.repeats < 1)):
        parser.error("Use 500–60000 ms in 100 ms bins and positive repetitions")
    if args.tag and (len(args.suites) != 1 or Path(args.tag).name != args.tag or args.tag in (".", "..")):
        parser.error("--tag requires a single suite and a new directory name")
    for suite in args.suites:
        repeats = args.repeats or REPEATS.get(suite, 1)
        dest = OUT / (args.tag or suite)
        ms = args.ms or duration(suite)
        cases = matrix(suite, repeats, ms)
        if max(c["rate"] for c in cases) * 2 * ms > 10_000_000 * 1000:
            parser.error("Workload exceeds the client's 10 million attempts per trial")
        dest.mkdir()
        print(f"{suite} {len(cases)} trials, {repeats} repetitions, {ms} ms/phase", flush=True)
        files = package(dest, cases)
        kernel = Path(os.environ.get("UKV_KVM_KERNEL", kvm.KERNEL))
        kvm.run_guest(dest, cases, kernel, files, progress=progress)


if __name__ == "__main__":
    main()
