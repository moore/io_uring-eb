#!/usr/bin/env python3
"""Fixed-work KVM check of record delivery, independent of the TCP generator."""
import argparse
import json
from pathlib import Path
import random
from statistics import median

import analyze
from records import BIN
from run import WORK, kvm

ARMS = ("read", "forced", "whole", "populate", "inline", "direct", "forced-other", "populate-other")
BATCHES = (1, 8, 32)


def cases():
    # Each arm occurs once in each position, with each other arm preceding it once.
    plan = []
    for i in range(8):
        b = 62000 + i
        for batch in random.Random(b).sample(BATCHES, len(BATCHES)):
            for offset in (0, 1, -1, 2, -2, 3, -3, 4):
                name = ARMS[(i + offset + batch) % len(ARMS)]
                plan.append(dict(name=name, mode="probe", variant=str(batch), connections=0,
                                 records=65536, bytes=4096, tables=8, rate=0, miss=0, ms=0, seed=b))
    return plan


def launch(tag):
    if Path(tag).name != tag or tag in ("", ".", ".."):
        raise ValueError("Expected one fresh directory name")
    output = WORK / tag
    output.mkdir()
    tests = cases()
    (output / "plan.json").write_text(json.dumps(tests, indent=2) + "\n")
    files = {"/" + name: BIN / name for name in
             ("uring-kv", "uring-ebpf", "uring-kv-test", "uring-ebpf-test", "probe")}
    files["/init"] = BIN / "probe-init"
    executables = list(files.values())
    files["/ukv-plan.json"] = output / "plan.json"
    digests = kvm.pack(output, files, executables, fs_mib=512)

    def progress(i, d):
        c, p = d["config"], d["probe"]
        print(f"{i+1} {c['name']} × {c['variant']} {p['ns']/p['hits']:.0f} ns {p['after']}",
              flush=True)
    kvm.run_guest(output, tests, kvm.KERNEL, digests, progress=progress)


def check(source, out, archive):
    records = analyze.raw(source)
    meta = next(records)
    assert meta["args"][:2] == ["-accel", "kvm"] and meta["fs"] == "UKV_FS type=0xef53"
    assert meta["guest_checks"][-1] == "UKV_PERF PASS"
    trials = []
    for i, (cfg, d) in enumerate(zip(cases(), records, strict=True)):
        assert cfg == d["config"]
        p, name = d["probe"], cfg["name"]
        n = p["hits"]
        assert n == 65536 and p["ns"] > 0 and not p["major"]
        if name.endswith("-other"):
            assert set(p["before"]) == set(p["after"]) == {4}
        trials.append(dict(order=i+1, seed=cfg["seed"], batch=int(cfg["variant"]), arm=name,
                           ns_per_hit=p["ns"]/n, minor_faults=p["minor"], major_faults=p["major"],
                           voluntary=p["voluntary"], involuntary=p["involuntary"],
                           workers_before=" ".join(map(str, p["before"])),
                           workers_after=" ".join(map(str, p["after"]))))
    summary = []
    for b in BATCHES:
        for name in ARMS:
            group = [r for r in trials if r["arm"] == name and r["batch"] == b]
            values = [r["ns_per_hit"] for r in group]
            assert len(values) == 8
            summary.append(dict(batch=b, arm=name, runs=len(values), ns_per_hit=median(values),
                                min_ns=min(values), max_ns=max(values),
                                voluntary=median(r["voluntary"] for r in group),
                                involuntary=median(r["involuntary"] for r in group)))
    out.mkdir(parents=True)
    analyze.write(out / "trials.csv", trials)
    analyze.write(out / "summary.csv", summary)
    (out / "machine.json").write_text(json.dumps(meta, indent=2) + "\n")
    if archive:
        analyze.archive(source, out / "measurements.jsonl.xz")
    print(f"Verified {len(trials)} trials from {source}")


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    sub = p.add_subparsers(dest="command", required=True)
    sub.add_parser("run").add_argument("tag")
    verify = sub.add_parser("check")
    verify.add_argument("source", type=Path)
    verify.add_argument("out", type=Path)
    verify.add_argument("--archive", action="store_true")
    args = p.parse_args()
    if not __debug__:
        p.error("Python assertions are required")
    if args.command == "run":
        launch(args.tag)
    else:
        check(args.source, args.out, args.archive)
