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
PASSES = {"reuse": ("populate", "direct", "direct"), "hybrid": ("whole", "direct", "direct"),
          "whole": ("whole",) * 3, "direct": ("direct",) * 3}


def cases(hybrid=False):
    # Each rotation balances position and the immediately preceding arm.
    # Eight seeds cover two complete rotations of the four three-pass arms.
    plan = []
    arms = tuple("passes-" + arm for arm in PASSES) if hybrid else ARMS
    offsets = (0, 1, -1, 2) if hybrid else (0, 1, -1, 2, -2, 3, -3, 4)
    for i in range(8):
        b = 62000 + i
        for batch in random.Random(b).sample(BATCHES, len(BATCHES)):
            for offset in offsets:
                name = arms[(i + offset + batch) % len(arms)]
                plan.append(dict(name=name, mode="probe", variant=str(batch), connections=0,
                                 records=65536, bytes=4096, tables=8, rate=0, miss=0, ms=0, seed=b))
    return plan


def launch(tag, hybrid):
    if Path(tag).name != tag or tag in ("", ".", ".."):
        raise ValueError("Expected one fresh directory name")
    output = WORK / tag
    output.mkdir()
    tests = cases(hybrid)
    (output / "plan.json").write_text(json.dumps(tests, indent=2) + "\n")
    files = {"/" + name: BIN / name for name in
             ("uring-kv", "uring-ebpf", "uring-kv-test", "uring-ebpf-test", "probe")}
    files["/init"] = BIN / "probe-init"
    executables = list(files.values())
    files["/ukv-plan.json"] = output / "plan.json"
    digests = kvm.pack(output, files, executables, fs_mib=512)

    def progress(i, d):
        c, p = d["config"], d["probe"]
        if hybrid:
            costs = [round(v["ns"] / p["hits"]) for v in p["sweeps"]]
            print(f"{i+1} {c['name']} × {c['variant']} {costs} ns/hit", flush=True)
            return
        print(f"{i+1} {c['name']} × {c['variant']} {p['ns']/p['hits']:.0f} ns {p['after']}",
              flush=True)
    kvm.run_guest(output, tests, kvm.KERNEL, digests, progress=progress)


def sweeps(i, cfg, p):
    name = cfg["name"].removeprefix("passes-")
    n = p["hits"]
    pages = 270569472 // 4096
    assert n == 65536 and p["initial"] == dict(resident_pages=pages, mapped_pages=0, fully_mapped_records=0)
    elapsed = 0
    for j, (method, s) in enumerate(zip(PASSES[name], p["sweeps"], strict=True), 1):
        assert s["method"] == method and s["ns"] > 0 and s["major"] == 0
        after = s["after"]
        assert after["resident_pages"] == pages
        assert after["fully_mapped_records"] == (0 if method == "whole" else n)
        if method == "whole":
            assert after["mapped_pages"] == 0
        elapsed += s["ns"]
        yield dict(order=i+1, seed=cfg["seed"], batch=int(cfg["variant"]), arm=name,
                   sweep=j, method=method, ns_per_hit=s["ns"]/n, cumulative_ns_per_record=elapsed/n,
                   minor_faults=s["minor"], major_faults=s["major"], **after)


def check(source, out, archive, hybrid):
    records = analyze.raw(source)
    meta = next(records)
    assert meta["args"][:2] == ["-accel", "kvm"] and meta["fs"] == "UKV_FS type=0xef53"
    assert meta["guest_checks"][-1] == "UKV_PERF PASS"
    trials = []
    for i, (cfg, d) in enumerate(zip(cases(hybrid), records, strict=True)):
        assert cfg == d["config"]
        if hybrid:
            trials.extend(sweeps(i, cfg, d["probe"]))
            continue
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
        if hybrid:
            for name in PASSES:
                for j in (1, 2, 3):
                    group = [r for r in trials if (r["batch"], r["arm"], r["sweep"]) == (b, name, j)]
                    assert len(group) == 8
                    summary.append(dict(batch=b, arm=name, sweep=j, runs=len(group),
                                        **{k: median(r[k] for r in group) for k in (
                                            "ns_per_hit", "cumulative_ns_per_record", "minor_faults",
                                            "major_faults", "mapped_pages", "fully_mapped_records")}))
            continue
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
    run = sub.add_parser("run")
    run.add_argument("tag")
    verify = sub.add_parser("check")
    for cmd in (run, verify):
        cmd.add_argument("--hybrid", action="store_true", help="Three sweeps starting with an untouched mapping")
    verify.add_argument("source", type=Path)
    verify.add_argument("out", type=Path)
    verify.add_argument("--archive", action="store_true")
    args = p.parse_args()
    if not __debug__:
        p.error("Python assertions are required")
    if args.command == "run":
        launch(args.tag, args.hybrid)
    else:
        check(args.source, args.out, args.archive, args.hybrid)
