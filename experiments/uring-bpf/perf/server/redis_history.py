#!/usr/bin/env python3
"""Compare the archived Redis guest with the newly packed one on today's host."""
import argparse
import gzip
from hashlib import sha256
import json
from pathlib import Path
from zipfile import ZipFile

import evaluate
import run
from analyze import require, write
from run import kvm, OUT, HERE

ARCHIVE = HERE.parent / "results/measurements.zip"
BOOTS = ("original-a", "current-a", "current-b", "original-b")


def old_package(dest, cases, source, meta):
    # Read the existing newc image in memory. Do not extract or execute any
    # of its files on the host. Verify *all* regular files before changing
    # the plan in place. The new JSON fits in the old entry with padding.
    raw = bytearray(gzip.decompress(source.read_bytes()))
    pos, files = 0, {}
    while True:
        require(raw[pos:pos+6] == b"070701", "not a newc guest image")
        size = int(raw[pos+54:pos+62], 16)
        n = int(raw[pos+94:pos+102], 16)
        name = raw[pos+110:pos+109+n].decode()
        if name == "TRAILER!!!":
            break
        begin = (pos + 110 + n + 3) & ~3
        if size:
            files["/" + name] = sha256(memoryview(raw)[begin:begin+size]).hexdigest()
            if name == "ukv-plan.json":
                region = slice(begin, begin+size)
        pos = (begin + size + 3) & ~3
    require(files == meta["files"], "archived guest differs from original evidence")
    plan = json.dumps(cases, indent=2).encode()
    length = region.stop - region.start
    require(len(plan) <= length, "insufficient guest plan space")
    raw[region] = plan.ljust(length)
    files["/ukv-plan.json"] = sha256(raw[region]).hexdigest()
    (dest/"plan.json").write_bytes(raw[region])
    (dest/"initrd").write_bytes(gzip.compress(raw, compresslevel=1, mtime=0))
    return files


def plan(boot):
    records = []
    with ZipFile(ARCHIVE) as z:
        previous = json.loads(z.read("extra/plan.json"))
    for c in previous:
        if c["mode"] != "redis" or (c["seed"] < 44) != boot.endswith("a"):
            continue
        for ms in ((1000,1200) if c["seed"] % 2 else (1200,1000)):
            case = dict(c, ms=ms)
            if boot.startswith("current"):
                case["variant"] = "auto"
            records.append(case)
    return records


def replay(source):
    with ZipFile(ARCHIVE) as z:
        old = json.loads(z.read("extra/meta.json"))
    require(kvm.digest(kvm.KERNEL) == old["kernel_sha256"], "different guest kernel")
    for boot in BOOTS:
        dest = OUT/boot
        dest.mkdir()
        cases = plan(boot)
        files = (old_package(dest, cases, source, old) if boot.startswith("original")
                 else run.package(dest, cases))
        require(files["/redis-server"] == old["files"]["/redis-server"], "different Redis")
        kvm.run_guest(dest, cases, kvm.KERNEL, files)


def analyze(src, dest):
    rows = []
    with ZipFile(ARCHIVE) as z:
        original = json.loads(z.read("extra/meta.json"))
        for i, case in enumerate(json.loads(z.read("extra/plan.json"))):
            if case["mode"] == "redis":
                d = json.loads(gzip.decompress(z.read(f"extra/trial-{i:03d}.json.gz")))
                require(case == d["config"], "original plan")
                d["config"]["variant"] = "auto"
                rows.append(evaluate.reconcile("archived", i, d))
    for boot in BOOTS:
        meta = json.loads(src.read(boot+"/meta.json"))
        log = src.read(boot+"/console.log")
        cases = json.loads(src.read(boot+"/plan.json"))
        require(cases == plan(boot) and b"UKV_PERF PASS" in log, "unexpected Redis rerun")
        require(meta["kernel_sha256"] == original["kernel_sha256"] and
                meta["files"]["/redis-server"] == original["files"]["/redis-server"] and
                len(meta["vcpus"]) == 16 and "kvm" in meta["args"], "different reference")
        if boot.startswith("original"):
            for k, v in original["files"].items():
                if k != "/ukv-plan.json":
                    require(v == meta["files"][k], f"changed file {k}")
        for i, case in enumerate(cases):
            d = json.loads(gzip.decompress(src.read(f"{boot}/trial-{i:03d}.json.gz")))
            require(case == d["config"], "Redis plan")
            d["config"]["variant"] = "auto"
            rows.append(evaluate.reconcile(boot.split("-")[0]+f"-{case['ms']}ms", i, d))
    write(dest/"redis-history.csv", rows)
    for r in evaluate.summary(rows):
        print(r["suite"],r["connections"],round(r["timely_s"]),round(r["answer_p99_us"]),
              f"main {r['redis_main_pct']:.1f}% I/O mean {r['redis_io_sum_pct']/4:.1f}%")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--image", type=Path, default=kvm.WORK/"extra/initrd")
    parser.add_argument("--out", type=Path, default=HERE/"results")
    parser.add_argument("--from-archive", type=Path)
    args = parser.parse_args()
    args.out.mkdir(exist_ok=True, parents=True)
    path = args.from_archive or args.out/"redis-replay.zip"
    if not args.from_archive:
        replay(args.image)
        evaluate.save_evidence(path, BOOTS)
    with ZipFile(path) as z:
        analyze(z, args.out)


if __name__ == "__main__":
    main()
