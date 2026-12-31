"""Matched cold reads inside KVM. Only a private regular file is exposed to QEMU."""
import argparse
import json
import os
from pathlib import Path
import random
import re
import subprocess as sp
import sys
import tempfile

from bench import ROOT, WORK, fixture
PERF = ROOT / "experiments/uring-bpf/perf"
sys.path.insert(0, str(PERF))
import kvm


def build(run):
    # Reuse the same guest boot, task placement and serial transport as the
    # earlier diskless experiment. The init program refuses to run on the host.
    helper = (PERF / "init.rs").read_text()
    src = Path(__file__).with_suffix(".rs").read_text()
    for fn in ("pin", "setup", "program", "main"):
        src += "\n" + re.search(rf"^fn {fn}\(.*?^\}}", helper, re.M | re.S)[0] + "\n"
    src += helper[helper.index('#[link(name = "z")]'):helper.index('fn run() -> Result<()>')]
    src += re.search(r"^pub fn pattern\(.*?^}", (ROOT / "src/fixture.rs").read_text(), re.M | re.S)[0]
    (run/"init.rs").write_text(src)
    deps = ROOT / "target/release/deps"
    args = []
    for name in ("libc", "anyhow", "serde_json"):
        lib = max(deps.glob(f"lib{name}-*.rlib"), key=os.path.getmtime)
        args.extend(["--extern", f"{name}={lib}"])
    sp.run(["rustc", "--edition=2024", "-O", "-Dwarnings", "-L", f"dependency={deps}",
            *args, run/"init.rs", "-o", run/"init"], check=True)


def plan(args):
    for i in range(args.reps):
        seed = args.seed+i
        rng = random.Random(seed)
        cases = []
        if args.suite in ("burst", "pilot"):
            for width in args.widths:
                for state in ("warm", "cold"):
                    for mode in ("buffered", "ebpf", "fences", "locked"):
                        cases.append(dict(seed=seed, mode=mode, width=width, state=state,
                                          bursts=args.bursts, target=50000))
        if args.suite in ("pair", "pilot"):
            for mode, state in [("buffered", "known"), ("ebpf", "known"),
                                ("advisory", "known"), ("advisory", "stale"),
                                ("advisory", "ready")]:
                cases.append(dict(seed=seed, mode=mode, width=2, state=state, bursts=1, target=700))
        if args.suite == "gap":
            for mode in ("buffered","ebpf"):
                for state in ("gap19","gap500"):
                    cases.append(dict(seed=seed, mode=mode, width=2, state=state, bursts=1, target=700))
        rng.shuffle(cases)
        yield from cases


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("name")
    ap.add_argument("suite", choices=["pilot", "burst", "pair", "gap"])
    ap.add_argument("--reps", type=int, default=1)
    ap.add_argument("--bursts", type=int, default=8)
    ap.add_argument("--widths", type=int, nargs="+", default=[1, 16, 64])
    ap.add_argument("--seed", type=int, default=57100)
    ap.add_argument("--bin-dir", type=Path, default=WORK / "chosen")
    ap.add_argument("--kernel", type=Path, default=kvm.KERNEL)
    ap.add_argument("--prepare-only", action="store_true")
    args = ap.parse_args()
    if (not re.fullmatch("kvm[a-zA-Z0-9_-]+", args.name) or args.reps < 1 or
            not 1 <= args.bursts <= 1024 or not all(1 <= w <= 64 for w in args.widths)):
        ap.error("choose a fresh kvm... name, positive repetitions, 1–1024 bursts and 1–64 clients")
    run = WORK / args.name
    run.mkdir()
    build(run)
    cases = list(plan(args))
    (run/"plan.json").write_text(json.dumps(cases, indent=2))
    files = {"/init": run/"init", "/uring-kv": args.bin_dir.resolve()/"uring-kv",
             "/uring-ebpf": args.bin_dir.resolve()/"uring-ebpf"}
    binaries = list(files.values())
    files["/ukv-plan.json"] = run/"plan.json"
    hashes = kvm.pack(run, files, binaries, fs="virtio")
    db = fixture(files["/uring-kv"], 65536, 8)
    hashes["/tmp/db"] = kvm.digest(db)
    image = run / "snapshot.ext4"
    with image.open("xb") as f:
        f.truncate(384 << 20)
    with tempfile.TemporaryDirectory(dir=run) as folder:
        os.link(db, Path(folder) / "db")
        sp.run(["/usr/sbin/mkfs.ext4", "-q", "-b", "4096", "-m", "0", "-O", "^has_journal",
                "-E", "lazy_itable_init=0,nodiscard", "-d", folder, image], check=True)
    with image.open("rb") as f:
        os.fsync(f.fileno())
    (run/"files.json").write_text(json.dumps(hashes, indent=2))
    if args.prepare_only:
        return

    def progress(i, record):
        c = record["config"]
        rows = record["bursts"]
        print(f"{i+1}/{len(cases)} {c['mode']} {c['state']} w={c['width']} n={len(rows)}"
              f" device={sum(b['sectors'] for b in rows)*512} faults={sum(b['major'] for b in rows)}"
              f" last_us={[round(x/1e3) for x in rows[-1]['ns'][:4]]}", flush=True)

    kvm.run_guest(run, cases, args.kernel, hashes, progress=progress, test_image=True)


if __name__ == "__main__":
    main()
