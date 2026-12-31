"""Native loopback comparison of three Rust record readers with the existing demand generator."""
import argparse
import ctypes
import gzip
import hashlib
import itertools
import json
import lzma
import mmap
import os
from pathlib import Path
import random
import subprocess
import sys
import tempfile
import time

import check
from record_stats import record_counters

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[2]
WORK = ROOT / "target/demand-comparison"
BIN = WORK / "records-bin/native"
sys.path.insert(0, str(ROOT / "scripts"))
import tune

SERVER = [0, 2, 4, 6, 8]
CLIENT = [10, 12, 14, 11, 13, 15]
MAP = ",".join(map(str, SERVER))
ARMS = ("direct", "reuse", "hybrid")
LOADS = [("locked", 200000), ("locked", 700000), ("buffered", 20000), ("buffered", 200000)]
PAGES = 66057
PAGE = 4096


def sha(file):
    with file.open("rb") as src:
        return hashlib.file_digest(src, "sha256").hexdigest()


def fixture(db, binary=BIN):
    # One private, immutable fixture per experiment. Never touch unrelated files.
    subprocess.run([binary, "lsm-build", db, "--tables", "8", "--records", "65536", "--bytes", "4096"],
                   stdout=subprocess.DEVNULL, check=True)
    assert db.stat().st_size == PAGES * PAGE
    with db.open("rb") as f:
        os.fsync(f.fileno())


def machine(db, binary=BIN):
    model = next(s.split(":")[1].strip() for s in Path("/proc/cpuinfo").read_text().splitlines()
                 if s.startswith("model name"))
    device = Path("/sys/dev/block/%d:%d" % (os.major(db.stat().st_dev), os.minor(db.stat().st_dev))).resolve()
    if (device/"partition").exists():
        device = device.parent
    return dict(execution="native", cpu=model, kernel=os.uname().release, binary=sha(binary), fixture=sha(db),
                server_cpus=SERVER, generator_cpus=CLIENT, page_bytes=os.sysconf("SC_PAGE_SIZE"),
                filesystem=subprocess.check_output(["findmnt", "-no", "FSTYPE", "-T", db], text=True).strip(),
                device=device.name, read_ahead_kib=int((device/"queue/read_ahead_kb").read_text()),
                siblings=[Path(f"/sys/devices/system/cpu/cpu{i}/topology/thread_siblings_list").read_text().strip()
                          for i in range(16)])


def warm(db):
    with db.open("rb") as f:
        while f.read(1 << 20):
            pass
        with mmap.mmap(f.fileno(), 0, access=mmap.ACCESS_COPY) as obs:
            bits = (ctypes.c_ubyte * PAGES)()
            addr = ctypes.addressof(ctypes.c_char.from_buffer(obs))
            assert ctypes.CDLL(None).mincore(ctypes.c_void_p(addr), ctypes.c_size_t(len(obs)), bits) == 0
            assert all(b & 1 for b in bits)
    return PAGES


def cases(reps, smoke=False):
    orders = {}
    for index, rate in LOADS:
        groups = list(itertools.permutations(ARMS)) * ((reps+5)//6)
        random.Random(rate + 17).shuffle(groups)
        orders[index, rate] = groups
    for i in range(reps):
        seed = 60100+i
        for index, rate in random.Random(seed).sample(LOADS, len(LOADS)):
            for arm in orders[index, rate][i]:
                name = arm if index == "locked" else "buffered-" + arm
                yield dict(name=name, mode="rust", index=index, reader=arm, connections=128,
                           records=65536, bytes=4096, tables=8, rate=rate, miss=20, seed=seed,
                           ms=250 if smoke else 2000)


def fault_counts(task):
    fields = (task/"stat").read_text().rsplit(")", 1)[1].split()
    return [int(fields[7]), int(fields[9])]


def sample(proc, threads):
    stamp = time.monotonic_ns()
    tasks = []
    for task in threads:
        cpu, = os.sched_getaffinity(int(task.name))
        tasks.append([int(task.name), (task/"comm").read_text().strip(), cpu, tune.schedstat(task)[0]])
    return [stamp, tasks, None, tune.read_bytes(proc.pid), fault_counts(threads[1])]


def trial(db, cfg):
    rate = cfg["rate"]
    options = ["--lsm-index", "locked", "--lsm-fences"] if cfg["index"] == "locked" else []
    args = [BIN, "serve", db, "--addr", "127.0.0.1:0", "--clients", "128",
            "--cpu-map", MAP, "--target-us", "700", "--lsm-records", cfg["reader"], *options]
    with tune.run(SERVER, args) as server:
        hello = json.loads(server.stdout.readline())
        tasks = tune.ready(server, 5, server=True)
        cached = warm(db)
        before = tune.read_bytes(server.pid)
        faults = fault_counts(tasks[1])
        args = [BIN, "bench", "--addr", hello["listen"], "--generators", "6",
                "--connections", "128", "--rates", f"{rate},{rate}", "--records", "65536",
                "--bytes", "4096", "--demand", "combined", "--arrival-seed", str(cfg["seed"]),
                "--seed", "42", "--miss-every", "20", "--deadline-us", "2000",
                "--phase-ms", str(cfg["ms"]), "--sample-ms", "1"]
        with tune.run(CLIENT, args) as client:
            generators = tune.ready(client, 7)[1:]
            for t, cpu in zip(generators, CLIENT, strict=True):
                os.sched_setaffinity(int(t.name), {cpu})
            epoch = time.monotonic()
            cpu = []
            for target in (cfg["ms"]+50, 2*cfg["ms"]-50):
                time.sleep(max(0, epoch+target/1000-time.monotonic()))
                cpu.append(sample(server, tasks + generators))
            raw = client.communicate(timeout=20)[0]
            assert client.returncode == 0
        srv = json.loads(server.communicate(timeout=10)[0])
        assert server.returncode == 0
    records = list(map(json.loads, raw.splitlines()))
    samples = [r for r in records if r["kind"] == "sample"]
    bins = {k: [s[k] for s in samples] for k in ("start_ms", *check.COUNTS, "answer_p99_us", "dispatch_lag_p99_us")}
    rows = [r for r in records if r["kind"] != "sample"] + [dict(kind="bins", **bins)]
    return dict(config=cfg, hello=hello, rows=rows, cpu=cpu, server=srv, initial_pages=cached,
                read_bytes=cpu[-1][3]-before, query_faults=[b-a for a, b in zip(faults, cpu[-1][4])])


def validate(d, cfg, schedule):
    assert d["config"] == cfg and d["initial_pages"] == PAGES
    assert d["read_bytes"] == d["query_faults"][1] == 0
    assert d["server"]["admission"]["target_us"] == 700
    check.verify(d, schedule)
    record_counters(d)


def schedule_of(d):
    return d["rows"][0], {key: d["rows"][3][key] for key in check.DEMAND}


def run(out, reps, smoke):
    plan = list(cases(reps, smoke))
    out.mkdir(parents=True)
    os.sched_setaffinity(0, {1})
    with tempfile.TemporaryDirectory(dir=out) as tmp:
        db = Path(tmp)/"private.lsm"
        fixture(db)
        meta = dict(machine=machine(db), plan=plan, reps=reps, smoke=smoke)
        (out/"meta.json").write_text(json.dumps(meta, indent=2))
        for i, cfg in enumerate(plan):
            trial_data = trial(db, cfg)
            if i % len(ARMS) == 0:
                schedule = schedule_of(trial_data)
            with gzip.open(out/f"trial-{i:04d}.gz", "wt", compresslevel=2) as f:
                json.dump(trial_data, f, separators=(",", ":"))
            validate(trial_data, cfg, schedule)
            first, later = trial_data["rows"][1:3]
            print(f"{i+1}/{len(plan)} {cfg['seed']} {cfg['rate']} {cfg['name']} "
                  f"{first['goodput']:.0f} @ {first['answer_p99_us']:.0f} -> "
                  f"{later['goodput']:.0f} @ {later['answer_p99_us']:.0f} us", flush=True)


def read(source):
    if source.is_dir():
        yield json.loads((source/"meta.json").read_text())
        for p in sorted(source.glob("trial-*.gz")):
            with gzip.open(p, "rt") as f:
                yield json.load(f)
    else:
        with lzma.open(source, "rt") as f:
            yield from map(json.loads, f)


def archive(source, out):
    with lzma.open(out/"measurements.jsonl.xz", "xt", preset=5) as f:
        for row in read(source):
            print(json.dumps(row, separators=(",", ":")), file=f)


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("tag")
    p.add_argument("--reps", type=int, default=12, choices=range(1, 13),
                   help="Use the first N of the 12 archived arrival schedules")
    p.add_argument("--smoke", action="store_true")
    args = p.parse_args()
    if not __debug__ or not args.tag.isidentifier() or args.reps < 1:
        p.error("Use a new tag with assertions enabled and positive repetitions")
    run(WORK/args.tag, 1 if args.smoke else args.reps, args.smoke)
