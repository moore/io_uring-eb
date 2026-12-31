"""Paired native TCP trials of the Rust LSM index readers and Redis."""
import argparse
import gzip
import hashlib
import json
import os
from pathlib import Path
import random
import subprocess
import sys
import time

ROOT = Path(__file__).resolve().parents[2]
WORK = ROOT / "target/read-path"
# Reuse the earlier local-only Redis launcher, response verifier and /proc sampler.
sys.path[:0] = [str(ROOT / "scripts"), str(ROOT / "experiments/mmap-7cddb366/measurements.zip")]
import tune
from redis_case import csv, pin, redis, redis_binary
from run import snap

SERVER = [0, 2, 4, 6, 8]
CLIENT = [10, 12, 14, 11, 13, 15]
DATA = WORK / "fixtures"
MAP = csv(SERVER)
now = time.monotonic_ns


def sha(path):
    with Path(path).open("rb") as src:
        return hashlib.file_digest(src, "sha256").hexdigest()


def fixture(binary, n, tables):
    dest = DATA / f"n{n}-t{tables}"
    dest.parent.mkdir(parents=True, exist_ok=True)
    if not dest.exists():
        args = [binary, "lsm-build" if tables else "build", dest, "--records", str(n), "--bytes", "4096"]
        if tables:
            args += ["--tables", str(tables)]
        subprocess.run(args, check=True, stdout=subprocess.DEVNULL)
    assert not dest.is_symlink() and dest.resolve().parent == DATA.resolve()
    return dest


def warm(path):
    with (path if path.is_file() else path / "records.bin").open("rb") as f:
        while f.read(1 << 20):
            pass


def status(pid, path=None):
    keep = {"VmRSS", "VmLck", "VmPTE"}
    fields = Path(f"/proc/{pid}/status").read_text().splitlines()
    values = {r.split(":")[0]: int(r.split()[1]) * 1024 for r in fields if r.split(":")[0] in keep}
    if path is not None:
        # One external snapshot just after the second CPU sample.
        # Do not equate eligibility, VmRSS, or the file cache with this RSS.
        name = str(path.resolve())
        mapped = False
        values.update(IndexRss=0, IndexSize=0)
        for line in Path(f"/proc/{pid}/smaps").read_text().splitlines():
            parts = line.split(maxsplit=5)
            if "-" in parts[0]:
                mapped = len(parts) == 6 and parts[-1] == name
            elif mapped and parts[0] in ("Size:", "Rss:"):
                values["Index"+parts[0][:-1]] += int(parts[1]) * 1024
    return values


def verify(d):
    cfg, c, phases, s = d["config"], d["client"], d["phases"], d["server"]
    n, k, g, size, miss, _, rates = cfg["case"]
    assert len(phases) == 2 and [p["load"] for p in phases] == rates
    assert c["deadline_us"] == 2000 and c["timing"] == "submission_to_reply"
    assert c["max_live_total"] is None and c["virtual_clients"] == len(c["sent_per_stream"]) == n
    assert c["peak_live_per_stream"] <= 16 and c["largest_write_gets"] <= 16
    assert min(c["sent_per_stream"]) > 0
    sent = sum(p["sent"] for p in phases)
    assert sum(c["sent_per_generator"]) == sum(c["sent_per_stream"]) == sent
    assert sent == c["verified_hits"] + c["verified_misses"] + c["unanswered"]
    assert c["unanswered"] == sum(p["unanswered"] for p in phases)
    for i, p in enumerate(phases):
        assert p["ms"] == cfg["ms"] and p["phase"] == i
        assert p["sent"] == p["hits"] + p["misses"] + p["timeouts"]
        assert p["timeouts"] == p["late"] + p["unanswered"]
    tune.check_samples(phases, d["samples"], cfg["ms"], size)
    a, b = d["cpu"]
    assert [t["tid"] for t in a["server"]] == [t["tid"] for t in b["server"]]
    assert d["client_affinity"] == [[v] for v in CLIENT]
    assert d["runtime_read_bytes"] >= 0
    if cfg["name"] == "redis":
        assert s["version"] == "8.0.5" and s["received"] == sent == s["hits"] + s["misses"]
        assert c["unanswered"] == 0 and s["hits"] == c["verified_hits"] and s["misses"] == c["verified_misses"]
        assert s["connections"] == n and not any(s[a] for a in ["errors", "evictions", "rejected_connections"])
        assert len(d["server_affinity"]) == s["threads"] == k
        assert d["server_affinity"] == [[2], [0], [4], [6], [8]]
        assert s["io_threads_active"] == "1" and s["operations"]["io_threaded_writes_processed"] > 0
        return
    tune.validate(d)
    if cfg["name"].endswith("-parked"):
        for idle in (s["receiver_idle"],s["query_idle"],*s["writer_idle"]):
            assert idle["polls"] == idle["cap"] == 0
    meta = d["hello"].get("index")
    if cfg["lsm_tables"]:
        mode = cfg["lsm_index"]
        pages = (cfg["records"] // 8 * 16 + 32 + 4095) // 4096
        locked = {"first": 8, "locked": pages * 8}.get(mode, 0) * 4096
        if cfg["name"] != "checkpoint":
            assert meta["mode"] == mode and meta["locked_bytes"] == locked
            assert bool(meta.get("fence_bytes", 0)) == cfg.get("lsm_fences", False)
            if "IndexSize" in d["memory"]:
                assert d["memory"]["IndexSize"] == meta["mapped_bytes"]
                assert locked <= d["memory"]["IndexRss"] <= meta["mapped_bytes"]
        if mode in ("advisory", "forget"):
            counts = s["stats"]
            assert counts["peak_eligible"] <= meta["eligible_limit"] == min(cfg["budget_pages"], pages*8)
            assert counts["population_errors"] == counts["discard_errors"] == 0
        assert d["memory"]["VmLck"] == locked


def trial(binary, client, resp, case, previous=None):
    name, records, n, seed, ms, rate, *profile = case
    pattern = profile[0] if profile else "uniform"
    reader = name.removesuffix("-parked")
    fixed = ["--receive-polls","0","--query-spins","0","--writer-spins","0"] if name != reader else []
    red = name == "redis"
    tables = 0 if reader in ("redis", "hash") else 8
    fenced = reader.endswith("+fences")
    base = reader.removesuffix("+fences")
    mode = base.split("-")[0] if tables and name != "checkpoint" else "buffered"
    if mode == "random":
        if previous is None:
            raise ValueError("random comparison needs --previous")
        binary = previous
        mode = "advisory"
    options = ["--lsm-index", mode, *tune.buffered_record_args(binary)] if tables and name != "checkpoint" else []
    service = WORK / "base/uring-kv" if name == "checkpoint" else binary
    bench = resp if red else client
    path = fixture(binary, records, tables)
    cfg = dict(name=name, case=[n, 5, 6, 4096, 20, 700, [rate, rate]], seed=seed, ms=ms,
               options=fixed, common=options, cpus=[SERVER, CLIENT], records=records, lsm_tables=tables,
               lsm_index=mode, bin_sha=sha(redis_binary(os.environ.get("REDIS_SERVER"))[0] if red else service),
               client_sha=sha(bench), kernel=os.uname().release, pattern=pattern, lsm_fences=fenced)
    if mode in ("advisory", "forget"):
        cfg["budget_pages"] = int(base.split("-")[1])
        options.extend(["--index-pages", str(cfg["budget_pages"])])
    if fenced:
        options.append("--lsm-fences")

    def run(addr, proc, threads):
        def affinity(ts):
            return [sorted(os.sched_getaffinity(int(t.name))) for t in ts]
        start = tune.read_bytes(proc.pid)
        server_affinity = affinity(threads)
        args = [bench, "bench", "--addr", addr, "--connections", str(n), "--generators", "6",
                "--rates", f"{rate},{rate}", "--phase-ms", str(ms), "--sample-ms", "100",
                "--miss-every", "20", "--seed", str(seed), "--bytes", "4096", "--records", str(records),
                "--batch-size", "16"]
        if profile:
            args.extend(["--pattern", pattern])
        with tune.run(CLIENT, args) as user:
            gens = tune.ready(user, len(CLIENT) + 1)[1:]
            epoch = now()
            pin(gens, CLIENT)
            client_affinity = affinity(gens)
            first = snap(threads, gens, proc.pid, epoch + (ms + 100) * 10**6)
            second = snap(threads, gens, proc.pid, epoch + (2 * ms - 100) * 10**6)
            memory = status(proc.pid, path)
            raw, _ = user.communicate(timeout=30)
            assert user.returncode == 0
        c, *rows = map(json.loads, raw.splitlines())
        return dict(config=cfg, client=c, phases=[v for v in rows if v["kind"] == "phase"],
                    samples=[v for v in rows if v["kind"] == "sample"], cpu=[first, second],
                    server_affinity=server_affinity, client_affinity=client_affinity,
                    runtime_read_bytes=second["read_bytes"] - start, memory=memory)

    if red:
        d, srv = redis(len(SERVER), n, run, SERVER, path, records)
    else:
        warm(path)
        cfg["cpu_map"] = MAP
        args = [service, "serve", path, "--addr", "127.0.0.1:0", "--clients", str(n),
                "--cpu-map", MAP, *options, *fixed]
        with tune.run(SERVER, args) as proc:
            hello = json.loads(proc.stdout.readline())
            d = run(hello["listen"], proc, tune.ready(proc, len(SERVER), server=True))
            d["hello"] = hello
            srv = json.loads(proc.communicate(timeout=20)[0])
            assert proc.returncode == 0
    d["server"] = srv
    return d


def schedule(args):
    for i in range(args.reps):
        seed = args.seed + i
        rng = random.Random(seed)
        blocks = [(records, n, rate, pattern) for records in args.records for n in args.connections
                  for rate in ([700000, 20000] if args.matched else [700000])
                  for pattern in args.patterns or [None]]
        rng.shuffle(blocks)
        for records, n, rate, pattern in blocks:
            variants = args.variants.copy()
            rng.shuffle(variants)
            for name in variants:
                case = (name, records, n, seed, args.ms, rate)
                yield case if pattern is None else (*case, pattern)


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("tag")
    p.add_argument("--binary", type=Path, default=ROOT / "target/release/uring-kv")
    p.add_argument("--client", type=Path, default=WORK / "base/uring-kv")
    p.add_argument("--resp", type=Path, default=WORK / "base/bench-redis")
    p.add_argument("--patterns", nargs="+", choices=["uniform","skew","stable","shift"])
    p.add_argument("--previous", type=Path, help="server with unfiltered random replacement")
    p.add_argument("--seed", type=int, default=53000)
    p.add_argument("--reps", type=int, default=6)
    p.add_argument("--ms", type=int, default=2400)
    p.add_argument("--variants", nargs="+", default=["checkpoint", "buffered", "first", "locked", "hash", "redis"])
    p.add_argument("--records", nargs="+", type=int, default=[4096, 65536])
    p.add_argument("--connections", nargs="+", type=int, default=[128])
    p.add_argument("--matched", action="store_true")
    args = p.parse_args()
    if args.patterns:
        if args.records != [65536] or "redis" in args.variants:
            p.error("pattern suite requires --records 65536 and native variants only")
        args.client = WORK / "base/bench-pattern"
    if not __debug__ or not args.tag.isidentifier() or Path.cwd() != ROOT:
        p.error("run from the project root with assertions enabled and a fresh tag")
    out = WORK / args.tag
    out.mkdir(parents=True)
    plan = list(schedule(args))
    (out / "plan.json").write_text(json.dumps(plan, indent=2))
    os.sched_setaffinity(0, {1})
    for i, case in enumerate(plan):
        d = trial(args.binary, args.client, args.resp, case, args.previous)
        with gzip.open(out / f"trial-{i:04d}.json.gz", "wt") as f:
            json.dump(d, f, separators=(",", ":"))
        verify(d)
        phase = d["phases"][1]
        print(f"{i+1}/{len(plan)}", *case, round(phase["goodput"]), round(phase["answer_p99_us"]),
              d["runtime_read_bytes"], flush=True)


if __name__ == "__main__":
    main()
