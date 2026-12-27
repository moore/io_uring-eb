#!/usr/bin/env python3
"""Compare client pacing policies against three private, single-CPU servers."""
import argparse
from dataclasses import asdict, dataclass, replace
from datetime import datetime, timezone
import gzip
import hashlib
import json
import os
from pathlib import Path
import platform
import subprocess as sp
import tempfile

from admission import PATHS, RECV, Workload, check_run, pinned_client
from compare import BACKENDS, check, native
from experiment import BIN, CONNS, ROOT, Case, prepare, residency
from redis_fixture import redis_binary, run_redis


@dataclass(frozen=True)
class Pacing:
    name: str
    live: int = 8
    total: int = 64
    backlog: int = 8
    size: int = 8
    wait: int = 0

    def args(self):
        if self == DIRECT:
            return []
        return ["--max-live", str(self.live), "--max-live-total", str(self.total),
                "--backlog", str(self.backlog), "--batch-size", str(self.size),
                "--batch-wait-us", str(self.wait)]


DIRECT = Pacing("direct", 0, 0, 0, 1)
SKIP = Pacing("skip", backlog=0)
SINGLES = Pacing("singles", size=1)
REFILL = Pacing("refill")
DEEPER = Pacing("deeper", backlog=16)
SHARED = Pacing("shared32", total=32)
SHORT = Pacing("collect4", size=4, wait=250)
COLLECT = Pacing("collect8", wait=250)
SUITES = ("smoke", "steady", "timers", "capacity", "pressure", "storage", "holdout")
BURST = (20, 20, 300, 300, 20, 20)


@dataclass(frozen=True)
class Test:
    case: Case
    policies: tuple
    stall_ms: int = 0
    engines: tuple = BACKENDS

    @property
    def server(self):
        return replace(RECV, target=175 if self.case.deadline == 500 else 700)


def suite(name):
    def case(label, rate, **kw):
        loads = rate if isinstance(rate, tuple) else (rate,)*4
        return Case("batching", label, tuple(r*1000 for r in loads), cap=16, ms=500, **kw)
    if name == "smoke":
        return [Test(replace(case("smoke", (20, 150, 20)), ms=200), (DIRECT, REFILL, SHORT)),
                Test(replace(case("stall", (60, 60, 60)), ms=200), (SHARED,), 200)]
    if name == "steady":
        return [Test(case(f"rate{r}", r), (DIRECT, REFILL, COLLECT) +
                     ((SKIP, SINGLES) if r in (150, 200) else ()))
                for r in (20, 60, 100, 150, 200, 300)]
    if name == "timers":
        return [Test(case("tight", 100, deadline=500), (DIRECT,) + tuple(
            Pacing(f"batch{n}-{us}", size=n, wait=us)
            for n in (2, 4, 8) for us in (0, 50, 100, 150, 250)))]
    if name == "capacity":
        # Change only the FIFO length or the live window. Keep the aggregate
        # ceiling equal to the sum of stream limits so it cannot bind sooner.
        policies = (REFILL, DEEPER, Pacing("live10", live=10, total=80),
                    Pacing("live12", live=12, total=96))
        return [Test(case(f"capacity{r}", r), policies) for r in (150, 200)]
    if name == "pressure":
        return [Test(case("recovery", BURST), (DIRECT, REFILL, COLLECT)),
                Test(case("fair", 100), (SHARED, REFILL)),
                Test(case("stall", 100), (SHARED, REFILL), 1000)]
    if name == "storage":
        return [Test(case(label, (60, 60), records=131072, warm=warm),
                     (DIRECT, REFILL), engines=BACKENDS if warm else ("uring", "lmdb"))
                for label, warm in (("resident", 100), ("cold", 0))]
    if name == "holdout":
        # Repeat all 2 ms targets after selecting the deeper FIFO in capacity.
        return [Test(case(f"holdout{r}", r), (REFILL, DEEPER)) for r in (60, 150, 200)] + [
            Test(case("holdout_burst", BURST), (REFILL, DEEPER))]
    raise ValueError(f"unknown suite {name}")


def definitions(name):
    return json.loads(json.dumps([dict(**asdict(t), server=t.server.args(), transfer=PATHS["batch"])
                                  for t in suite(name)]))


def validate(test, policy, t, seed):
    case, c, engine = test.case, t["client"], t["engine"]
    ps, bins = t["phases"], t["bins"]
    if (t["case"], t["policy"], t["seed"]) != (case.name, policy.name, seed):
        raise ValueError("incorrect trial parameters")
    if engine not in test.engines or policy not in test.policies:
        raise ValueError("unexpected comparison")
    if engine == "uring":
        check_run(Workload(case, (test.server,), live=policy.live), test.server, t,
                  expected_seed=seed)
    else:
        check(case, engine, c, t["server"], ps, bins, live_cap=policy.live)
    if engine == "redis":
        if t["resident_before"] is not None or t["resident_after"] is not None:
            raise ValueError("unexpected file residency for an in-memory fixture")
    elif (not 0 <= t["resident_before"] <= 100 or not 0 <= t["resident_after"] <= 100
          or abs(t["resident_before"] - case.warm) > 1):
        raise ValueError("invalid file residency")
    if (not 0 <= c["peak_waiting_per_stream"] <= policy.backlog
            or bool(c["peak_waiting_per_stream"]) != any(p["queued"] for p in ps)
            or not 1 <= c["largest_write_gets"] <= min(policy.size, policy.live or policy.size)
            or (policy.total and not 0 < c["peak_live_total"] <= policy.total)
            or (policy.total and c["peak_live_per_stream"] > c["peak_live_total"])
            or (not policy.total and c["peak_live_total"] is not None)):
        raise ValueError("client exceeded its limits")
    sent = sum(p["sent"] for p in ps)
    groups, grouped = c["group_writes"], c["grouped_gets"]
    if (c["blocked_writes"] < 0 or not 0 <= 2*groups <= grouped <= c["largest_write_gets"]*groups
            or grouped > sent
            or (c["largest_write_gets"] > 1) != bool(groups)
            or not 0 <= c["partial_writes"] <= c["request_writes"]
            or not 0 <= c["request_writes"] - (sent - grouped + groups) <= c["partial_writes"]):
        raise ValueError("inconsistent request write counters")
    for i, phase in enumerate(ps):
        counts = phase["stream_counts"]
        per_stream = (phase["offered"] + CONNS - 1) // CONNS
        if (len(counts) != CONNS or sum(counts) != phase["hits"]+phase["misses"]
                or any(not 0 <= n <= per_stream for n in counts)):
            raise ValueError("stream accounting mismatch")
        for k in ("queue_ns", "queued", "queue_expired"):
            if phase[k] != sum(r[k] for r in bins if r["phase"] == i):
                raise ValueError(f"queue counters disagree for {k}")
    for rows, ms in ((ps, case.ms), (bins, 100)):
        for i, r in enumerate(rows):
            phase = ms*i//case.ms
            if (r["phase"], r["start_ms"], r["ms"], r["load"], r["offered"]) != (
                    phase, ms*i, ms, case.loads[phase], ms*case.loads[phase]//1000):
                raise ValueError("schedule mismatch")
            if any(r[k] < 0 for k in ("hits", "misses", "sent", "unsent", "limited",
                                       "late", "timeouts", "rejected")):
                raise ValueError("negative request count")
            if (not 0 <= r["queue_expired"] <= min(r["queued"], r["unsent"])
                    or r["queued"] - r["queue_expired"] > r["sent"]
                    or not policy.backlog and r["queued"]
                    or bool(r["queued"]) != (r["queue_p99_us"] is not None)
                    or not r["queued"] and r["queue_ns"]
                    or r["queued"] and r["queue_p99_us"] < 0
                    or r["queue_ns"] < 0):
                raise ValueError("invalid local queue totals")
            if r["hits"]+r["misses"]:
                if not 0 <= r["p50_us"] <= r["p99_us"] <= r["p999_us"] < case.deadline:
                    raise ValueError("invalid timely latency")
            elif any(r[k] is not None for k in ("p50_us", "p99_us", "p999_us")):
                raise ValueError("latency without timely replies")


def measure(opts, root, test, policy, engine, rep):
    case = test.case
    dims = ["--records", str(case.records), "--bytes", str(case.size)]
    db = root/f"kv-{case.records}"
    if not db.exists():
        sp.run([BIN, "build", db, *dims], check=True)
    directory, data = db, db/"records.bin"
    if engine == "lmdb":
        directory = root/f"lmdb-{case.records}"
        if not directory.exists():
            sp.run([BIN, "lmdb-import", db, directory], check=True)
        data = directory/"data.mdb"
    before = prepare(data, case.warm) if engine != "redis" else None
    seed = opts.seed + rep
    cmd = ["taskset", "-c", ",".join(map(str, opts.cpus[1:])), BIN, "bench",
           "--connections", str(CONNS), "--generators", str(len(opts.cpus)-1),
           "--phase-ms", str(case.ms), "--deadline-us", str(case.deadline), "--seed", str(seed),
           "--rates", ",".join(map(str, case.loads)), "--stream-counts", *dims, *policy.args()]
    if engine == "redis":
        cmd.append("--redis")
    if engine == "lmdb":
        cmd.append("--require-replies")
    if test.stall_ms:
        cmd += ["--stall-first-ms", str(test.stall_ms)]

    placement = {}
    pin = getattr(test, "helper_cpu", None)

    def start(addr, server=None):
        command = [*cmd, "--addr", addr]
        timeout = case.ms*len(case.loads)/1000 + 20
        if pin is None:
            raw = sp.check_output(command, text=True, timeout=timeout)
        else:
            raw, observed = pinned_client(server, command, timeout, pin)
            placement.update(observed)
        return [json.loads(line) for line in raw.splitlines()]

    if engine == "redis":
        rows, server = run_redis(opts, db, case.records, start)
    elif engine == "uring":
        # native() supplies --per-connection from case.cap.
        assert test.server.peer == case.cap
        rows, server = native(opts, engine, case, directory, start, full_report=True,
                              pass_process=pin is not None,
                              extra=(*PATHS["batch"], *test.server.args()[2:]))
    else:
        rows, server = native(opts, engine, case, directory, start)
    t = dict(case=case.name, policy=policy.name, engine=engine, rep=rep, seed=seed, client=rows[0],
             phases=[r for r in rows if r["kind"] == "phase"],
             bins=[r for r in rows if r["kind"] == "sample"], server=server,
             resident_before=before, resident_after=residency(data) if engine != "redis" else None,
             **placement)
    validate(test, policy, t, seed)
    return t


def schedule(opts):
    for rep in range(1, opts.repeats+1):
        for test in suite(opts.suite):
            variants = [(p, e) for p in test.policies for e in test.engines if e in opts.backends]
            offset = (rep-1)*len(variants)//opts.repeats
            variants = variants[offset:]+variants[:offset]
            for policy, engine in (variants if rep % 2 else reversed(variants)):
                yield test, policy, engine, rep


def digest(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def resume_point(folder, info, jobs, extra_check=None):
    """Only append after a complete, verified prefix of this exact schedule."""
    original = json.loads((folder/"environment.json").read_text())
    if original != dict(info, utc=original["utc"]):
        raise ValueError("cannot resume with different workloads, environment or binaries")
    raw = folder/"trials.jsonl.gz"
    count = 0
    if raw.exists():
        with gzip.open(raw, "rt") as f:
            for line in f:
                if count >= len(jobs):
                    raise ValueError("more records than scheduled")
                test, policy, engine, rep = jobs[count]
                t = json.loads(line)
                if (t["engine"], t["rep"]) != (engine, rep):
                    raise ValueError("out of order or incomplete prefix")
                validate(test, policy, t, info["seed"]+rep)
                if extra_check:
                    extra_check(test, policy, t)
                count += 1
    return count


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--suite", choices=SUITES, default="smoke")
    parser.add_argument("--out", required=True, type=Path)
    parser.add_argument("--cpus", type=int, nargs=5, default=[4,8,10,12,14])
    parser.add_argument("--repeats", type=int, default=5)
    parser.add_argument("--seed", type=int, default=841, help="base seed, plus repetition number")
    parser.add_argument("--backends", choices=BACKENDS, nargs="+", default=BACKENDS)
    parser.add_argument("--redis-server", type=Path)
    parser.add_argument("--resume", action="store_true",
                        help="Continue a valid partial archive with the same settings and binaries.")
    opts = parser.parse_args()
    if (opts.repeats <= 0 or opts.seed < 0 or len(set(opts.backends)) != len(opts.backends)
            or len(set(opts.cpus)) != 5 or not set(opts.cpus) <= os.sched_getaffinity(0)):
        parser.error("use positive repeats, distinct available CPUs and unique backends")
    if "lmdb" in opts.backends and "lmdb-serve" not in sp.check_output([BIN,"--help"], text=True):
        parser.error("build the release binary with --features lmdb")
    run_suite(opts, definitions(opts.suite), list(schedule(opts)))


def run_suite(opts, tests, jobs, extra_check=None):
    """Run paired client experiments and store each fully verified trial."""
    info = dict(utc=datetime.now(timezone.utc).isoformat(), suite=opts.suite,
                tests=tests, backends=opts.backends, repeats=opts.repeats,
                seed=opts.seed, connections=CONNS, cpus=opts.cpus, miss_every=20, sample_ms=100,
                kernel=platform.release(), uid=os.getuid(), binary_sha256=digest(BIN),
                cpu=next(s.split(":",1)[1].strip() for s in Path("/proc/cpuinfo").read_text().splitlines()
                         if s.startswith("model name")),
                rustc=sp.check_output(["rustc", "--version"], text=True).strip(),
                clocksource=Path("/sys/devices/system/clocksource/clocksource0/current_clocksource").read_text().strip())
    if getattr(opts, "spare_cpu", None) is not None:
        info["spare_cpu"] = opts.spare_cpu
    if "redis" in opts.backends:
        exe, env = redis_binary(opts.redis_server)
        info.update(redis=sp.check_output([exe,"--version"], env=env, text=True).strip(),
                    redis_sha256=digest(exe))
    start = 0
    if opts.resume:
        # Round-trip tuples such as the default backend list before comparing.
        start = resume_point(opts.out, json.loads(json.dumps(info)), jobs, extra_check)
        print(f"Verified {start} of {len(jobs)} saved trials.", flush=True)
        if start == len(jobs):
            return
        with (opts.out/"resumes.jsonl").open("a") as history:
            history.write(json.dumps(dict(utc=info["utc"], completed=start))+"\n")
    else:
        opts.out.mkdir(exist_ok=False, parents=True)
        (opts.out/"environment.json").write_text(json.dumps(info, indent=2)+"\n")
    with tempfile.TemporaryDirectory(dir=ROOT/"target") as d:
        for i, job in enumerate(jobs[start:], start+1):
            t = measure(opts, Path(d), *job)
            if extra_check:
                extra_check(job[0], job[1], t)
            with gzip.open(opts.out/"trials.jsonl.gz","at", compresslevel=6) as f:
                f.write(json.dumps(t, separators=(",",":"))+"\n")
            print(i, "/", len(jobs), t["rep"], t["case"], t["engine"], t["policy"],
                  *(round(p["goodput"]) for p in t["phases"]), flush=True)
    if digest(BIN) != info["binary_sha256"]:
        raise RuntimeError("server binary changed during the suite")


if __name__ == "__main__":
    main()
