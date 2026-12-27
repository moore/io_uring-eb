#!/usr/bin/env python3
"""Re-run the same verified workload on the prototype, Redis and LMDB."""
import argparse
import hashlib
import json
import os
import platform
import subprocess as sp
import tempfile
from datetime import datetime, timezone
from pathlib import Path

from experiment import BIN, CASES, CONNS, Case, counters, prepare, residency, save, validate
from redis_fixture import redis_binary, run_redis

BACKENDS = ("uring", "redis", "lmdb")
BOUNDED = {"redis4": "redis", "lmdb4": "lmdb"}
# Retain the original load histories. Start each higher-rate burst in a fresh
# server process to avoid attributing work queued at one rate to another.
BASE = [c for c in CASES if c.name in ("tight", "window4", "linked")]
BURSTS = [Case("burst", f"burst{rate}", (20000, 20000, rate*1000, 20000, 20000))
          for rate in (100, 160, 200, 240, 300)]
STORAGE = [c for c in CASES if c.suite == "storage"]
CONTROL = [c for c in BURSTS if c.loads[2] in (100000, 200000, 300000)] + STORAGE
SMOKE = [Case("smoke", "smoke", (10000, 50000, 10000), ms=200)]
SUITES = dict(smoke=SMOKE, hot=BASE, burst=BURSTS, storage=STORAGE, control=CONTROL, matched=CONTROL,
              all=BASE + BURSTS + STORAGE)


def backends(case, chosen, suite):
    engines = [e for e in chosen if e != "redis" or case.suite != "storage"]
    if suite == "control":
        engines += [label for label, e in BOUNDED.items() if e in engines]
    return engines


def native(opts, engine, case, directory, run_client, *, binary=BIN, extra=(), diagnostics=False,
           prefix=(), full_report=False, pass_process=False):
    cmd = [*prefix, "taskset", "-c", str(opts.cpus[0]), binary]
    if engine == "uring":
        cmd.extend(["serve", directory, "--addr", "127.0.0.1:0",
                    "--per-connection", str(case.cap)])
        if case.linked:
            cmd.append("--linked")
    elif engine == "probe":
        cmd.extend(["socket-probe", directory])
    else:
        cmd.extend(["lmdb-serve", directory])
    cmd.extend(["--clients", str(CONNS), *extra])
    with sp.Popen(cmd, stdout=sp.PIPE, text=True) as server:
        try:
            first = server.stdout.readline()
            if not first:
                raise RuntimeError(f"{engine} failed to start")
            greeting = json.loads(first)
            if engine in ("lmdb", "probe") and greeting["records"] != case.records:
                raise RuntimeError("fixture record count mismatch")
            rows = (run_client(greeting["listen"], server) if pass_process
                    else run_client(greeting["listen"]))
            raw, _ = server.communicate(timeout=10)
            if server.returncode:
                raise RuntimeError(f"{engine} exited {server.returncode}")
            final = json.loads(raw)
        finally:
            if server.poll() is None:
                server.terminate()
    stats = final.get("stats", final)
    if engine == "uring":
        validate(case, [r for r in rows if r["kind"] == "sample"],
                 [r for r in rows if r["kind"] == "phase"], final)
        if full_report:
            return rows, final
    result = dict(received=stats.get("received", stats["completed"]),
                      completed=stats["completed"], server_cpu_us=final["cpu_us"],
                      version="prototype" if engine == "uring" else "lmdb-rkv 0.14.0",
                      **{k: stats.get(k) for k in ("full_chains", "dropped_full", "dropped_output",
                         "dropped_dispatch", "max_active", "max_queued", "max_reads", "max_pipes")})
    if engine == "probe":
        result.update(version="socket-probe", recv_calls=final["recv_calls"],
                      output_calls=final["output_calls"])
    if diagnostics and engine == "uring":
        result.update(stats)
        result.update(final.get("usage", {}))
        result.update(final.get("transfer", {}))
        result["clock_reads"] = final.get("clock_reads")
        if not final.get("service_timed", True):
            result["hit_service_us"] = None
    return rows, result


def check(case, engine, client, server, phases, samples, *, matched=False, miss_every=20,
          live_cap=0):
    if matched or live_cap:
        limit = 4 if matched else live_cap
        if not 0 < client["peak_live_per_stream"] <= limit:
            raise ValueError(f"expected at most {limit} live requests per connection")
    elif engine in BOUNDED:
        if client["sum_worker_peaks"] > CONNS * 4:
            raise ValueError("client exceeded the pipeline limit")
        engine = BOUNDED[engine]
    elif any(p.get("limited", 0) for p in phases):
        raise ValueError("unexpected client-side shedding")
    if len(phases) != len(case.loads) or len(samples) * 100 != case.ms * len(phases):
        raise ValueError("missing measurements")
    for i, p in enumerate(phases):
        if p["phase"] != i or p["load"] != case.loads[i] or p["ms"] != case.ms:
            raise ValueError("incorrect phase schedule")
        bins = [r for r in samples if r["phase"] == i]
        for field in ("offered", "sent", "hits", "misses", "late", "rejected", "timeouts",
                      "unsent", "useful_bytes", "limited"):
            if sum(b.get(field, 0) for b in bins) != p.get(field, 0):
                raise ValueError(f"sample accounting mismatch for {field}")
        if case.model == "rates" and p["offered"] != (p["ms"] * p["load"] + 999)//1000:
            raise ValueError("lost scheduled arrivals")
    for p in phases + samples:
        attempted = p["offered"] - p.get("limited", 0)
        if (p["hits"] + p["misses"] + p["timeouts"] + p["rejected"] != attempted
                or p["sent"] + p["unsent"] != attempted
                or p["late"] + p["unsent"] > p["timeouts"]
                or p["useful_bytes"] != p["hits"] * case.size
                or p["goodput"] != (p["hits"] + p["misses"])*1000 / p["ms"]):
            raise ValueError("invalid deadline accounting")
    sent = sum(p["sent"] for p in phases)
    verified = sum(p["hits"]+p["misses"]+p["late"]+p["rejected"] for p in phases)
    if (sent != server["received"] or verified != server["completed"]
            or sent - verified != client["unanswered"]):
        raise ValueError("server counters do not match verified client frames")
    if engine != "uring" and (client["unanswered"] or
            client["verified_hits"] + client["verified_misses"] != verified):
        raise ValueError("incomplete database responses")
    if not miss_every and client["verified_misses"]:
        raise ValueError("miss in an all-hit workload")
    if (miss_every and engine != "uring" and sent == sum(p["offered"] for p in phases)
            and client["verified_misses"] != sent // miss_every):
        raise ValueError("database miss count disagrees with the scheduled key sequence")
    if engine == "redis" and (client["verified_hits"] != server["db_hits"] or
                              client["verified_misses"] != server["db_misses"]):
        raise ValueError("Redis hit/miss counters disagree with verification")
    if engine == "uring" and client["unanswered"] != sum(
            server[k] for k in ("dropped_full", "dropped_output", "dropped_dispatch")):
        raise ValueError("unanswered GETs do not match the server's silent drops")


def measure(opts, scratch, case, label, rep):
    tag = dict(case=case.name, engine=label, rep=rep)
    engine = BOUNDED.get(label, label)
    db = scratch / f"kv-{case.records}"
    dims = ["--records", str(case.records), "--bytes", str(case.size)]
    if not db.exists():
        sp.run([BIN, "build", db, *dims], check=True)
    directory = db
    data = db / "records.bin"
    if engine == "lmdb":
        directory = scratch / f"lmdb-{case.records}"
        if not directory.exists():
            sp.run([BIN, "lmdb-import", db, directory], check=True)
        data = directory / "data.mdb"
    before = prepare(data, case.warm) if engine != "redis" else None
    workers = opts.cpus[1:] if case.suite == "burst" else opts.cpus[1:2]
    prefix = ["taskset", "-c", ",".join(map(str, workers)), BIN, "bench",
              "--generators", str(len(workers)), "--connections", str(CONNS),
              "--phase-ms", str(case.ms), "--deadline-us", str(case.deadline),
              "--seed", str(41+rep), f"--{case.model}", ",".join(map(str,case.loads)), *dims]
    if engine == "redis":
        prefix.append("--redis")
    elif engine == "lmdb":
        prefix.append("--require-replies")
    if label in BOUNDED:
        prefix.extend(["--max-unanswered", "4"])
    if opts.suite == "matched":
        prefix.extend(["--max-live", "4"])
    delta = {}

    def run_client(addr):
        initial = counters(data)
        out = sp.check_output([*prefix, "--addr", addr], text=True,
                              timeout=case.ms*len(case.loads)/1000 + 20)
        delta.update({k: v-initial[k] for k, v in counters(data).items()})
        return [json.loads(line) for line in out.splitlines()]

    print(f"{case.name:10} {label:6} {rep}/{opts.repeats}", end="  ", flush=True)
    if engine == "redis":
        rows, server = run_redis(opts, db, case.records, run_client)
    else:
        rows, server = native(opts, engine, case, directory, run_client)
    client = rows[0]
    phases = [r for r in rows if r["kind"] == "phase"]
    samples = [r for r in rows if r["kind"] == "sample"]
    check(case, label, client, server, phases, samples, matched=opts.suite == "matched")
    save(opts.out / "phases.csv", [tag | p for p in phases])
    save(opts.out / "client.csv", [tag | p for p in samples])
    fields = ("version", "received", "completed", "server_cpu_us", "db_hits", "db_misses",
              "full_chains", "dropped_full", "dropped_output", "dropped_dispatch",
              "max_active", "max_queued", "max_reads", "max_pipes")
    save(opts.out / "runs.csv", [tag | dict(
        model=case.model, generators=len(workers), deadline_us=case.deadline,
        seed=41+rep, records=case.records, bytes=case.size,
        file_bytes=data.stat().st_size if engine != "redis" else None,
        resident_before=before, resident_after=residency(data) if engine != "redis" else None,
        **{k: server.get(k) for k in fields}, client_cpu_us=client["cpu_us"],
        peak_live_per_stream=client.get("peak_live_per_stream"),
        **{k:client[k] for k in ("elapsed_us", "sum_worker_peaks", "unanswered",
                                "verified_hits", "verified_misses")}, **delta)])
    print(" ".join(str(round(p["goodput"])) for p in phases), flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("--suite", choices=SUITES, default="smoke")
    parser.add_argument("--repeats", type=int, default=3)
    parser.add_argument("--backends", choices=BACKENDS, nargs="+", default=BACKENDS)
    parser.add_argument("--cpus", type=int, nargs="+", default=[4,8,10,12,14],
                        help="server CPU followed by 1, 2, 4 or 8 client CPUs")
    parser.add_argument("--redis-server", type=Path)
    opts = parser.parse_args()
    if opts.repeats < 1 or len(set(opts.backends)) != len(opts.backends):
        parser.error("use positive repeats and distinct backends")
    if (len(opts.cpus)-1 not in (1,2,4,8) or len(set(opts.cpus)) != len(opts.cpus)
            or not set(opts.cpus) <= os.sched_getaffinity(0)):
        parser.error("specify distinct, available server and client CPUs")
    cases = SUITES[opts.suite]
    if not any(backends(case, opts.backends, opts.suite) for case in cases):
        parser.error("the storage suite requires a file-backed server")
    if "lmdb" in opts.backends and "lmdb-serve" not in sp.check_output([BIN,"--help"],text=True):
        parser.error("cargo build --locked --release --features lmdb first")
    info = dict(utc=datetime.now(timezone.utc).isoformat(), kernel=platform.release(),
                cpu=next((s.split(":")[1].strip() for s in Path("/proc/cpuinfo").read_text().splitlines()
                          if s.startswith("model name")),platform.machine()),
                filesystem=sp.check_output(["findmnt","-no","FSTYPE","-T",BIN],text=True).strip(),
                cpus=opts.cpus, uid=os.getuid(), backends=opts.backends, repeats=opts.repeats,
                suite=opts.suite, connections=CONNS, miss_every=20, sample_ms=100,
                rustc=sp.check_output(["rustc","--version"],text=True).strip(),
                binary_sha256=hashlib.sha256(BIN.read_bytes()).hexdigest())
    if any("redis" in backends(c, opts.backends, opts.suite) for c in cases):
        exe, env = redis_binary(opts.redis_server)
        info["redis"] = sp.check_output([exe,"--version"],env=env,text=True).strip()
        info["redis_sha256"] = hashlib.sha256(exe.read_bytes()).hexdigest()
    opts.out.mkdir(parents=True, exist_ok=False)
    (opts.out/"environment.json").write_text(json.dumps(info,indent=2)+"\n")
    with tempfile.TemporaryDirectory(dir=BIN.parents[1],prefix="baseline-") as tmp:
        for rep in range(1,opts.repeats+1):
            for case in cases:
                engines = backends(case, opts.backends, opts.suite)
                if not engines:
                    continue
                pos = (rep-1) % len(engines)
                for engine in engines[pos:] + engines[:pos]:
                    measure(opts, Path(tmp), case, engine, rep)


if __name__ == "__main__":
    main()
