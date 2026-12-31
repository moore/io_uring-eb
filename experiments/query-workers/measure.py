#!/usr/bin/env python3
"""Matched native loopback trials on eight physical cores, each with two hardware threads."""
import argparse
import gzip
import itertools
import json
import os
from pathlib import Path
import random
import sys
import tempfile
import time

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[1]
sys.path.insert(0, str(HERE.parent / "demand/compare"))
import native_warm as native
from native_warm import check, tune

BIN = ROOT / "target/query-workers/bin"
CORES = [[i, i + 1] for i in range(0, 16, 2)]
ARMS = {
    "main": ("1x1x3", "1x2x2", "1x2x3"),
    "scaling": ("1x1x3", "1x2x3", "1x3x3"),
    "polling": ("1x1x3", "1x2x3", "1x1x3-parked", "1x2x3-parked"),
    "receiver": ("1x1x3", "1x2x2", "1x1x3-rx-parked", "1x2x2-rx-parked"),
}


def case(suite, name, index, rate, seed, ms, miss=20):
    # Keep RX and all three writer CPUs fixed while adding queries. With
    # equal cores, the second query takes the third writer's CPU instead.
    _, m, k = map(int, name.partition("-")[0].split("x"))
    queries = [2, 8] if k == 2 else [2, 10, 12][:m]
    server = [0, *queries, *[4, 6, 8][:k]]
    clients = [14, 15] if suite == "scaling" else [12, 14, 13, 15]
    if suite == "receiver":
        clients = [10, 12, 14, 11, 13, 15]
    assert {i // 2 for i in server}.isdisjoint(i // 2 for i in clients)
    return dict(suite=suite, name=name, queries=m, writers=k, server_cpus=server,
                client_cpus=clients, parked=name.endswith("-parked"), index=index,
                seed=seed, rate=rate, ms=ms, records=65536, bytes=4096, tables=8,
                connections=128, miss=miss)


def plan(smoke=False, receiver=False):
    tests = []
    for suite, arms in ARMS.items():
        if (suite == "receiver") != receiver:
            continue
        if suite in ("polling", "receiver"):
            # A Williams square balances position and immediate predecessor.
            orders = [tuple(arms[(i + j) % 4] for j in (0, 1, -1, 2)) for i in range(4)]
            workloads = [("locked", 200000, 20), ("locked", 400000, 20), ("buffered", 200000, 20)]
        else:
            orders = list(itertools.permutations(arms))
            rates = (100000, 200000, 400000) if suite == "main" else (100000, 200000)
            workloads = list(itertools.product(("locked", "buffered"), rates, (20,)))
        if receiver:
            # Same arrival times and streams. Out-of-range misses skip record
            # reads, client payload verification and all but 13 reply bytes.
            workloads = [("locked", 700000, 20), ("locked", 700000, 1)]
        elif smoke:
            workloads = [("buffered" if suite == "scaling" else "locked", 200000, 20)]
        rng = random.Random(822 + len(tests))
        schedules = {w: rng.sample(orders, len(orders)) for w in workloads}
        for rep in range(1 if smoke else len(orders)):
            seed = 61999 if smoke else 60100 + rep
            for index, rate, miss in rng.sample(workloads, len(workloads)):
                for name in schedules[index, rate, miss][rep]:
                    tests.append(case(suite, name, index, rate, seed, 300 if smoke else 1000, miss))
    return tests


def names(cfg):
    return [base + (str(i + 1) if i else "")
            for base, n in (("kv-query", cfg["queries"]), ("kv-write", cfg["writers"]))
            for i in range(n)]


def service_tasks(proc, cfg):
    # The readiness line follows successful pinning. Ignore transient io-wq tasks.
    found = {}
    for t in tune.tasks(proc):
        try:
            name = (t / "comm").read_text().strip()
        except FileNotFoundError:
            continue
        if name.startswith("kv-"):
            assert name not in found
            found[name] = t
    roles = names(cfg)
    assert set(roles) == found.keys(), (roles, found)
    tasks = [Path(f"/proc/{proc.pid}/task/{proc.pid}"), *(found[name] for name in roles)]
    assert [os.sched_getaffinity(int(t.name)) for t in tasks] == [{i} for i in cfg["server_cpus"]]
    return tasks


def sample(proc, service, generators, start):
    elapsed = time.monotonic_ns() - start
    tasks = []
    for t in service + generators:
        tid = int(t.name)
        cpu, = os.sched_getaffinity(tid)
        tasks.append([tid, (t / "comm").read_text().strip(), cpu, *tune.schedstat(t),
                      *native.fault_counts(t)])
    return dict(elapsed_ns=elapsed, tasks=tasks, read_bytes=tune.read_bytes(proc.pid))


def trial(cfg, db, binary, lab):
    service = lab if cfg["suite"] in ("polling", "receiver") else binary
    receiver, *workers = cfg["server_cpus"]
    m = cfg["queries"]
    args = [service, "serve", db, "--addr", "127.0.0.1:0", "--clients", "128",
            "--target-us", "700", "--table-policy", "warm", "--receiver-cpu", str(receiver),
            "--query-cpus", ",".join(map(str, workers[:m])),
            "--writer-cpus", ",".join(map(str, workers[m:]))]
    if cfg["index"] == "buffered":
        args += ["--lsm-index", "buffered"]
    if cfg["parked"]:
        args += ["--receive-polls", "0"]
        if cfg["suite"] == "polling":
            args += ["--query-spins", "0", "--writer-spins", "0"]
    with tune.run(cfg["server_cpus"], args) as server:
        hello = json.loads(server.stdout.readline())
        tasks = service_tasks(server, cfg)
        pages = native.warm(db)
        before = tune.read_bytes(server.pid)
        cpus, rate, ms = cfg["client_cpus"], cfg["rate"], cfg["ms"]
        args = [binary, "bench", "--addr", hello["listen"], "--generators", str(len(cpus)),
                "--connections", "128", "--rates", f"{rate},{rate}", "--records", "65536",
                "--bytes", "4096", "--demand", "combined", "--arrival-seed", str(cfg["seed"]),
                "--seed", "42", "--miss-every", str(cfg["miss"]), "--deadline-us", "2000",
                "--phase-ms", str(ms), "--sample-ms", "1"]
        with tune.run(cpus, args) as client:
            generators = tune.ready(client, len(cpus) + 1)[1:]
            for task, cpu in zip(generators, cpus, strict=True):
                os.sched_setaffinity(int(task.name), {cpu})
            # The generators synchronize inside the client. Use thread readiness
            # as an approximate epoch and stay clear of the phase boundaries.
            start = time.monotonic_ns()
            cpu = []
            for target in (ms + 50, 2 * ms - 50):
                time.sleep(max(0, (start + target * 1_000_000 - time.monotonic_ns()) / 1e9))
                cpu.append(sample(server, tasks, generators, start))
            raw = client.communicate(timeout=20)[0]
            assert client.returncode == 0
        final = json.loads(server.communicate(timeout=10)[0])
        assert server.returncode == 0
    records = list(map(json.loads, raw.splitlines()))
    samples = [r for r in records if r["kind"] == "sample"]
    fields = ("start_ms", *check.COUNTS, "answer_p99_us", "dispatch_lag_p99_us")
    bins = {k: [r[k] for r in samples] for k in fields}
    rows = [r for r in records if r["kind"] != "sample"] + [dict(kind="bins", **bins)]
    return dict(config=cfg, hello=hello, server=final, rows=rows, cpu=cpu, initial_pages=pages,
                read_bytes=cpu[-1]["read_bytes"] - before)


def run(args, tests):
    cores = tune.topology()
    if cores != CORES:
        raise ValueError(f"Review CPU placement before running on this topology: {cores}")
    machine = tune.machine(cores)
    machine.update(execution="native", binary=native.sha(args.binary), lab=native.sha(args.lab))
    args.out.mkdir(parents=True, exist_ok=args.resume)
    os.sched_setaffinity(0, {1})
    with tempfile.TemporaryDirectory(dir=args.out) as tmp:
        db = Path(tmp) / "fixture.lsm"
        native.fixture(db, args.binary)
        machine.update(fixture=native.sha(db), fixture_pages=native.PAGES)
        meta = dict(machine=machine, plan=tests, smoke=args.smoke)
        path = args.out / "meta.json"
        if args.resume:
            assert json.loads(path.read_text()) == meta, "plan, machine, binary or fixture changed"
        else:
            path.write_text(json.dumps(meta, indent=2) + "\n")
        schedules = {}
        for i, cfg in enumerate(tests):
            path = args.out / f"trial-{i:04d}.gz"
            if args.resume and path.exists():
                with gzip.open(path, "rt") as f:
                    d = json.load(f)
            else:
                d = trial(cfg, db, args.binary, args.lab)
                pending = Path(tmp) / "pending.gz"
                with gzip.open(pending, "wt", compresslevel=2) as f:
                    json.dump(d, f, separators=(",", ":"), allow_nan=False)
                pending.rename(path)
            c, _, p, bins = d["rows"]
            schedule = (c["schedule_id"], c["offered_per_stream"], *(bins[k] for k in check.DEMAND))
            assert schedules.setdefault((cfg["rate"], cfg["seed"]), schedule) == schedule
            s = d["server"]["stats"]
            assert d["config"] == cfg and d["read_bytes"] == 0
            assert s["framing_errors"] == s["io_errors"] == s["canceled"] == 0
            assert s["received"] == sum(bins["sent"]) == s["completed"] + c["unanswered"]
            assert (c["verified_hits"] == 0) == (cfg["miss"] == 1)
            print(f"{i+1}/{len(tests)} {cfg['suite']} {cfg['index']} miss-every={cfg['miss']} "
                  f"{cfg['name']} {cfg['seed']} "
                  f"{p['load']} {p['goodput']:,.0f}/s {p['timely_offered_pct']:.2f}% timely "
                  f"p99 {p['answer_p99_us']:.1f} us generator late "
                  f"{100*p['generator_late']/p['offered']:.2f}%", flush=True)


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("out", type=Path, nargs="?", help="New directory for trial logs")
    p.add_argument("--binary", type=Path, default=BIN / "uring-kv", help="Release server and client")
    p.add_argument("--lab", type=Path, default=BIN / "uring-lab", help="tuning-lab server")
    p.add_argument("--receiver", action="store_true", help="Separate 32-trial receiver diagnostic")
    p.add_argument("--smoke", action="store_true", help="One short schedule per suite and workload")
    p.add_argument("--resume", action="store_true", help="Continue an interrupted matching plan")
    p.add_argument("--list", action="store_true", help="Print the plan without running anything")
    args = p.parse_args()
    tests = plan(args.smoke, args.receiver)
    if args.list:
        print(json.dumps(tests, indent=2))
    elif not __debug__ or not args.out:
        p.error("Enable assertions and supply an output directory")
    else:
        run(args, tests)


if __name__ == "__main__":
    main()
