#!/usr/bin/env python3
"""Replay matched combined demand on warm Redis and two uring-kv warm configurations."""
import argparse
import gzip
import itertools
import json
import os
from pathlib import Path
import random
import socket
import subprocess
import sys
import tempfile
import time

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent))
import check
import native_warm as native
from native_warm import SERVER, CLIENT, ROOT, tune

WORK = native.WORK / "warm-redis"
BIN = WORK / "bin/uring-kv"
RESP = WORK / "bin/bench-redis"
USR = ROOT / "target/redis-bin/extracted/usr"
REDIS = USR / "bin/redis-server"
REDIS_ENV = dict(os.environ, LD_LIBRARY_PATH=str(USR / "lib/x86_64-linux-gnu"))
ARMS = ("hybrid", "buffered-hybrid", "redis")
RATES = (20000, 50000, 100000, 150000, 200000, 300000, 400000, 500000, 700000, 1000000)
N = 65536
BYTES = 4096


def plan(smoke=False):
    rates = (200000,) if smoke else RATES
    orders = {}
    for rate in rates:
        orders[rate] = list(itertools.permutations(ARMS)) * 2
        random.Random(rate + 732).shuffle(orders[rate])
    for rep in range(1 if smoke else 12):
        seed = 61999 if smoke else 60100 + rep
        for rate in random.Random(seed).sample(rates, len(rates)):
            for name in orders[rate][rep]:
                redis = name == "redis"
                yield dict(name=name, mode="redis" if redis else "rust", seed=seed, rate=rate,
                           ms=1000 if smoke else 2000, records=N, bytes=BYTES, miss=20, connections=128,
                           tables=0 if redis else 8, table_policy=None if redis else "warm")


def drive(cfg, proc, service, addr):
    redis = cfg["mode"] == "redis"
    rate, ms = cfg["rate"], cfg["ms"]
    args = [RESP if redis else BIN, "bench", "--addr", addr, "--generators", "6",
            "--connections", "128", "--rates", f"{rate},{rate}", "--records", str(N), "--bytes", str(BYTES),
            "--demand", "combined", "--arrival-seed", str(cfg["seed"]), "--seed", "42",
            "--miss-every", "20", "--deadline-us", "2000", "--phase-ms", str(ms), "--sample-ms", "1"]
    before = tune.read_bytes(proc.pid)
    faults = native.fault_counts(service[0 if redis else 1])
    with tune.run(CLIENT, args) as client:
        generators = tune.ready(client, 7)[1:]
        for thread, cpu in zip(generators, CLIENT, strict=True):
            os.sched_setaffinity(int(thread.name), {cpu})
        start = time.monotonic()
        cpu = []
        for target in (ms + 50, 2 * ms - 50):
            time.sleep(max(0, start + target / 1000 - time.monotonic()))
            cpu.append(native.sample(proc, service + generators))
        after = native.fault_counts(service[0 if redis else 1])
        raw = client.communicate(timeout=25)[0]
        assert client.returncode == 0, client.returncode
    records = list(map(json.loads, raw.splitlines()))
    samples = [r for r in records if r["kind"] == "sample"]
    columns = ("start_ms", *check.COUNTS, "answer_p99_us", "dispatch_lag_p99_us")
    bins = {k: [r[k] for r in samples] for k in columns}
    rows = [r for r in records if r["kind"] != "sample"] + [dict(kind="bins", **bins)]
    return dict(config=cfg, cpu=cpu, rows=rows, read_bytes=cpu[-1][3]-before,
                query_faults=[b-a for a, b in zip(faults, after)])


def rust_trial(cfg, db):
    # Verify the warm default against the original locked + directory settings.
    options = {"hybrid": [], "hybrid-no-fences": ["--no-lsm-fences"],
               "buffered-hybrid": ["--lsm-index", "buffered", "--no-lsm-fences"]}[cfg["name"]]
    args = [BIN, "serve", db, "--table-policy", "warm", *options, "--clients", "128",
            "--cpu-map", native.MAP, "--addr", "127.0.0.1:0", "--target-us", "700"]
    with tune.run(SERVER, args) as proc:
        hello = json.loads(proc.stdout.readline())
        tasks = tune.ready(proc, 5, server=True)
        pages = native.warm(db)
        d = drive(cfg, proc, tasks, hello["listen"])
        server = json.loads(proc.communicate(timeout=10)[0])
        assert proc.returncode == 0
    return dict(d, hello=hello, server=server, initial_pages=pages)


def preload(source):
    # Same sequential big-endian keys and deterministic bytes as lsm-build.
    # Only these untimed SETs are pipelined. Each timed write contains a single GET.
    path = source/"hash"
    subprocess.run([BIN, "build", path, "--records", str(N), "--bytes", str(BYTES)],
                   check=True, stdout=subprocess.DEVNULL)
    batches = []
    with (path/"records.bin").open("rb") as f:
        for i in range(0, N, 64):
            batch = bytearray()
            for j in range(i, i+64):
                batch += b"*3\r\n$3\r\nSET\r\n$8\r\n" + j.to_bytes(8, "big") + b"\r\n$4096\r\n"
                value = f.read(BYTES)
                assert len(value) == BYTES
                batch += value + b"\r\n"
            batches.append(batch)
        assert not f.read(1)
    return batches


def info(conn, stream):
    conn.sendall(b"INFO all\r\n")
    line = stream.readline()
    assert line.startswith(b"$"), line
    n = int(line[1:])
    data = stream.read(n)
    assert len(data) == n and stream.read(2) == b"\r\n"
    return dict(line.split(":", 1) for line in data.decode().splitlines() if ":" in line)


def connect(proc, addr, log):
    start = time.monotonic()
    while proc.poll() is None and time.monotonic() - start < 8:
        try:
            return socket.create_connection(addr, timeout=10)
        except ConnectionRefusedError:
            time.sleep(0.005)
    raise RuntimeError(log.read_text() if log.exists() else "Redis failed to start")


def redis_trial(cfg, tmp, data):
    # Check the local process identity before sending any writes or shutdown.
    host = "127.0.0.1"
    with socket.socket() as reservation:
        reservation.bind((host, 0))
        port = reservation.getsockname()[1]
    log = tmp/"redis.log"
    args = ["taskset", "-c", native.MAP, REDIS, "--bind", host, "--port", str(port), "--dir", tmp,
            "--save", "", "--appendonly", "no", "--databases", "1", "--io-threads", "5",
            "--maxclients", "4100", "--loglevel", "warning", "--logfile", log]
    with subprocess.Popen(args, env=REDIS_ENV, stdout=subprocess.DEVNULL) as proc:
        try:
            with connect(proc, (host, port), log) as conn, conn.makefile("rb") as stream:
                conn.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
                opening = info(conn, stream)
                assert int(opening["process_id"]) == proc.pid and "db0" not in opening
                for batch in data:
                    conn.sendall(batch)
                    assert stream.read(64 * 5) == b"+OK\r\n"*64
                loaded = info(conn, stream)
                assert loaded["db0"].startswith(f"keys={N},expires=0,")
                threads = {(p/"comm").read_text().strip(): p for p in tune.tasks(proc)}
                service = [Path(f"/proc/{proc.pid}/task/{proc.pid}")] + [
                    threads[f"io_thd_{i}"] for i in range(1, 5)]
                for task, cpu in zip(service, [2, 0, 4, 6, 8], strict=True):
                    os.sched_setaffinity(int(task.name), {cpu})
                d = drive(cfg, proc, service, f"{host}:{port}")
                end = info(conn, stream)
                assert loaded["db0"].split(",")[:2] == end["db0"].split(",")[:2]
                stats = {k: int(end[k]) for k in ("io_threads_active", "used_memory", "evicted_keys",
                                                  "rejected_connections", "total_error_replies")}
                stats.update(version=end["redis_version"], io_threads=5, keys=N,
                             hits=int(end["keyspace_hits"]), misses=int(end["keyspace_misses"]),
                             received=int(end["cmdstat_get"].split(",")[0].split("=")[1]))
                conn.sendall(b"SHUTDOWN NOSAVE\r\n")
                assert proc.wait(timeout=5) == 0
        finally:
            if proc.poll() is None:
                proc.kill()
    return dict(d, server=dict(stats=stats))


def validate(d, cfg, schedule):
    assert d["config"] == cfg and d["read_bytes"] == d["query_faults"][1] == 0
    cpu = check.verify(d, schedule)
    stats = d["server"]["stats"]
    if cfg["mode"] == "redis":
        assert stats["keys"] == N
    else:
        h = d["hello"]
        assert h["table_policy"] == "warm" and h["index"]["records"] == "hybrid"
        assert d["initial_pages"] == native.PAGES and d["server"]["admission"]["target_us"] == 700
        locked = cfg["name"] != "buffered-hybrid"
        settings = dict(table_policy="warm", lsm_tables=8, case=[128, 3, 6, BYTES, 20],
                        lsm_index="locked" if locked else "buffered", lsm_fences=cfg["name"] == "hybrid")
        tune.check_file_reads(settings, h["tuning"], stats, d["rows"][0]["verified_hits"])
    return cpu


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("tag", help="Fresh output directory below target/demand-comparison/warm-redis")
    p.add_argument("--smoke", action="store_true")
    p.add_argument("--resume", action="store_true", help="Validate earlier trials and continue the same plan")
    args = p.parse_args()
    if not __debug__ or not args.tag.isidentifier():
        p.error("Enable assertions and choose an identifier for the output tag")
    out = WORK/args.tag
    out.mkdir(exist_ok=args.resume)
    os.sched_setaffinity(0, {1})
    cases = list(plan(args.smoke))
    with tempfile.TemporaryDirectory(dir=out) as scratch:
        tmp = Path(scratch)
        db = tmp/"private.lsm"
        native.fixture(db, BIN)
        data = preload(tmp)
        machine = native.machine(db, BIN)
        machine.update(resp_sha=native.sha(RESP), redis_sha=native.sha(REDIS),
                       redis_version=subprocess.check_output([REDIS, "--version"], text=True,
                                                             env=REDIS_ENV).strip(),
                       clocksource=Path("/sys/devices/system/clocksource/clocksource0/current_clocksource")
                                   .read_text().strip())
        meta = dict(machine=machine, plan=cases, smoke=args.smoke)
        if args.resume:
            assert json.loads((out/"meta.json").read_text()) == meta
        else:
            (out/"meta.json").write_text(json.dumps(meta, indent=2)+"\n")
        for i, cfg in enumerate(cases):
            file = out/f"trial-{i:04d}.gz"
            if args.resume and file.exists():
                with gzip.open(file, "rt") as f:
                    d = json.load(f)
            else:
                d = redis_trial(cfg, tmp, data) if cfg["mode"] == "redis" else rust_trial(cfg, db)
                with gzip.open(tmp/"pending.gz", "wt", compresslevel=2) as f:
                    json.dump(d, f, separators=(",", ":"), allow_nan=False)
                (tmp/"pending.gz").rename(file)
            if i % len(ARMS) == 0:
                schedule = native.schedule_of(d)
            validate(d, cfg, schedule)
            r = d["rows"][2]
            print(f"{i+1}/{len(cases)} {cfg['seed']} {cfg['rate']:>7} {cfg['name']:<16} "
                  f"{r['goodput']:8.0f}/s  {r['timely_offered_pct']:6.2f}%  "
                  f"p99 {r['answer_p99_us']:7.1f} us", flush=True)


if __name__ == "__main__":
    main()
