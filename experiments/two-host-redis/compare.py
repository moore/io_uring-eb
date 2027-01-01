#!/usr/bin/env python3
"""Matched two-host GETs on a trusted benchmark LAN."""
import argparse
import gzip
import hashlib
from ipaddress import IPv4Address
import json
import os
from pathlib import Path
import secrets
import socket
import subprocess
import sys
import tempfile
import time

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[1]
sys.path.insert(0, str(ROOT / "scripts"))
import remote_bench as remote
import tune
from tune import check

BIN = ROOT / "target/two-host-redis/bin"
REDIS = ROOT / "target/redis-bin/extracted/usr/bin/redis-server"
N = {128: 49152, 4096: 1792}
ARMS = ("warm", "mlock", "redis")
# Value bytes, demand, mean GETs/s, generator ports.
CASES = [(128, "poisson", k * 1000, 1) for k in (100, 200, 300, 700)] + [
    (128, "combined", 200000, 1), (128, "poisson", 300000, 2),
    (4096, "poisson", 40000, 1), (4096, "poisson", 40000, 2)]
SWEEP_CASES = CASES[:5]
SWEEP_ARMS = ("warm", "redis")


def add_sweep_options(parser):
    parser.add_argument("--connection-sweep", type=int, nargs="+", metavar="COUNT",
                        help="warm vs Redis on the primary NIC with 128-byte values")
    parser.add_argument("--high-load-only", type=int, nargs="+", metavar="COUNT", default=[],
                        help="extra connection counts to compare at 300k and 700k GETs/s only")


def workload_grid(parser, args):
    counts = (args.connection_sweep or []) + args.high_load_only
    if args.high_load_only and not args.connection_sweep:
        parser.error("--high-load-only requires --connection-sweep")
    if len(set(counts)) != len(counts) or not all(3 <= n <= 4096 for n in counts):
        parser.error("supply distinct connection counts in 3..4096")
    if not counts:
        return [(case, 128) for case in CASES]
    return ([(case, n) for case in SWEEP_CASES for n in args.connection_sweep]
            + [(case, n) for case in SWEEP_CASES if case[2] >= 300000 for n in args.high_load_only])


def fixtures(tmp, binary, size):
    # Use the stock numeric fixture writer to supply the exact Redis values.
    n = N[size]
    db, flat = tmp / f"{size}.lsm", tmp / f"{size}.flat"
    for command, path, extra in [("lsm-build", db, ["--tables", "8"]), ("build", flat, [])]:
        subprocess.run([binary, command, path, "--records", str(n), "--bytes", str(size), *extra],
                       stdout=subprocess.DEVNULL, check=True)
    batches = []
    with (flat / "records.bin").open("rb") as f:
        for start in range(0, n, 64):
            batch = bytearray()
            for key in range(start, start + 64):
                batch += b"*3\r\n$3\r\nSET\r\n$8\r\n" + key.to_bytes(8, "big")
                batch += b"\r\n$%d\r\n" % size + f.read(size) + b"\r\n"
            batches.append(batch)
        check(f.tell() == size * n and not f.read(1), "fixture size")
    return db, batches


def info(conn, stream):
    conn.sendall(b"INFO all\r\n")
    line = stream.readline()
    check(line.startswith(b"$"), "INFO failed")
    data = stream.read(int(line[1:]))
    check(stream.read(2) == b"\r\n", "truncated INFO")
    return dict(row.split(":", 1) for row in data.decode().splitlines() if ":" in row)


def redis_trial(args, batches, client, rate, seed, tmp):
    # Fresh, nonpersistent instance. Configuration and one-run ACL secrets
    # use pipes. The remote user has permission only to issue GETs.
    admin, reader = secrets.token_hex(32), secrets.token_hex(32)
    with socket.socket() as s:
        s.bind((str(args.server_ip), 0))
        port = s.getsockname()[1]
    conf = f"""bind 127.0.0.1 {args.server_ip}
port {port}
protected-mode yes
save ""
appendonly no
databases 1
io-threads 5
maxclients {max(512, args.connections + 16)}
user default reset off
user loader reset on >{admin} ~* +set +info
user bench reset on >{reader} ~* +get
"""
    cmd = ["taskset", "-c", "0,2,4,6,8", args.redis, "-"]
    with subprocess.Popen(cmd, env=args.redis_env, cwd=tmp, stdin=subprocess.PIPE,
                          stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL) as server:
        try:
            server.stdin.write(conf.encode())
            server.stdin.close()
            start = time.monotonic()
            while True:
                check(server.poll() is None and time.monotonic() - start < 6, "Redis startup failed")
                try:
                    conn = socket.create_connection(("127.0.0.1", port), timeout=6)
                    break
                except ConnectionRefusedError:
                    time.sleep(.01)
            with conn, conn.makefile("rb") as stream:
                conn.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
                conn.sendall(f"AUTH loader {admin}\r\n".encode())
                check(stream.readline() == b"+OK\r\n", "Redis loader authentication failed")
                before = info(conn, stream)
                check(int(before["process_id"]) == server.pid and "db0" not in before, "unexpected Redis")
                for batch in batches:
                    conn.sendall(batch)
                    check(stream.read(64 * 5) == b"+OK\r\n" * 64, "preload failed")
                loaded = info(conn, stream)
                check(loaded["db0"].startswith(f"keys={args.records},expires=0,"), "Redis key count")
                check(int(loaded["maxclients"]) > args.connections, "Redis client limit")
                threads = {(p / "comm").read_text().strip(): p for p in tune.tasks(server)}
                tasks = [Path(f"/proc/{server.pid}/task/{server.pid}")] + [
                    threads[f"io_thd_{i}"] for i in range(1, 5)]
                for task, cpu in zip(tasks, [2, 0, 4, 6, 8], strict=True):
                    os.sched_setaffinity(int(task.name), {cpu})
                data = remote.drive(args, server, tasks, f"{args.server_ip}:{port}", *client,
                                    rate, seed, secret=reader)
                end = info(conn, stream)
                check(loaded["db0"].split(",")[:2] == end["db0"].split(",")[:2], "key count changed")
                stats = {k: int(end[k]) for k in ("io_threads_active", "evicted_keys", "used_memory",
                                                   "rejected_connections", "total_error_replies")}
                stats.update(version=end["redis_version"], keys=args.records,
                             accepted=int(end["total_connections_received"]) - int(loaded["total_connections_received"]),
                             received=int(end["cmdstat_get"].split(",")[0].split("=")[1]),
                             hits=int(end["keyspace_hits"]), misses=int(end["keyspace_misses"]))
                return dict(data, binary_sha256=args.redis_digest, server=dict(stats=stats))
        finally:
            if server.poll() is None:
                server.terminate()
                try:
                    server.wait(timeout=4)
                except subprocess.TimeoutExpired:
                    server.kill()


def run():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--generator", required=True)
    parser.add_argument("--server-ip", type=IPv4Address, required=True)
    parser.add_argument("--interface", required=True)
    parser.add_argument("--devices", required=True, help="generator interfaces, primary first")
    add_sweep_options(parser)
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("--redis", type=Path, default=REDIS)
    parser.add_argument("--smoke", action="store_true")
    parser.add_argument("--resume", action="store_true", help="verify and reuse completed trials")
    parser.add_argument("--seeds", type=int, default=6, help="use six for all service orders")
    args = parser.parse_args()
    devices = args.devices.split(",")
    sweep = args.connection_sweep
    arms = SWEEP_ARMS if sweep else ARMS
    cases = workload_grid(parser, args)
    if args.smoke:
        cases = [pair for pair in cases if pair[0] == CASES[1]]
    if (len(devices) != (1 if sweep else 2) or len(set(devices)) != len(devices) or not all(devices)
            or args.seeds < len(arms) or args.seeds % len(arms)
            or args.server_ip.is_unspecified or args.server_ip.is_loopback or args.server_ip.is_multicast):
        parser.error(f"specify {1 if sweep else 2} distinct devices, seeds in groups of {len(arms)} "
                     "and the server's wired IP")
    args.binary = BIN / "uring-kv"
    args.redis = args.redis.absolute()
    args.redis_env = os.environ.copy()
    if args.redis == REDIS:
        args.redis_env["LD_LIBRARY_PATH"] = str(REDIS.parents[1] / "lib/x86_64-linux-gnu")
    args.redis_digest = hashlib.sha256(args.redis.read_bytes()).hexdigest()
    args.out.mkdir(parents=True, exist_ok=args.resume)
    native = remote.deploy(args.generator, args.binary)
    resp = remote.deploy(args.generator, BIN / "bench-redis")
    args.server_digest = native[1]
    args.receiver_cpu, args.query_cpus, args.writer_cpus = "0", "2", "4,6,8"
    args.generators, args.generator_cpus = 3, "1-3"
    args.ms, args.miss_every = 1000, 0
    with tempfile.TemporaryDirectory(dir=args.out) as wd:
        tmp = Path(wd)
        inputs = {size: fixtures(tmp, args.binary, size) for size in {case[0] for case, _ in cases}}
        for rep in range(1 if args.smoke else args.seeds):
            seed = 60699 if args.smoke else 60600 + rep
            for case, connections in (cases if rep % 2 == 0 else cases[::-1]):
                args.connections = connections
                args.bytes, args.demand, rate, ports = case
                args.records = N[args.bytes]
                args.generator_devices = ",".join(devices[:ports])
                db, batches = inputs[args.bytes]
                order = arms if sweep or not (rep // 3) % 2 else arms[::-1]
                i = (rep + cases.index((case, args.connections))) % len(arms)
                suffix = f"-c{args.connections}" if sweep else ""
                trace = None
                for arm in order[i:] + order[:i]:
                    path = args.out / f"{seed}-{CASES.index(case)}{suffix}-{arm}.json.gz"
                    if args.resume and path.exists():
                        with gzip.open(path, "rt") as f:
                            d = json.load(f)
                    else:
                        if arm == "redis":
                            d = redis_trial(args, batches, resp, rate, seed, tmp)
                        else:
                            args.table_policy = arm
                            d = remote.kv_trial(args, db, *native, rate, seed)
                        d.update(arm=arm, case=list(case), seed=seed, snapshot_bytes=db.stat().st_size,
                                 connections=args.connections)
                        with gzip.open(tmp/"pending.gz", "wt") as f:
                            json.dump(d, f)
                        (tmp/"pending.gz").rename(path)
                    check(d["arm"] == arm and d["seed"] == seed and d["case"] == list(case), "wrong trial")
                    check(d.get("connections", 128) == args.connections, "wrong connection count")
                    check(d["binary_sha256"] == (args.redis_digest if arm == "redis" else native[1])
                          and d["generator_sha256"] == (resp if arm == "redis" else native)[1], "binary mismatch")
                    check([v["device"] for v in d["rows"][0]["devices"]] == devices[:ports]
                          and d["network"]["interface"] == args.interface, "interface mismatch")
                    c, p = validate(d)
                    current = c["schedule_id"], c["offered_per_stream"], p["offered"]
                    check(trace is None or current == trace, "unequal schedules")
                    trace = current
                    print(path.name, args.bytes, args.demand, rate, ports, p["goodput"], p["answer_p99_us"], flush=True)


def validate(d):
    size, demand, rate, ports = d["case"]
    connections = d.get("connections", 128)
    arm, seed = d["arm"], d["seed"]
    c = d["rows"][0]
    phases = [r for r in d["rows"] if r["kind"] == "phase"]
    check(len(phases) == 2 and c["timing"] == "scheduled_arrival_to_reply", "phase timing")
    check(int(d["bench"][d["bench"].index("--records")+1]) == N[size], "client fixture count")
    check(c["demand"] == demand and c["traffic_profile"] == "uniform"
          and c["arrival_seed"] == seed and c["deadline_us"] == 2000
          and c["max_lag_us"] == 50 and c["virtual_clients"] == connections and c["largest_write_gets"] == 1,
          "wrong workload")
    for p in phases:
        check(p["ms"] == 1000 and p["load"] == rate, "wrong demand")
        check(p["offered"] == p["sent"] + p["generator_late"] + p["suppressed"] + p["local_rejected"],
              "lost arrivals")
        check(p["sent"] == p["hits"] + p["late"] + p["unanswered"] and not p["misses"]
              and p["useful_bytes"] == size * p["hits"], "invalid answers")
    sent = sum(p["sent"] for p in phases)
    check(c["verified_hits"] == sent - c["unanswered"] and not c["verified_misses"], "verification")
    check(len(c["devices"]) == ports and sum(b["sent"] for b in c["devices"]) == sent
          and all(b["connections"] == connections // ports and min(b["tx_bytes"], b["rx_bytes"]) > 0
                  for b in c["devices"]), "wrong device counts")
    s = d["server"]["stats"]
    if arm == "redis":
        if "connections" in d:
            check(s["accepted"] == connections, "Redis connection count")
        check(s["received"] == s["hits"] == sent and not c["unanswered"], "Redis count mismatch")
        check(s["keys"] == N[size] and not any(s[k] for k in ("misses", "total_error_replies",
              "evicted_keys", "rejected_connections")), "Redis errors")
    else:
        check(s["max_connections"] == connections and s["fd_limit_pauses"] == 0, "KV connection count")
        remote.summarize(d, size, 0, rate, seed)
        hello = d["hello"]
        index = hello["index"]
        check(hello["table_policy"] == arm and index["mode"] == "locked" and index["fence_bytes"] > 0
              and index["records"] == ("direct" if arm == "mlock" else "hybrid"), "wrong reader")
        check(hello["tuning"]["cpu_map"] == dict(receiver=0, query=2, writers=[4,6,8],
                                                automatic_writers=False), "CPU map")
        tune.check_file_reads(dict(lsm_tables=8, table_policy=arm, lsm_index="locked", lsm_fences=True,
                                   records=N[size], case=[connections, 5, 3, size, 0, 700, [rate]]),
                              hello["tuning"], s, c["verified_hits"])
    return c, phases[1]


if __name__ == "__main__":
    run()
