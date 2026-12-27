#!/usr/bin/env python3
"""Count time system calls on private servers. The traced timings are unusable."""
import argparse
import json
from pathlib import Path
import re
import subprocess as sp
import tempfile

from compare import BIN, CONNS, Case, check, native
from compare_report import save
from diagnose import MODES, digest, engine
from redis_fixture import redis_binary, run_redis

MODES_TO_TRACE = ("splice", "splice-policy", "batch-no-probe-policy", "redis", "lmdb")


def counts(trace):
    # Only include wall and monotonic time. Exclude process CPU accounting.
    return dict(monotonic=trace.count("clock_gettime(CLOCK_MONOTONIC,"),
                realtime=trace.count("clock_gettime(CLOCK_REALTIME,"),
                gettimeofday=trace.count("gettimeofday("),
                time=len(re.findall(r"\btime\(", trace)))


def measure(opts, root, mode, rep, depth):
    case = Case("window", "calls", (depth,), ms=500, deadline=1_000_000)
    path = root / f"{mode}-{rep}-{depth}.trace"
    # -D leaves the tracee as our direct child, retaining the Redis PID check.
    trace = ["strace", "-D", "-f", "-qq", "-o", path, "-e",
             "trace=clock_gettime,gettimeofday,time,accept,accept4"]
    calls = {}

    def run_client(address):
        # The server is already listening and any import or SETs are complete.
        begin = path.stat().st_size
        cmd = ["taskset", "-c", str(opts.cpus[1]), BIN, "bench", "--addr", address,
               "--connections", str(CONNS), "--windows", str(depth), "--phase-ms", str(case.ms),
               "--seed", str(41+rep), "--deadline-us", str(case.deadline), "--require-replies"]
        if mode == "redis":
            cmd.append("--redis")
        output = sp.check_output(cmd, text=True, timeout=15)
        data = path.read_bytes()[begin:].decode()
        if len(re.findall(r"accept4?\(.*?AF_INET\b", data)) != CONNS:
            raise ValueError("incomplete connection trace")
        calls.update(counts(data))
        return [json.loads(line) for line in output.splitlines()]

    if mode == "redis":
        rows, server = run_redis(opts, root/"db", case.records, run_client, prefix=trace)
        executable = redis_binary(opts.redis_server)[0]
    else:
        rows, server = native(opts, engine(mode), case, root/("lmdb" if mode == "lmdb" else "db"),
                              run_client, diagnostics=True, extra=MODES[mode].split(), prefix=trace)
        executable = BIN
    check(case, engine(mode), rows[0], server, [r for r in rows if r["kind"] == "phase"],
          [r for r in rows if r["kind"] == "sample"])
    reads = server.get("clock_reads")
    if reads is not None and not reads <= calls["monotonic"] <= reads+3:
        raise ValueError(f"clock counts disagree for {mode}: {reads} vs {calls}")
    n = server["completed"]
    if not n or n != server["received"]:
        raise ValueError("incomplete trial")
    print(f"{mode:22} {rep}  {depth} per stream  {n:6} replies  {sum(calls.values())/n:.4f} calls/reply")
    return dict(mode=mode, rep=rep, depth=depth, completed=n, **calls,
                server_clock_reads=reads, calls_per_reply=sum(calls.values())/n,
                binary_sha256=digest(executable))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--cpus", nargs=2, type=int, default=[4, 8])
    parser.add_argument("--redis-server", type=Path)
    parser.add_argument("--repeats", type=int, default=3)
    parser.add_argument("--out", type=Path, required=True)
    opts = parser.parse_args()
    if opts.repeats < 1 or opts.out.exists():
        parser.error("use positive repeats and a new output file")
    with tempfile.TemporaryDirectory(dir=BIN.parents[1], prefix="clock-trace-") as tmp:
        root = Path(tmp)
        sp.run([BIN, "build", root/"db"], check=True)
        sp.run([BIN, "lmdb-import", root/"db", root/"lmdb"], check=True)
        data = [measure(opts, root, m, rep, depth) for rep in range(1, opts.repeats+1)
                for depth in (1, 4) for m in MODES_TO_TRACE]
    save(opts.out, data)


if __name__ == "__main__":
    main()
