#!/usr/bin/env python3
"""Run matched trials directly on Linux. Invoke as your regular login user."""
import argparse
import contextlib
import fcntl
import gzip
import json
import os
import platform
import resource
import select
import subprocess as sp
import sys
import tempfile
import time
from pathlib import Path

import analyze
import kvm

WORK = kvm.CACHE / "native"
BIN = WORK / "uring-kv"
SERVER = (0, 2, 4, 6, 8)
CLIENT = (10, 11, 12, 13, 14, 15)
PROGRAMS = {"rust": "uring-kv", "hash": "uring-kv", "16": "kv-wide",
            "fixture": "kv-fixture", "group": "kv-group"}
CAPS = "-all,+bpf,+perfmon"


def status(pid):
    return dict(line.split(":", 1) for line in Path(f"/proc/{pid}/status").read_text().splitlines())


def startup(mode, authorize):
    path = WORK / PROGRAMS[mode]
    if not path.samefile(BIN):
        raise RuntimeError("unexpected native executable")
    if mode in ("hash", "rust") or not authorize:
        return [path]
    # This path is opt-in from the user's terminal. Only the executable with
    # fixed embedded programs receives the two startup capabilities.
    return ["/usr/bin/sudo", "-n", "--", "/usr/bin/setpriv",
            f"--reuid={os.getuid()}", f"--regid={os.getgid()}", "--clear-groups",
            f"--bounding-set={CAPS}", f"--inh-caps={CAPS}", f"--ambient-caps={CAPS}",
            "--no-new-privs", "--", path]


@contextlib.contextmanager
def launch(cpus, cmd):
    with sp.Popen(cmd, stdin=sp.DEVNULL, stdout=sp.PIPE,
                  preexec_fn=lambda: os.sched_setaffinity(0, cpus)) as child:
        try:
            yield child
        finally:
            if child.poll() is None:
                child.terminate()
                try:
                    child.wait(timeout=3)
                except sp.TimeoutExpired:
                    child.kill()


def tasks(pid):
    return sorted(int(x.name) for x in Path(f"/proc/{pid}/task").iterdir())


def server_roles(pid):
    by_name = {}
    for t in tasks(pid):
        if t != pid:
            try:
                by_name[Path(f"/proc/{t}/comm").read_text().strip()] = t
            except FileNotFoundError:
                continue
    roles = [pid] + [by_name[name] for name in ("kv-query", "kv-write", "kv-write2", "kv-write3")]
    for t, cpu in zip(roles, SERVER, strict=True):
        st = status(t)
        if any(int(st[k], 16) for k in ("CapInh", "CapPrm", "CapEff", "CapAmb")):
            raise RuntimeError("server retained capabilities")
        if {int(x) for x in st["Uid"].split()} != {os.getuid()} or int(st["NoNewPrivs"]) != 1:
            raise RuntimeError("unexpected server credentials")
        if os.sched_getaffinity(t) != {cpu}:
            raise RuntimeError("wrong server CPU")
    return roles


def sample(roles, client, epoch, offset_ms):
    time.sleep(max(0, offset_ms/1000 - (time.monotonic_ns()-epoch)/1e9))
    elapsed = time.monotonic_ns() - epoch
    threads = []
    for pid, tids in ((roles[0], roles), (client[0], client[1:])):
        for tid in tids:
            task = Path(f"/proc/{pid}/task/{tid}")
            name, fields = (task/"stat").read_text().rsplit(")", 1)
            fields = fields.split()
            runtime = int((task/"schedstat").read_text().split()[0])
            threads.append([tid, name.split("(", 1)[1], int(fields[36]), runtime,
                            int(fields[11]), int(fields[12])])
    cpu = [[int(n) for n in line.split()[1:]]
           for line in Path("/proc/stat").read_text().splitlines()[1:17]]
    read = next(int(l.split()[1]) for l in Path(f"/proc/{roles[0]}/io").read_text().splitlines()
                if l.startswith("read_bytes:"))
    return [elapsed, threads, cpu, read]


def trial(c, file, authorize):
    cmd = startup(c["mode"], authorize) + ["serve", file, "--addr", "127.0.0.1:0",
           "--clients", str(c["connections"]), "--target-us", "700",
           "--cpu-map", ",".join(map(str, SERVER))]
    with launch(SERVER, cmd) as srv:
        if not select.select([srv.stdout], [], [], 25)[0]:
            raise TimeoutError("native startup timed out")
        line = srv.stdout.readline()
        if not line:
            raise RuntimeError(f"server failed before readiness ({c['mode']})")
        hello = json.loads(line)
        if hello["lookup"] != (None if c["mode"] in ("hash", "rust") else c["mode"]):
            raise RuntimeError("wrong backend")
        roles = server_roles(hello["pid"])
        ms = c["ms"]
        args = [BIN, "bench", "--addr", hello["listen"], "--connections", str(c["connections"]),
                "--generators", str(len(CLIENT)), "--records", str(c["records"]),
                "--bytes", str(c["bytes"]), "--miss-every", str(c["miss"]),
                "--seed", str(c["seed"]), "--sample-ms", "100", "--phase-ms", str(ms),
                "--rates", "{0},{0}".format(c["rate"])]
        with launch(CLIENT, args) as cli:
            deadline = time.monotonic()+25
            while len(tids := tasks(cli.pid)) < 1+len(CLIENT):
                if cli.poll() is not None or time.monotonic() >= deadline:
                    raise RuntimeError("generator startup failed")
                time.sleep(.001)
            for tid, cpu in zip(tids[1:], CLIENT, strict=True):
                os.sched_setaffinity(tid, {cpu})
            epoch = time.monotonic_ns()
            samples = [sample(roles, tids, epoch, off) for off in [ms+100, ms*2-100]]
            data, _ = cli.communicate(timeout=30)
            if cli.returncode:
                raise RuntimeError("client failed")
        final, _ = srv.communicate(timeout=20)
        if srv.returncode:
            raise RuntimeError("server failed")
    return dict(config=c, hello=hello, server=json.loads(final),
                rows=list(map(json.loads, data.splitlines())), cpu=samples)


@contextlib.contextmanager
def measurement_lock():
    # Controls yield between trials, so a paired comparison can take priority.
    with (WORK/"benchmark.lock").open("a") as f:
        try:
            fcntl.flock(f, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            print("Waiting for the other native benchmark to finish its measurement.", flush=True)
            fcntl.flock(f, fcntl.LOCK_EX)
        yield


def run(args):
    if os.getuid() == 0:
        raise RuntimeError("Run as an ordinary user, never sudo the Python driver.")
    if args.with_bpf and int(status("self")["NoNewPrivs"]):
        raise RuntimeError("Use a regular terminal that can authenticate sudo for the loader.")
    if not BIN.is_file():
        raise RuntimeError("Run native-build.sh first")
    sp.run(["sha256sum", "--check", "--status", WORK/"build.sha256"], check=True)
    if os.sysconf("SC_CLK_TCK") != 100:
        raise RuntimeError("This analysis expects 100 process accounting ticks/s.")
    if not (set(SERVER) | set(CLIENT) | {1}) <= os.sched_getaffinity(0):
        raise RuntimeError("review host CPU map")
    for cpu in range(16):
        topo = Path(f"/sys/devices/system/cpu/cpu{cpu}/topology/thread_siblings_list")
        if topo.read_text().strip() != f"{cpu & ~1}-{cpu | 1}":
            raise RuntimeError("unexpected SMT topology")
    if sp.check_output(["findmnt", "-n", "-o", "FSTYPE", "-T", WORK], text=True).strip() != "ext4":
        raise RuntimeError("Expected ext4 for this comparison.")
    modes = {"rust", "group", "16"} if args.with_bpf else {"rust", "hash"}
    selected = {"few", "mixed", "deep", "many", "many-deep", "light", "light-deep"}
    if args.quick:
        selected = {"mixed", "deep"}
    soft, hard = resource.getrlimit(resource.RLIMIT_NOFILE)
    needed = 512 if args.quick else 8192
    if soft != resource.RLIM_INFINITY and soft < needed:
        if hard != resource.RLIM_INFINITY and hard < needed:
            raise RuntimeError(f"Need a file descriptor limit of at least {needed}")
        resource.setrlimit(resource.RLIMIT_NOFILE, (needed, hard))
    if args.with_bpf:
        print("Only the native test executable receives CAP_BPF and CAP_PERFMON during startup.", flush=True)
        sp.run(["/usr/bin/sudo", "-v"], check=True)
    plan = [c for c in kvm.matrix("extra", args.reps, 1000)
            if c["name"] in selected and c["mode"] in modes]
    with measurement_lock() if args.with_bpf else contextlib.nullcontext():
        measure(args, plan)


def measure(args, plan):
    out = Path(tempfile.mkdtemp(prefix="host-bpf-" if args.with_bpf else "host-control-", dir=WORK))
    print(out, flush=True)
    (out/"plan.json").write_text(json.dumps(plan, indent=2))
    meta = dict(environment="native", kernel=platform.release(), uid=os.getuid(),
                server=SERVER, clients=CLIENT, ticks=os.sysconf("SC_CLK_TCK"),
                binary=kvm.digest(BIN), capabilities_dropped=True, filesystem="ext4",
                bpf_objects={v: kvm.digest(kvm.WORK/v/"obj/lookup.bpf.o")
                             for v in ("fixture", "wide", "group")})
    (out/"meta.json").write_text(json.dumps(meta, indent=2))
    os.sched_setaffinity(0, {1})
    rows = []
    with tempfile.TemporaryDirectory(prefix="data-", dir=out) as temp:
        for i, c in enumerate(plan):
            with contextlib.nullcontext() if args.with_bpf else measurement_lock():
                tables = c["tables"]
                path = Path(temp)/f"data-{tables}"
                if not path.exists():
                    build = ["lsm-build", "--tables", str(tables)] if tables else ["build"]
                    sp.run([BIN, *build, path, "--records", str(c["records"]), "--bytes", str(c["bytes"])],
                           check=True, stdout=sp.DEVNULL)
                d = trial(c, path, args.with_bpf)
            blob = gzip.compress(json.dumps(d).encode(), mtime=0)
            (out/f"trial-{i:03d}.json.gz").write_bytes(blob)
            row = analyze.summarize(out.name, i, d)
            rows.append(row)
            print(f"{i+1:3d}/{len(plan)} {c['name']:12} {c['mode']:5} {row['timely_s']:9,.0f}/s"
                  f"   answer p99 {row['answer_p99_us']:7.1f} us    JIT {row['jit_bytes']}", flush=True)
    analyze.report(out, rows)
    print("Validated", out/"summary.csv")


if __name__ == "__main__":
    cli = argparse.ArgumentParser()
    cli.add_argument("--with-bpf", action="store_true", help="use sudo/setpriv only for BPF startup")
    cli.add_argument("--quick", action="store_true", help="only the two 128-connection workloads")
    cli.add_argument("--reps", type=int, choices=range(1, 11), default=4)
    try:
        run(cli.parse_args())
    except (RuntimeError, ValueError, OSError, sp.SubprocessError) as err:
        sys.exit(f"native benchmark stopped: {err}")
