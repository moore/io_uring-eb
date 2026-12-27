#!/usr/bin/env python3
"""Run the transfer-path controls on private files and loopback servers."""
import argparse
import hashlib
import json
import os
import platform
import subprocess as sp
import tempfile
from dataclasses import asdict, dataclass, replace
from datetime import datetime, timezone
from pathlib import Path

from compare import check, native
from experiment import BIN, CONNS, STORAGE, Case, counters, prepare, residency, save
from redis_fixture import redis_binary, run_redis

DIRECT = "--read-mode direct --write-mode direct"
MODES = {
    "before": "",  # optional reference binary
    "splice": "",
    "direct-fill": "--read-mode direct",
    "direct-drain": "--write-mode direct",
    "direct-splice": DIRECT,
    "split": "--transfer split",
    "direct-split": f"--transfer split {DIRECT}",
    "buffer": "--transfer buffer",
    "worker-read": "--transfer buffer --read-mode worker",
    "worker-send": "--transfer buffer --write-mode worker",
    "worker-both": "--transfer buffer --read-mode worker --write-mode worker",
    "pread-send": f"--transfer buffer {DIRECT}",
    "pread-writev": f"--transfer writev {DIRECT}",
    "ram-writev": f"--transfer memory {DIRECT}",
    "linked": "",  # selected by Case.linked
    "redis": "",
    "lmdb": "",
}
CORE = tuple(k for k in MODES if k != "linked")
FOCUS = ("splice", "direct-splice", "buffer", "pread-writev", "ram-writev", "redis", "lmdb")
MODES.update({
    "ring-direct": "--transfer buffer --write-mode direct",
    "ring-drain": "--transfer buffer --write-mode direct --writes drain",
    "ring-batch": "--transfer buffer --write-mode direct --writes batch",
    "pread-drain": f"--transfer buffer {DIRECT} --writes drain",
    "pread-batch": f"--transfer buffer {DIRECT} --writes batch",
    "ram-drain": f"--transfer memory {DIRECT} --writes drain",
    "skip-probe": f"--transfer memory {DIRECT} --no-pipe-probe",
    "batch-no-probe": "--transfer buffer --write-mode direct --writes batch --no-pipe-probe",
})
OUTPUT = ("splice", "buffer", "ring-direct", "ring-drain", "ring-batch", "batch-no-probe",
          "pread-send", "pread-drain", "pread-batch", "ram-writev", "ram-drain", "skip-probe",
          "redis", "lmdb")
PROBES = {f"probe-{s}{suffix}": f"--schedule {s}{flag}" for s in ("threads", "poll", "defer")
          for suffix, flag in (("", ""), ("-batch", " --batch"))}
MODES.update(PROBES)
SOCKET = ("splice", "ram-writev", "ram-drain", "batch-no-probe", *PROBES, "redis", "lmdb")
PROBES.update({f"probe-{n}-clocks": f"--schedule poll --extra-clocks {n}" for n in (2, 4, 6)})
MODES.update(PROBES)
BASE_CLOCK = ("splice", "buffer", "ram-writev", "batch-no-probe")
MODES.update({f"{m}-{clock}": f"{MODES[m]} --clock {clock}"
              for m in BASE_CLOCK for clock in ("policy", "turn")})
CLOCKS = tuple(name + suffix for name in BASE_CLOCK for suffix in ("", "-policy", "-turn"))
CLOCKS += ("probe-poll", "probe-2-clocks", "probe-4-clocks", "probe-6-clocks", "redis", "lmdb")
HIGH = (300000,)*4
VALIDATION = ("splice", "buffer-policy", "batch-no-probe-policy", "redis", "lmdb")
LMDB_CONTROLS = {f"lmdb-{n}-clocks": f"--extra-clocks {n}" for n in (2, 4, 6)}
MODES.update(LMDB_CONTROLS)
BUFFERED = MODES["batch-no-probe"]
FEEDBACK = f"{BUFFERED} --max-outstanding 128 --target-us 700"
MODES.update({
    "fixed96-receive": f"{BUFFERED} --max-outstanding 96 --clock receive",
    "feedback-policy": f"{FEEDBACK} --clock policy",
    "feedback-receive": f"{FEEDBACK} --clock receive",
    "feedback-fair": f"{FEEDBACK} --clock receive --fair-share",
})
CHECK_FEEDBACK = ("splice-policy", "batch-no-probe-policy", "fixed96-receive",
                  "feedback-policy", "feedback-receive", "feedback-fair", "redis", "lmdb")


@dataclass(frozen=True)
class Test:
    case: Case
    modes: tuple
    limit: int = 4


SUITES = {
    "feedback": [
        Test(Case("feedback", "step", (20000, 20000, 60000, 100000, 150000, 150000, 20000, 20000),
                  ms=500, cap=16), CHECK_FEEDBACK, 0),
        Test(Case("feedback", "live4", HIGH, ms=500, cap=16), CHECK_FEEDBACK, 4),
    ],
    "smoke": [Test(Case("smoke", "smoke", (100000,)*2, ms=100), CORE)],
    "core": [Test(Case("hot", "hot4k", HIGH, ms=500), CORE)],
    "output": [Test(Case("hot", "writes", HIGH, ms=500), OUTPUT)],
    "socket": [Test(Case("hot", "socket", HIGH, ms=500), SOCKET)],
    "clock": [Test(Case("hot", "clock", HIGH, ms=500), CLOCKS)],
    "holdout": [Test(Case("holdout", "hits", HIGH), (*VALIDATION, *LMDB_CONTROLS))],
    "validation": [
        Test(Case("hot", "live1", HIGH, ms=500), VALIDATION, 1),
        Test(Case("hot", "live4", HIGH, ms=500), VALIDATION),
        Test(Case("rate", "uncapped", (20000, 20000, 60000, 100000)), VALIDATION, 0),
        *[Test(Case("storage", name, STORAGE, ms=500, records=131072, warm=warm),
               ("splice", "buffer", "batch-no-probe-policy", "lmdb"))
          for name, warm in (("cold", 0), ("resident", 100))],
    ],
    "depth": [Test(Case("hot", f"depth{n}", HIGH, ms=500),
                   ("splice", "buffer", "batch-no-probe", "probe-poll", "probe-poll-batch", "redis", "lmdb"), n)
              for n in (1, 2, 4)],
    "profile": [Test(Case("profile", "timers", HIGH, ms=500),
                     ("splice", "buffer", "ring-direct", "ring-drain", "ring-batch",
                      "pread-writev", "ram-writev", "ram-drain", "skip-probe"))],
    "controls": [
        Test(Case("size", "header", HIGH, ms=500, size=0), FOCUS),
        Test(Case("size", "small", HIGH, ms=500, size=512), FOCUS),
        Test(Case("size", "large", HIGH, ms=500, size=16384), FOCUS),
        Test(Case("window", "one", (1,)*4, ms=500), FOCUS + ("linked",), 0),
        Test(Case("rate", "uncapped", (20000, 20000, 60000, 100000)), FOCUS, 0),
    ],
    "storage": [
        Test(Case("storage", name, STORAGE, ms=500, records=131072, warm=warm),
             ("splice", "buffer", "ring-batch", "pread-writev", "lmdb"))
        for name, warm in (("cold", 0), ("resident", 100))
    ],
}
DETAILS = ("version", "received", "completed", "server_cpu_us", "db_hits", "db_misses",
           "full_chains", "dropped_full", "dropped_output", "dropped_dispatch",
           "max_active", "max_queued", "max_reads", "max_pipes", "queue_us", "dequeued",
           "file_reads", "hit_service_us", "hit_completions", "polls", "sqes", "cqes",
           "enters", "direct_batches", "thread_cpu_us", "user_us", "system_us",
           "voluntary", "involuntary", "thread_voluntary", "thread_involuntary",
           "recv_calls", "output_calls", "grouped_calls", "grouped_frames",
           "poll_ns", "recv_ns", "fill_ns", "output_ns", "probe_ns", "submit_ns", "clock_reads",
           "redis_reads", "redis_writes")


def digest(binary):
    return hashlib.sha256(binary.read_bytes()).hexdigest()


def engine(mode):
    if mode in LMDB_CONTROLS:
        return "lmdb"
    if mode in PROBES:
        return "probe"
    return mode if mode in ("redis", "lmdb") else "uring"


def miss_every(suite):
    return 0 if suite == "holdout" else 20


def seed(case, rep):
    return {"feedback":241, "holdout":141}.get(case.suite, 41) + rep


def select(suite, reference):
    return [replace(t, modes=tuple(m for m in t.modes if m != "before" or reference))
            for t in SUITES[suite]]


def validate(test, mode, client, server, phases, samples):
    case = test.case
    check(case, engine(mode), client, server, phases, samples,
          matched=bool(test.limit), miss_every=miss_every(case.suite))
    if test.limit and client["peak_live_per_stream"] > test.limit:
        raise ValueError("exceeded the configured client window")
    if engine(mode) == "uring":
        if (server["max_active"] > CONNS*case.cap or server["max_queued"] > 128
                or server["max_reads"] > 32 or server["max_pipes"] > 64):
            raise ValueError("exceeded server bounds")
        if mode != "before" and server["sqes"] != server["cqes"]:
            raise ValueError("unreaped ring entries")
        if mode == "linked" and not server["full_chains"]:
            raise ValueError("did not exercise linked requests")


def system_counters(data):
    stats = counters(data)
    stats["loopback_packets"] = int(Path("/sys/class/net/lo/statistics/rx_packets").read_text())
    return stats


def measure(opts, root, test, mode, rep):
    case = replace(test.case, linked=mode == "linked")
    tag = dict(case=case.name, mode=mode, rep=rep)
    print(f"{rep}/{opts.repeats} {case.name:10} {mode:16}", end=" ", flush=True)
    fixture = root / f"db-{case.size}-{case.records}"
    dims = ["--records", str(case.records), "--bytes", str(case.size)]
    if not fixture.exists():
        sp.run([BIN, "build", fixture, *dims], check=True)
    directory, data = fixture, fixture/"records.bin"
    if engine(mode) == "lmdb":
        directory = root / f"lmdb-{case.size}-{case.records}"
        if not directory.exists():
            sp.run([BIN, "lmdb-import", fixture, directory], check=True)
        data = directory/"data.mdb"
    tracked = mode != "redis" and data.stat().st_size > 0
    before = prepare(data, case.warm) if tracked else None
    workers = opts.cpus[1:2] if case.model == "windows" or case.suite == "storage" else opts.cpus[1:]
    cmd = ["taskset", "-c", ",".join(map(str, workers)), BIN, "bench", *dims,
           "--generators", str(len(workers)), "--connections", str(CONNS),
           "--phase-ms", str(case.ms), "--deadline-us", str(case.deadline),
           "--seed", str(seed(case, rep)), "--miss-every", str(miss_every(case.suite)),
           f"--{case.model}", ",".join(map(str,case.loads))]
    if test.limit:
        cmd.extend(["--max-live", str(test.limit)])
    if mode == "redis":
        cmd.append("--redis")
    elif engine(mode) in ("lmdb", "probe"):
        cmd.append("--require-replies")
    delta = {}

    def run_client(addr):
        initial = system_counters(data)
        output = sp.check_output([*cmd, "--addr", addr], text=True,
                                 timeout=case.ms*len(case.loads)/1000 + 20)
        delta.update({k: v-initial[k] for k, v in system_counters(data).items()})
        return [json.loads(line) for line in output.splitlines()]

    if mode == "redis":
        rows, server = run_redis(opts, fixture, case.records, run_client)
    else:
        binary = opts.reference if mode == "before" else BIN
        extra = MODES[mode].split()
        if case.suite == "profile":
            extra.append("--profile")
        rows, server = native(opts, engine(mode), case, directory, run_client,
                              binary=binary, extra=extra, diagnostics=True)
    client = rows[0]
    ps = [r for r in rows if r["kind"] == "phase"]
    bins = [r for r in rows if r["kind"] == "sample"]
    validate(test, mode, client, server, ps, bins)
    save(opts.out/"client.csv", [tag | r for r in bins])
    save(opts.out/"phases.csv", [tag | r for r in ps])
    save(opts.out/"runs.csv", [tag | dict(
        seed=seed(case, rep), generators=len(workers), records=case.records, bytes=case.size,
        client_limit=test.limit, deadline_us=case.deadline, resident_before=before,
        resident_after=residency(data) if tracked else None,
        **{k:server.get(k) for k in DETAILS}, client_cpu_us=client["cpu_us"],
        **{k:client[k] for k in ("elapsed_us", "peak_live_per_stream", "sum_worker_peaks",
                                 "unanswered", "verified_hits", "verified_misses")}, **delta)])
    print(*(round(p["goodput"]) for p in ps), flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--suite", choices=SUITES, default="smoke")
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("--reference", type=Path, help="optional previous release server")
    parser.add_argument("--redis-server", type=Path)
    parser.add_argument("--cpus", type=int, nargs=5, default=[4, 8, 10, 12, 14])
    parser.add_argument("--repeats", type=int)
    opts = parser.parse_args()
    if opts.repeats is None:
        opts.repeats = dict(core=5, output=5, clock=5, holdout=5, feedback=5, smoke=1).get(opts.suite, 3)
    if (opts.repeats < 1 or len(set(opts.cpus)) != 5
            or not set(opts.cpus) <= os.sched_getaffinity(0)):
        parser.error("use positive repeats and five distinct available CPUs")
    tests = select(opts.suite, opts.reference)
    modes = sorted({m for t in tests for m in t.modes})
    if "lmdb" in modes and "lmdb-serve" not in sp.check_output([BIN,"--help"],text=True):
        parser.error("build with --release --features lmdb")
    info = dict(utc=datetime.now(timezone.utc).isoformat(), kernel=platform.release(),
                clocksource=Path("/sys/devices/system/clocksource/clocksource0/current_clocksource").read_text().strip(),
                cpu=next((s.split(":")[1].strip() for s in Path("/proc/cpuinfo").read_text().splitlines()
                          if s.startswith("model name")),platform.machine()),
                filesystem=sp.check_output(["findmnt","-no","FSTYPE","-T",BIN],text=True).strip(),
                cpus=opts.cpus, uid=os.getuid(), repeats=opts.repeats, suite=opts.suite,
                connections=CONNS, miss_every=miss_every(opts.suite), sample_ms=100, tests=[asdict(t) for t in tests],
                arguments={m: MODES[m] for m in modes},
                rustc=sp.check_output(["rustc","--version"],text=True).strip(),
                binary_sha256=digest(BIN))
    if "redis" in modes:
        exe, env = redis_binary(opts.redis_server)
        info["redis"] = sp.check_output([exe, "--version"], env=env, text=True).strip()
        info["redis_sha256"] = digest(exe)
    if "before" in modes:
        info["reference_sha256"] = digest(opts.reference)
    opts.out.mkdir(parents=True,exist_ok=False)
    (opts.out/"environment.json").write_text(json.dumps(info,indent=2)+"\n")
    with tempfile.TemporaryDirectory(dir=BIN.parents[1],prefix="diagnose-") as tmp:
        for rep in range(1, opts.repeats+1):
            for test in tests:
                # Spread each mode around the run order and reverse every other pass.
                modes = test.modes
                shift = (rep-1)*len(modes)//opts.repeats
                order = modes[shift:]+modes[:shift]
                for mode in (order if rep%2 else order[::-1]):
                    measure(opts, Path(tmp), test, mode, rep)
    if info["binary_sha256"] != digest(BIN):
        raise RuntimeError("release binary changed during suite")


if __name__ == "__main__":
    main()
