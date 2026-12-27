#!/usr/bin/env python3
"""Run matched admission trials on private loopback sockets and immutable files."""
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
import time

from compare import check
from experiment import BIN, CONNS, Case, STORAGE, counters, prepare, residency, validate

PATHS = {
    "splice": (),
    "batch": ("--transfer", "buffer", "--write-mode", "direct", "--writes", "batch", "--no-pipe-probe"),
}
SWEEP = (20000, 20000, 60000, 100000, 150000, 150000, 20000, 20000)
BRIEF = (20000, 20000, 60000, 100000, 20000, 20000)


@dataclass(frozen=True)
class Mode:
    name: str
    peer: int = 16
    cap: int = 128
    target: int = 0
    initial: int = 32
    interval: int = 4000
    clock: str = "policy"
    reject: bool = False
    fair: bool = False

    def args(self):
        args = ["--per-connection", str(self.peer), "--clock", self.clock]
        if self.cap:
            args += ["--max-outstanding", str(self.cap)]
        if self.target:
            args += ["--target-us", str(self.target), "--initial-limit", str(self.initial)]
            if self.clock != "retire":
                args += ["--control-us", str(self.interval)]
            args.append("--control-trace")
        if self.reject:
            args.append("--reject-overload")
        if self.fair:
            args.append("--fair-share")
        return args


AUTO = Mode("adaptive", target=700)
RECV = replace(AUTO, name="receive", clock="receive")
TICK = replace(AUTO, name="sampled", clock="sampled")
FAST = replace(TICK, name="faster-tick", interval=1000)
FOUR = Mode("per4", peer=4, cap=0)
WIDE = Mode("per16", cap=0)
GLOBAL = Mode("fixed32", cap=32)
EARLY = Mode("early4", peer=4)
MAIN = (FOUR, WIDE, EARLY, GLOBAL, Mode("fixed64", cap=64), Mode("fixed128"),
        AUTO, RECV, TICK, replace(AUTO, name="reject", reject=True))
MEASURE = (replace(AUTO, name="timed", clock="precise"), AUTO,
           replace(AUTO, name="start8", initial=8), replace(AUTO, name="start128", initial=128),
           replace(AUTO, name="target300", target=300), replace(AUTO, name="target1100", target=1100),
           RECV, TICK, FAST)
SHORT = (Mode("per2", peer=2, cap=0), FOUR, GLOBAL,
         *(replace(m, target=175) for m in (AUTO, RECV, TICK, FAST)))
FAIR = replace(AUTO, name="fair", fair=True)
FAIR_RECV = replace(RECV, name="fair-receive", fair=True)
VERIFY = (EARLY, GLOBAL, Mode("fixed64", cap=64), AUTO, FAIR,
          replace(EARLY, name="early4-recv", clock="receive"),
          *(Mode(f"recv{n}", cap=n, clock="receive") for n in (32, 64, 96)),
          RECV, FAIR_RECV, TICK, replace(TICK, name="fair-sampled", fair=True))


@dataclass(frozen=True)
class Workload:
    case: Case
    modes: tuple
    live: int = 0
    paths: tuple = tuple(PATHS)


def suites(suite):
    def case(name, loads, **kwargs):
        return Case("admission", name, loads, ms=500, **kwargs)
    if suite == "smoke":
        return [Workload(Case("admission", "smoke", (20000, 100000, 20000), ms=200),
                         (FOUR, GLOBAL, AUTO, RECV, TICK, MAIN[-1]))]
    if suite == "sweep":
        return [Workload(case("sweep", SWEEP), MAIN)]
    if suite == "calibration":
        return [Workload(case("steady", (rate,)*4), MEASURE, paths=(path,))
                for path, rate in zip(PATHS, (100000, 150000))]
    if suite == "short":
        return [Workload(case("short", BRIEF, deadline=500), SHORT)]
    if suite == "storage":
        return [Workload(case(name, STORAGE, records=131072, warm=warm),
                         (FOUR, WIDE, GLOBAL, AUTO, RECV, TICK))
                for name, warm in (("cold", 0), ("resident", 100))]
    if suite == "pressure":
        return [Workload(case("live4" if live else "open", (300000,)*4),
                         (FOUR, EARLY, GLOBAL, AUTO, RECV, TICK), live) for live in (0, 4)]
    if suite == "validation":
        return [Workload(case("verify", SWEEP), VERIFY)]
    if suite == "edges":
        return [Workload(case("light", (20000,)*4), (MEASURE[0],)),
                Workload(case("tight", BRIEF, deadline=500),
                         tuple(replace(m, target=175) for m in (AUTO, FAIR, RECV, FAIR_RECV)))]
    if suite == "placement":
        paired = (MEASURE[0], replace(MEASURE[0], name="timed-spare"))
        return [Workload(case("pin-light", (20000,)*4), paired),
                *[Workload(case("pin-mid", (rate,)*4), paired, paths=(path,))
                  for path, rate in zip(PATHS, (40000, 60000))],
                *[Workload(case("pin-busy", (rate,)*4),
                           (*paired, RECV, replace(RECV, name="receive-spare")), paths=(path,))
                  for path, rate in zip(PATHS, (100000, 150000))]]
    raise ValueError(f"unknown workload {suite}")


def definitions(suite):
    result = []
    for job in suites(suite):
        for path in job.paths:
            row = dict(path=path, **asdict(job))
            for mode in row["modes"]:
                # Archives created before the sharing experiment omit this key.
                if not mode["fair"]:
                    del mode["fair"]
            result.append(row)
    return result


def trial_seed(case, rep):
    if case.name.startswith("pin-"):
        return 341 + rep
    return (141 if case.name in ("verify", "light", "tight") else 41) + rep


def pinned_client(server, client, timeout, cpu):
    """Place only our new private server's helper during client warmup."""
    directory = Path(f"/proc/{server.pid}/task")
    reactor = os.sched_getaffinity(server.pid)
    start = time.monotonic_ns()
    with sp.Popen(client, stdout=sp.PIPE, text=True) as bench:
        try:
            while server.poll() is None and bench.poll() is None:
                for task in directory.iterdir():
                    try:
                        if (task/"comm").read_text().strip() != "admission":
                            continue
                    except FileNotFoundError:
                        continue
                    tid = int(task.name)
                    if tid == server.pid or os.sched_getaffinity(tid) != reactor:
                        raise RuntimeError("unexpected sampler affinity")
                    os.sched_setaffinity(tid, {cpu})
                    if os.sched_getaffinity(tid) != {cpu} or os.sched_getaffinity(server.pid) != reactor:
                        raise RuntimeError("could not place helper independently")
                    us = (time.monotonic_ns() - start)//1000
                    if us >= 100000:
                        raise RuntimeError("helper placement took too long")
                    output, _ = bench.communicate(timeout=timeout)
                    if bench.returncode:
                        raise RuntimeError("placement benchmark failed")
                    return output, dict(helper_cpu=cpu, reactor_cpu=next(iter(reactor)), pin_us=us)
                if time.monotonic_ns() - start >= 100000000:
                    break
                time.sleep(.0002)
            raise RuntimeError("server did not create its helper in time")
        finally:
            if bench.poll() is None:
                bench.terminate()


def check_feedback(mode, ctrl, hist):
    """Replay the policy from the trace. A stalled stream's share is not logged."""
    target = mode.target
    limit = lo = hi = mode.initial
    increases = decreases = stalls = stalled_us = 0
    for h in hist:
        elapsed, count, area = h["elapsed_us"], h["exits"], h["area_twice_us"]
        if elapsed <= 0 or count < 0 or area < 0 or h["limit"] != limit:
            raise ValueError("invalid feedback inputs")
        mean = area // (2*count) if count else None
        probe = h.get("probe", {})
        if probe.get("carry_us") is not None:
            mean = probe["carry_us"]
            area = 2*mean*count
        elif probe.get("use_sample"):
            sample = probe["sample"]
            mean = sample["sum_us"] // sample["count"]
            area = 2*mean*count
        if "next_mean_us" in h and h["next_mean_us"] != mean:
            raise ValueError("feedback estimate disagrees with measured counters")
        pressure = h["pressure"]
        expected = limit
        stalled_us = stalled_us + elapsed if area and not count else 0
        if stalled_us >= target:
            stalls += 1
            stalled_us = 0
            # The exceptional reserve can raise the floor to one more than
            # the largest peer. Its exact occupancy is outside this trace.
            floor = (limit + 1)//2
            if not floor <= h["next_limit"] <= min(mode.cap, max(floor, mode.peer + 1)):
                raise ValueError("invalid stall contraction")
            expected = h["next_limit"]
        elif count and mean > target + target//10 and (pressure or area >= limit*elapsed):
            expected = max((limit + 1)//2, min(limit-1, count*target//elapsed))
        elif count and pressure and mean < target - target//10:
            expected = min(mode.cap, limit + max(1, limit//16))
        if expected != h["next_limit"]:
            raise ValueError("recorded control decision disagrees with window")
        increases += expected > limit
        decreases += expected < limit
        limit = expected
        lo, hi = min(lo, limit), max(hi, limit)
    expected = dict(lowest=lo, highest=hi, increases=increases, decreases=decreases,
                    stalls=stalls, last_mean_us=mean, last_elapsed_us=elapsed,
                    last_departures=count, limit=limit)
    if ctrl is not None and any(ctrl[k] != v for k, v in expected.items()):
        raise ValueError("control summary disagrees with decisions")


def check_retirement(mode, final):
    """Check every captured boundary plus totals for the full run."""
    ctrl, t, stats = final["controller"], final["retirement"], final["stats"]
    trace, n = t["trace"], stats["admitted"]
    drains, full, k = t["drains"], t["count_windows"], t["interval_gets"]
    audit = mode.residence_audit
    checked = getattr(mode, "sample_audit", False)
    midpoint = getattr(mode, "midpoint", False)
    release_area = t.get("release_area_twice_us")
    cohort_area = t.get("cohort_area_twice_us")
    cohort = audit or midpoint or cohort_area is not None
    override = getattr(mode, "idle_reset_us", None)
    if "idle_reset_us" in t or override is not None:
        if t.get("idle_reset_us") != (override or min(100_000, mode.target)):
            raise ValueError("unexpected idle forecast lifetime")
    sampled, shared = stats["probe_exits"], t.get("shared_probe_reads", 0)
    reads = (2*n if audit else 2*drains + full) + t["idle_refusals"]
    reads += 2*sampled - shared
    if (final.get("sample_audit", False) != checked or audit and checked
            or t.get("midpoint", False) != midpoint
            or "midpoint" in t and (release_area is not None) != checked
            or ("cohort_area_twice_us" in t or midpoint) and (cohort_area is not None) != checked
            or cohort_area is not None and not (
                ctrl["total_area_twice_us"] <= cohort_area <= 2*t["busy_us"]*mode.cap)
            or not 0 <= shared <= min(2*sampled, 2*drains+full)
            or stats["probe_starts"] != sampled
            or checked and not n//256 <= sampled <= (n+255)//256
            or not checked and sampled):
        raise ValueError("invalid diagnostic sample accounting")
    if release_area is not None:
        decision_area = ctrl["total_area_twice_us"]
        # Rounding each area down can change twice the midpoint minus
        # its two endpoints by at most one unit per window.
        if (not 0 < release_area <= decision_area or not midpoint and release_area != decision_area
                or midpoint and abs(2*decision_area-release_area-cohort_area) > ctrl["windows"]):
            raise ValueError("admission mean disagrees with depth diagnostics")
    if (final["clock"] != "retire" or final["predict_budget"] != mode.predict
            or final["control_windows"] is not None or final["clock_reads"] != reads
            or final["elapsed_us"] is not None or final["queue_timed"] or final["service_timed"]
            or final["residence_audit"] != audit or stats["audit_exits"] != (n if audit else 0)
            or (t["audit_absolute_us"] is not None) != audit
            or (t["cohort_absolute_us"] is not None) != audit
            or not audit and stats["audit_us"] or not mode.predict and stats["infeasible"]
            or not 0 <= t["idle_refusals"] <= stats["infeasible"]
            or stats["dropped_dispatch"] or stats["dropped_output"]
            or ctrl["cpu_us"] or ctrl["samples"] or ctrl["stalls"]
            or ctrl["target_us"] != mode.target or ctrl["ceiling"] != mode.cap
            or ctrl["initial"] != mode.initial or final["limit"] != ctrl["limit"]
            or not 1 <= ctrl["lowest"] <= ctrl["limit"] <= ctrl["highest"] <= mode.cap
            or k != 10_000 or ctrl["windows"] != drains + full
            or ctrl["total_departures"] != n or t["count_exits"] != full*k
            or stats["drains"] != drains or not 1 <= drains <= n - full*k <= drains*k
            or not 1 <= t["max_exits"] <= k or not n <= t["depth_sum"] <= n*mode.cap
            or not 0 < t["busy_us"] <= t["limit_us"] <= t["busy_us"]*mode.cap
            or len(trace) != min(256, ctrl["windows"])):
        raise ValueError("invalid retirement or clock totals")
    previous, remaining = 0, 0
    for h in trace:
        count, depth = h["exits"], h["depth_sum"]
        if (not 1 <= count <= k or not count <= depth <= mode.cap*count
                or not 0 <= h["remaining"] < mode.cap or h["remaining"] and count != k
                or h["end_us"] < previous
                or remaining and h["elapsed_us"] != max(1, h["end_us"]-previous)
                or (h["audit_us"] is not None) != audit or (h["cohort_sum"] is not None) != cohort
                or cohort and not depth <= h["cohort_sum"] <= mode.cap*count):
            raise ValueError("inconsistent retirement boundary")
        other = h["cohort_sum"] if midpoint else depth
        if h["area_twice_us"] != (depth+other)*h["elapsed_us"]//count:
            raise ValueError("retirement estimate does not match release depths")
        previous, remaining = h["end_us"], h["remaining"]
    complete = len(trace) == ctrl["windows"]
    if cohort_area is not None:
        traced = sum(2*h["cohort_sum"]*h["elapsed_us"]//h["exits"] for h in trace)
        if traced > cohort_area or complete and traced != cohort_area:
            raise ValueError("grouped depth disagrees with captured retirements")
    if release_area is not None:
        traced = sum(2*h["depth_sum"]*h["elapsed_us"]//h["exits"] for h in trace)
        if traced > release_area or complete and traced != release_area:
            raise ValueError("individual depth disagrees with captured retirements")
    if complete and (remaining or sum(h["exits"] for h in trace) != n
                     or sum(h["elapsed_us"] for h in trace) != t["busy_us"]
                     or sum(h["area_twice_us"] for h in trace) != ctrl["total_area_twice_us"]):
        raise ValueError("incomplete retirement trace")
    check_feedback(mode, ctrl if complete else None, trace)


def check_probes(mode, final):
    """Replay the spare capacity test, sample plan and reactor clock accounting."""
    a = final["stats"]
    audit = mode.residence_audit
    expected = a["admitted"] if audit else a["probe_starts"]
    if (final["residence_audit"] != audit or a["audit_exits"] != (expected if audit else 0)
            or final["clock_reads"] != 2*expected or a["probe_starts"] != a["probe_exits"]
            or not 0 <= a["probe_exits"] <= a["admitted"] or a["drains"] > a["admitted"]
            or not audit and a["audit_us"]):
        raise ValueError("hybrid clock accounting disagrees")
    last_fresh = None
    # The first calibration build discarded all interrupted samples.
    revised = any("carry_us" in h["probe"] for h in final["control_windows"])
    stride = int(revised)
    allowance, drains = 64*stride, 0
    for h in final["control_windows"]:
        p = h["probe"]
        n, d = h["exits"], p["drains"]
        drains += d
        spare = not h["pressure"] and d > 0 and d*h["limit"] >= n
        idle = revised and not n and not h["area_twice_us"] and not h["pressure"]
        next_stride = max(1, (n+31)//32) if spare or idle else 0
        measured = p["sample"]["count"]
        raw = h["area_twice_us"] // (2*n) if n else None
        use = bool(n and measured and (spare or (revised and not raw and measured >= 8)))
        fresh = p["sample"]["sum_us"] // measured if use else raw
        if revised:
            carry = last_fresh if fresh == 0 else None
            if "carry_us" not in p or carry != p["carry_us"]:
                raise ValueError("invalid carried estimate")
            last_fresh = fresh or None
        if (d < 0 or stride != p["stride"] or p["next_stride"] != next_stride
                or p["use_sample"] != use or (p["audit"] is not None) != audit):
            raise ValueError("hybrid sample policy mismatch")
        allowance += 64*bool(next_stride)
        stride = next_stride
    if a["probe_starts"] > allowance or drains > a["drains"]:
        raise ValueError("probe allowance or drain count exceeded")
    for name, prefix in [("sample", "probe"), ("audit", "audit")]:
        if name == "audit" and not audit:
            continue
        measured = [h["probe"][name] for h in final["control_windows"]]
        if (any(p["count"] < 0 or p["sum_us"] < 0 or not p["count"] and p["sum_us"] for p in measured)
                or sum(p["count"] for p in measured) > a[prefix+"_exits"]
                or sum(p["sum_us"] for p in measured) > a[prefix+"_us"]):
            raise ValueError("unmatched residence measurements")


def check_counter_windows(mode, final):
    """Check each pair of boundary samples and the permitted reactor clocks."""
    stats, ctrl = final["stats"], final["controller"]
    predict = getattr(mode, "predict", False)
    if mode.clock == "hybrid":
        check_probes(mode, final)
    elif final["clock_reads"] or any("probe" in w for w in final["control_windows"]):
        raise ValueError("unexpected reactor clocks")
    if (final["clock"] != mode.clock or final["queue_timed"]
            or final.get("predict_budget", False) != predict
            or not predict and stats["infeasible"]
            or final["elapsed_us"] is not None or final["service_timed"]
            or any(stats[k] is not None for k in
                   ("queue_us", "max_queue_us", "hit_service_us", "residence_us", "completed_late"))
            or any(stats[k] for k in ("dropped_dispatch", "dropped_output",
                                      "recv_ns", "fill_ns", "output_ns", "poll_ns", "probe_ns", "submit_ns"))
            or ctrl["samples_per_window"] != 1 or ctrl["samples"] != ctrl["windows"]
            or ctrl["sample_interval_us"] != 100_000 or mode.interval != 100_000):
        raise ValueError("unexpected timing in admission-only mode")
    previous, end = None, 0
    for w in final["control_windows"]:
        a, b = w["occupancy"]
        dt = w["elapsed_us"]
        if (not 0 <= a <= mode.cap or not 0 <= b <= mode.cap
                or previous is not None and previous != a
                or not 100_000 <= dt <= w["end_us"] - end <= dt+1
                or (a+b)*dt != w["area_twice_us"] or w["exits"]+b < a):
            raise ValueError("inconsistent admission-only occupancy or cadence")
        previous, end = b, w["end_us"]


def check_run(work, mode, trial, *, expected_seed=None):
    case = replace(work.case, cap=mode.peer)
    client, final = trial["client"], trial["server"]
    ps, samples = trial["phases"], trial["bins"]
    stats = final["stats"]
    validate(case, samples, ps, final)
    check(case, "uring", client, stats, ps, samples, live_cap=work.live)
    if expected_seed is None:
        expected_seed = trial_seed(case, trial["rep"])
    if (trial["seed"] != expected_seed or len(ps) != len(case.loads)
            or final["outstanding"] or stats["max_outstanding"] > (mode.cap or CONNS*mode.peer)
            or stats["untimed_drops"] > stats["dropped_full"]
            or final["transfer"]["sqes"] != final["transfer"]["cqes"]
            or final["service_timed"] != (mode.clock == "precise")):
        raise ValueError("invalid cap, workload, drain or completion count")
    if client["verified_hits"] + client["verified_misses"] + stats["rejected"] != stats["completed"]:
        raise ValueError("frame type totals disagree")
    if (stats["admitted"] != stats["dequeued"]
            or stats["overload_replies"] and not mode.reject
            or stats["received"] != sum(stats[k] for k in (
                "admitted", "overload_replies", "dropped_full", "infeasible", "expired_on_arrival"))):
        raise ValueError("invalid admission accounting")
    for rows, ms in ((ps, case.ms), (samples, 100)):
        for i, row in enumerate(rows):
            if (row["start_ms"], row["phase"], row["ms"]) != (ms*i, ms*i//case.ms, ms):
                raise ValueError("bad time interval")
            if row["hits"] + row["misses"] and not (
                    0 <= row["p50_us"] <= row["p99_us"] <= row["p999_us"] < case.deadline):
                raise ValueError("invalid latency")
    for p in ps:
        if len(p["stream_counts"]) != CONNS or sum(p["stream_counts"]) != p["hits"]+p["misses"]:
            raise ValueError("missing or invalid per-stream counters")
    ctrl = final["controller"]
    hist = final["control_windows"]
    if not mode.target:
        if ctrl or hist or final["limit"] != (mode.cap or None):
            raise ValueError("unexpected controller")
        return
    if mode.clock == "retire":
        check_retirement(mode, final)
        return
    counter = mode.clock in ("admission", "hybrid")
    if counter:
        check_counter_windows(mode, final)
    samples = 1 if counter else 8
    if (not hist or ctrl["windows"] != len(hist) or ctrl["samples"] // samples != len(hist)
            or ctrl.get("samples_per_window", samples) != samples
            or ctrl.get("sample_interval_us", mode.interval//samples) != mode.interval//samples
            or ctrl["cpu_us"] > final["cpu_us"] or ctrl["target_us"] != mode.target
            or ctrl["ceiling"] != mode.cap or ctrl["initial"] != mode.initial
            or sum(h["exits"] for h in hist) != ctrl["total_departures"]
            or sum(h["area_twice_us"] for h in hist) != ctrl["total_area_twice_us"]
            or ctrl["total_departures"] > stats["admitted"]):
        raise ValueError("controller telemetry disagrees")
    previous, limit = 0, mode.initial
    for h in hist:
        if not (h["limit"] == limit and 1 <= h["next_limit"] <= mode.cap
                and previous < h["end_us"] and (counter or h["end_us"] <= final["elapsed_us"])
                and 0 < h["elapsed_us"] <= h["end_us"]-previous + 1
                and 0 <= h["area_twice_us"] <= 2*mode.cap*h["elapsed_us"]):
            raise ValueError("window chronology or bounds violated")
        previous, limit = h["end_us"], h["next_limit"]
    if not (limit == ctrl["limit"] == final["limit"]):
        raise ValueError("final limit mismatch")
    check_feedback(mode, ctrl, hist)


def run(opts, root, job, path, mode, rep):
    c = job.case
    tag = f"{rep}/{opts.repeats} {c.name:10} {path:6} {mode.name:12}"
    dims = ["--records", str(c.records), "--bytes", str(c.size)]
    directory = root/f"db-{c.records}-{c.size}"
    if not directory.exists():
        sp.run([BIN, "build", directory, *dims], check=True)
    data = directory/"records.bin"
    before = prepare(data, c.warm)
    if abs(before - c.warm) > 1:
        raise ValueError(f"expected {c.warm}% resident; got {before}%")
    command = ["taskset", "-c", str(opts.cpus[0]), BIN, "serve", directory, "--clients", str(CONNS),
               "--addr", "127.0.0.1:0", *PATHS[path], *mode.args()]
    seed = trial_seed(c, rep)
    with sp.Popen(command, stdout=sp.PIPE, text=True) as server:
        try:
            first = server.stdout.readline()
            if not first:
                raise RuntimeError(f"{tag} failed to start")
            address = json.loads(first)["listen"]
            client = ["taskset", "-c", ",".join(map(str, opts.cpus[1:])), BIN, "bench",
                      "--addr", address, "--connections", str(CONNS), "--generators", str(len(opts.cpus)-1),
                      "--phase-ms", str(c.ms), "--deadline-us", str(c.deadline), "--seed", str(seed),
                      "--rates", ",".join(map(str, c.loads)), "--stream-counts", *dims]
            if job.live:
                client.extend(["--max-live", str(job.live)])
            start = counters(data)
            timeout = c.ms*len(c.loads)/1000+20
            placement = {}
            if opts.suite == "placement":
                cpu = opts.spare_cpu if mode.name.endswith("-spare") else opts.cpus[0]
                raw, placement = pinned_client(server, client, timeout, cpu)
            else:
                raw = sp.check_output(client, text=True, timeout=timeout)
            output, _ = server.communicate(timeout=10)
            if server.returncode:
                raise RuntimeError(f"{tag} failed with {server.returncode}")
            delta = {k:v-start[k] for k,v in counters(data).items()}
        finally:
            if server.poll() is None:
                server.terminate()
    rows = [json.loads(s) for s in raw.splitlines()]
    final = json.loads(output)
    ps = [r for r in rows if r["kind"] == "phase"]
    trial = dict(case=c.name, path=path, mode=mode.name, rep=rep, seed=seed, client=rows[0],
                 server=final, phases=ps, bins=[r for r in rows if r["kind"] == "sample"],
                 resident_before=before, resident_after=residency(data), io=delta, **placement)
    check_run(job, mode, trial)
    print(tag, *(round(p["goodput"]) for p in ps), flush=True)
    return trial


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--suite", choices=("smoke","sweep","calibration","short","storage","pressure",
                                             "validation","edges","placement"),
                        default="smoke")
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("--cpus", type=int, nargs=5, default=[4, 8, 10, 12, 14])
    parser.add_argument("--spare-cpu", type=int, default=6, help="extra CPU for the placement check only")
    parser.add_argument("--repeats", type=int)
    opts = parser.parse_args()
    if opts.repeats is None:
        opts.repeats = {"smoke":1, "sweep":5}.get(opts.suite, 3)
    if (opts.repeats < 1 or len(set(opts.cpus)) != 5 or not set(opts.cpus) <= os.sched_getaffinity(0)):
        parser.error("use positive repeats and five distinct available CPUs")
    def digest():
        return hashlib.sha256(BIN.read_bytes()).hexdigest()
    info = dict(utc=datetime.now(timezone.utc).isoformat(), kernel=platform.release(),
                clocksource=Path("/sys/devices/system/clocksource/clocksource0/current_clocksource").read_text().strip(),
                cpu=next(s.split(":")[1].strip() for s in Path("/proc/cpuinfo").read_text().splitlines()
                         if s.startswith("model name")), cpus=opts.cpus, uid=os.getuid(),
                filesystem=sp.check_output(["findmnt","-no","FSTYPE","-T",BIN],text=True).strip(),
                repeats=opts.repeats, suite=opts.suite, connections=CONNS, miss_every=20, sample_ms=100,
                definitions=definitions(opts.suite), paths=PATHS, binary_sha256=digest(),
                rustc=sp.check_output(["rustc","--version"],text=True).strip())
    if opts.suite == "placement":
        if opts.spare_cpu in opts.cpus or opts.spare_cpu not in os.sched_getaffinity(0):
            parser.error("placement requires one additional available CPU")
        info["spare_cpu"] = opts.spare_cpu
    opts.out.mkdir(parents=True,exist_ok=False)
    (opts.out/"environment.json").write_text(json.dumps(info,indent=2)+"\n")
    with tempfile.TemporaryDirectory(dir=BIN.parents[1],prefix="admission-") as tmp:
        for rep in range(1,opts.repeats+1):
            for job in suites(opts.suite):
                for path in (job.paths if rep%2 else job.paths[::-1]):
                    shift = (rep-1)*len(job.modes)//opts.repeats
                    modes = job.modes[shift:]+job.modes[:shift]
                    for m in (modes if rep%2 else modes[::-1]):
                        trial = run(opts,Path(tmp),job,path,m,rep)
                        with gzip.open(opts.out/"trials.jsonl.gz","at") as archive:
                            archive.write(json.dumps(trial,separators=(",",":"))+"\n")
    if digest()!=info["binary_sha256"]:
        raise RuntimeError("executable changed during experiment")


if __name__ == "__main__":
    main()
