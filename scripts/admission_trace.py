#!/usr/bin/env python3
"""Check time syscalls per thread in private test servers. Never time traced runs."""
import argparse
import json
from pathlib import Path
import re
import subprocess as sp
import tempfile

from admission import PATHS
from batching import digest
from compare import BIN, CONNS, Case, check, native


def verify(opts, root, clock, stage, midpoint=False, busy=False):
    # A short windowed workload keeps the trace manageable even with per-GET clocks.
    hybrid = clock == "hybrid"
    sparse = clock in ("hybrid", "retire") and not busy
    load = 500 if sparse else 16 if busy else 4
    case = Case("rate" if sparse else "window", "clocks", (load,),
                cap=16, ms=2000 if busy else 1200, deadline=1_000_000)
    path = root / f"{clock}-{stage}-{load}-{midpoint}"
    trace = ["strace", "-ff", "-qq", "-o", path, "-e",
             "trace=clock_gettime,gettimeofday,time,accept,accept4,prctl"]
    flags = [*PATHS["batch"], "--clock", clock, "--server-batch", stage,
             "--max-outstanding", "128"]
    # Keep the cap open during the busy trace. The tracer slows each syscall.
    target = case.deadline if busy else 700
    if clock != "receive":
        flags += ["--target-us", str(target), "--initial-limit", "128", "--control-trace"]
    if hybrid or clock == "retire":
        flags.append("--predict-budget")
    if midpoint:
        flags.append("--retire-midpoint")

    def client(addr):
        cmd = ["taskset", "-c", str(opts.cpus[1]), BIN, "bench", "--addr", addr,
               "--connections", str(CONNS), "--rates" if sparse else "--windows", str(case.loads[0]),
               "--phase-ms", str(case.ms),
               "--deadline-us", str(case.deadline), "--require-replies"]
        raw = sp.check_output(cmd, text=True, timeout=20)
        return [json.loads(line) for line in raw.splitlines()]

    rows, s = native(opts, "uring", case, root/"db", client, prefix=trace, extra=flags,
                     full_report=True)
    a = s["stats"]
    check(case, "uring", rows[0], a, [r for r in rows if r["kind"] == "phase"],
          [r for r in rows if r["kind"] == "sample"])
    traces = [p.read_text() for p in root.glob(path.name + ".*")]
    main, = [log for log in traces if len(re.findall(r"accept4?\(.*?AF_INET\b", log)) == CONNS]
    helpers = [log for log in traces if 'PR_SET_NAME, "admission"' in log]
    if (len(helpers) != int(clock in ("hybrid", "admission")) or len(traces) != 1 + len(helpers)
            or a["completed"] != a["received"] or not a["completed"]):
        raise ValueError("missing threads, accepts or verified replies")

    def calls(log):
        return len(re.findall(r"\b(?:clock_gettime|gettimeofday|time)\(", log))

    helper = "".join(helpers)
    ticks = (s["controller"] or {}).get("samples", 0)
    if clock == "retire":
        t = s["retirement"]
        expected = 2*t["drains"] + t["count_windows"] + t["idle_refusals"]
        if (t["midpoint"] != midpoint or not t["drains"] or t["drains"] != a["drains"]
                or calls(main) != expected+1
                or s["clock_reads"] != expected or ticks or calls(helper)):
            raise ValueError("unexpected retirement clocks")
    elif clock != "receive":
        probes = a.get("probe_exits", 0)
        if (bool(probes) != hybrid or probes != a.get("probe_starts", 0)
                or calls(main) != 2*probes + int(hybrid) or s["clock_reads"] != 2*probes
                or not ticks or ticks != len(s["control_windows"])
                or calls(helper) != ticks+1 or helper.count("clock_gettime(CLOCK_MONOTONIC,") != ticks+1):
            raise ValueError(f"unexpected reads: {calls(main)} reactor, {calls(helper)} helper, {ticks} ticks")
    elif calls(main) != s["clock_reads"] + 2 or not s["clock_reads"]:
        # The control additionally timestamps first accept and its shutdown report.
        raise ValueError("control clocks invisible to strace on this host (check vDSO)")
    return dict(clock=clock, server_batch=stage, midpoint=midpoint,
                offering=case.model, load=load, duration_ms=case.ms,
                target_us=target if clock != "receive" else None,
                verified_replies=a["completed"],
                timed_gets=a.get("probe_exits", 0),
                drains=a.get("drains", 0),
                count_windows=(s.get("retirement") or {}).get("count_windows", 0),
                idle_refusals=(s.get("retirement") or {}).get("idle_refusals", 0),
                reactor_syscalls=calls(main), reported_reactor_reads=s["clock_reads"],
                helper_syscalls=calls(helper), ticks=ticks,
                intervals_us=[w["elapsed_us"] for w in (s["control_windows"] or [])])


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--cpus", nargs=2, type=int, default=[4, 8])
    p.add_argument("--out", type=Path)
    opts = p.parse_args()
    with tempfile.TemporaryDirectory(dir=BIN.parents[1]) as tmp:
        root = Path(tmp)
        sp.run([BIN, "build", root/"db"], check=True)
        tests = [verify(opts, root, *mode) for mode in
                 (("receive", "off"), ("admission", "off"), ("admission", "full"),
                  ("hybrid", "off"), ("retire", "off"), ("retire", "off", True),
                  ("retire", "off", True, True))]
    report = dict(binary_sha256=digest(BIN), cpus=opts.cpus, trials=tests,
                  clocksource=Path("/sys/devices/system/clocksource/clocksource0/current_clocksource").read_text().strip())
    print(json.dumps(report, indent=2))
    if opts.out:
        with opts.out.open("x") as output:
            output.write(json.dumps(report, indent=2)+"\n")


if __name__ == "__main__":
    main()
