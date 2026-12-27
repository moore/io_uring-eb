#!/usr/bin/env python3
"""Replay and audit the batching experiment. No sockets or database needed."""
import argparse
import gzip
import json
from pathlib import Path
from statistics import median
import tempfile

from admission_report import aggregate, measure
from batching import BACKENDS, CONNS, definitions, schedule, validate
from compare_report import recovery, save

RECOVERY_CASES = ("recovery", "holdout_burst")


def audit(directory):
    env = json.loads((directory/"environment.json").read_text())
    if (env["tests"] != definitions(env["suite"]) or env["connections"] != CONNS
            or len(set(env["cpus"])) != 5 or env["sample_ms"] != 100 or env["miss_every"] != 20
            or not set(env["backends"]) <= set(BACKENDS) or env["repeats"] < 1):
        raise ValueError("unexpected benchmark configuration")
    jobs = schedule(argparse.Namespace(**env))
    with gzip.open(directory/"trials.jsonl.gz", "rt") as f:
        for (test, policy, engine, rep), line in zip(jobs, f, strict=True):
            t = json.loads(line)
            if (t["engine"], t["rep"]) != (engine, rep):
                raise ValueError("unexpected trial order or missing repetition")
            validate(test, policy, t, env["seed"]+rep)
            yield t


def indices(t):
    case = t["case"]
    if case in RECOVERY_CASES:
        return [2, 3]
    if case in ("cold", "resident"):
        return [0, 1]
    if case in ("stall", "fair", "smoke"):
        return [1]
    return [1, 2, 3]


def summarize(t, which=None):
    c, server, phases = t["client"], t["server"], t["phases"]
    native = t["engine"] == "uring"
    if which is None:
        which = indices(t)
    ps = [phases[i] for i in which]
    # Same post-warmup controller intervals and timing conventions as admission.py.
    measured = measure(t if native else dict(t, server={"control_windows": None}), which)
    stats = server["stats"] if native else server
    tag = {k:t[k] for k in ("case", "engine", "policy", "rep")}
    sec = sum(p["ms"] for p in ps)/1000
    def total(k):
        return sum(p[k] for p in ps)
    def timings(k):
        return [r[k] for r in ps if r[k] is not None]
    times = timings("p50_us")
    queued = total("queued")
    completed = stats["completed"]
    server_cpu = server["cpu_us"] if native else server["server_cpu_us"]
    counts = [sum(r["stream_counts"][i] for r in ps) for i in range(CONNS)]
    restart = None
    if t["case"] in RECOVERY_CASES:
        restart = recovery([{},phases[1],{},phases[4]], t["bins"])
    return dict(**tag, **measured,
                p50_us=median(times) if times else None, p999_us=max(timings("p999_us"), default=None),
                useful_mib_s=total("useful_bytes")/sec/(1<<20),
                # Within these scheduled starts, only transmitted, unanswered
                # requests can time out without being late or unsent.
                unanswered_pct=100*(total("timeouts")-total("late")-total("unsent"))/total("offered"),
                queued=queued, queue_expired=total("queue_expired"),
                client_queue_us=total("queue_ns")/queued/1000 if queued else None,
                queue_p99_us=max(timings("queue_p99_us"), default=None),
                first_s=counts[0]/sec, other_min_s=min(counts[1:])/sec,
                others_s=sum(counts[1:])/sec,
                end_first_s=phases[-1]["stream_counts"][0]*1000/phases[-1]["ms"],
                recovery_ms=restart,
                # Counters below cover the entire run, including warmup and drain.
                received=stats["received"], completed=completed,
                request_writes=c["request_writes"],
                gets_per_write=stats["received"]/c["request_writes"] if c["request_writes"] else None,
                grouped_pct=100*c["grouped_gets"]/stats["received"] if stats["received"] else None,
                peak_live=c["peak_live_per_stream"], peak_total=c["peak_live_total"],
                peak_waiting=c["peak_waiting_per_stream"], unanswered=c["unanswered"],
                partial_writes=c["partial_writes"], blocked_writes=c["blocked_writes"],
                client_cpu_us=c["cpu_us"], server_cpu_us=server_cpu,
                server_us_per_reply=server_cpu/completed if completed else None,
                server_queue_us=(stats["queue_us"]/stats["dequeued"]
                                 if server.get("queue_timed", True) and stats.get("dequeued") else None),
                max_outstanding=stats.get("max_outstanding"), dropped_full=stats.get("dropped_full"),
                dropped_dispatch=stats.get("dropped_dispatch"), dropped_output=stats.get("dropped_output"),
                resident_before=t["resident_before"], resident_after=t["resident_after"])


def report(directory, dest):
    rows = [summarize(t) for t in audit(directory)]
    if not rows:
        raise ValueError("empty suite")
    save(dest/"runs.csv", rows)
    summary = aggregate(rows, "case", "engine", "policy")
    save(dest/"summary.csv", summary)
    return summary


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("folders", type=Path, nargs="+")
    p.add_argument("--check", action="store_true", help="Verify existing CSVs without changing them.")
    args = p.parse_args()
    for folder in args.folders:
        if args.check:
            with tempfile.TemporaryDirectory() as tmp:
                copy = Path(tmp)
                rows = report(folder, copy)
                for name in ("summary.csv", "runs.csv"):
                    if (folder/name).read_bytes() != (copy/name).read_bytes():
                        raise ValueError(f"{folder}/{name} does not match the raw measurements")
        else:
            rows = report(folder, folder)
        print(folder, sum(r["repeats"] for r in rows), "validated trials")


if __name__ == "__main__":
    main()
