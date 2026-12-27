#!/usr/bin/env python3
"""Recheck raw transfer measurements and print the comparisons without I/O tests."""
import argparse
import json
from dataclasses import asdict
from pathlib import Path
from statistics import median

from compare_report import save
from diagnose import CONNS, MODES, miss_every, seed, select, validate
from summarize import group, read


def intervals(case):
    """Select phases *within* a trial before taking medians over trials."""
    if case.suite == "feedback" and case.name == "step":
        return [[1], [2], [3], [4, 5]]
    if case.suite == "storage":
        return [[1], [3, 4]]
    if case.suite == "rate":
        return [[i] for i in range(1, len(case.loads))]
    return [list(range(1, len(case.loads)))]


def metrics(run, phases):
    seconds = sum(p["ms"] for p in phases) / 1000
    count = sum(p["offered"] for p in phases)
    total = run["completed"]

    def pct(key):
        return 100 * sum(p[key] for p in phases) / count if count else None

    # Process counters span the entire run, including the first phase.
    def each(key, denominator=total):
        n = run.get(key)
        return n / denominator if n is not None and denominator else None

    worker = None
    if run.get("thread_cpu_us") is not None and total:
        worker = max(0, run["server_cpu_us"] - run["thread_cpu_us"]) / total
    row = dict(
        goodput=sum(p["hits"] + p["misses"] for p in phases) / seconds,
        offered_s=count/seconds, sent_s=sum(p["sent"] for p in phases)/seconds,
        useful_mib_s=sum(p["useful_bytes"] for p in phases)/(1 << 20)/seconds,
        limited_pct=pct("limited"), timeout_pct=pct("timeouts"), late_pct=pct("late"),
        unsent=sum(p["unsent"] for p in phases),
        worst_phase_p99_us=max((p["p99_us"] for p in phases if p["p99_us"] is not None), default=None),
        worst_lag_p99_us=max((p["lag_p99_us"] for p in phases if p["lag_p99_us"] is not None), default=None),
        cpu_us_per_reply=each("server_cpu_us"), worker_us_per_reply=worker,
        user_us_per_reply=each("user_us"), kernel_us_per_reply=each("system_us"),
        mean_queue_us=each("queue_us", run.get("dequeued")),
        mean_hit_us=each("hit_service_us", run.get("hit_completions")),
        read_mib=(run["disk_read_bytes"]/(1 << 20) if run.get("disk_read_bytes") is not None else None),
        resident_before=run["resident_before"], resident_after=run["resident_after"],
    )
    for key in ("sqes", "enters", "polls", "loopback_packets", "voluntary", "involuntary",
                "recv_calls", "output_calls", "grouped_calls", "grouped_frames", "clock_reads"):
        row[key+"_per_reply"] = each(key)
    for key in ("redis_reads", "redis_writes"):
        if key in run:
            row[key + "_per_reply"] = each(key)
    if run.get("poll_ns"):
        for key in ("poll_ns", "recv_ns", "output_ns", "fill_ns", "probe_ns", "submit_ns"):
            row[key+"_per_reply"] = each(key)
    return row


def audit(path):
    info = json.loads((path/"environment.json").read_text())
    if (info["connections"], info["miss_every"], info["sample_ms"]) != (
            CONNS, miss_every(info["suite"]), 100):
        raise ValueError("unexpected workload")
    tests = select(info["suite"], "reference_sha256" in info)
    # Round-trip tuples through JSON to compare to the archived lists.
    if (info["tests"] != json.loads(json.dumps([asdict(t) for t in tests]))
            or info["arguments"] != {m: MODES[m] for t in tests for m in t.modes}):
        raise ValueError(f"{path} has a different schedule or server arguments")
    expected = {}
    for t in tests:
        for mode in t.modes:
            for i in range(1, info["repeats"]+1):
                expected[t.case.name, mode, i] = t
    runs, phases, samples = [group(read(path/(f+".csv")), "case", "mode", "rep")
                             for f in ("runs", "phases", "client")]
    if not expected or not expected.keys() == runs.keys() == phases.keys() == samples.keys():
        raise ValueError(f"{path} is incomplete or contains unexpected cases")
    result = []
    for key, test in expected.items():
        name, mode, rep = key
        c = test.case
        run, = runs[key]
        ps, bins = phases[key], samples[key]
        generators = 1 if c.model == "windows" or c.suite == "storage" else 4
        if (run["seed"], run["bytes"], run["records"], run["deadline_us"],
            run["client_limit"], run["generators"]) != (
                seed(c, rep), c.size, c.records, c.deadline, test.limit, generators):
            raise ValueError(f"mismatched configuration at {key}")
        validate(test, mode, run, run, ps, bins)
        for rows, ms in [(ps, c.ms), (bins, 100)]:
            for i, row in enumerate(rows):
                phase = (i * ms) // c.ms
                if (row["start_ms"], row["ms"], row["phase"], row["load"]) != (
                        i*ms, ms, phase, c.loads[phase]):
                    raise ValueError(f"bad interval at {key}")
                if row["hits"] + row["misses"]:
                    if not 0 <= row["p50_us"] <= row["p99_us"] <= row["p999_us"] < c.deadline:
                        raise ValueError(f"impossible latency at {key}")
        for indices in intervals(c):
            selected = [ps[i] for i in indices]
            result.append(dict(case=name, mode=mode, rep=rep, load=selected[0]["load"],
                               **metrics(run, selected)))
    return result


def summarize(trials):
    rows = []
    for (name, mode, load), rs in group(trials, "case", "mode", "load").items():
        good = [r["goodput"] for r in rs]
        row = dict(case=name, mode=mode, load=load, repeats=len(rs),
                   low=min(good), high=max(good), max_unsent=max(r["unsent"] for r in rs))
        for k in rs[0].keys():
            if k in row or k == "rep":
                continue
            values = [r[k] for r in rs if r[k] is not None]
            row[k] = round(median(values), 6) if values else None
        rows.append(row)
    return rows


def clock_cost(samples):
    """Use one value per run, independently of its thread count."""
    trials = []
    for (readers, rep), rows in group(samples, "readers", "rep").items():
        if sorted(r["thread"] for r in rows) != list(range(readers)):
            raise ValueError("incomplete clock trial")
        ns = median((r["instant_ns"] - r["empty_ns"]) / r["reads"] for r in rows)
        trials.append(dict(readers=readers, rep=rep, ns=ns))
    result = []
    for (readers,), rows in group(trials, "readers").items():
        values = [r["ns"] for r in rows]
        result.append(dict(readers=readers, repeats=len(rows), median_ns=median(values),
                           min_ns=min(values), max_ns=max(values)))
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("directories", type=Path, nargs="+")
    parser.add_argument("--clock-cost", type=Path, help="standalone clock-cost.csv file")
    opts = parser.parse_args()
    if opts.clock_cost:
        for r in clock_cost(read(opts.clock_cost)):
            print(f"{r['readers']} clock readers, {r['repeats']} trials, "
                  f"{r['median_ns']:.1f} ns/read ({r['min_ns']:.1f}–{r['max_ns']:.1f})")
    for path in opts.directories:
        trials = audit(path)
        rows = summarize(trials)
        save(path/"summary.csv", rows)
        print(f"{path}   {len(read(path/'runs.csv'))} verified runs")
        print("case          mode                 load     on time/s       range       CPU µs/reply")
        for r in rows:
            print(f"{r['case']:12}  {r['mode']:18} {r['load']:7,} {r['goodput']:11,.0f} "
                  f" {r['low']:7.0f}–{r['high']:<7.0f} {r['cpu_us_per_reply']:10.2f}")


if __name__ == "__main__":
    main()
