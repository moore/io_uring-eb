#!/usr/bin/env python3
"""Audit admission trials and reproduce all summaries without a server."""
import argparse
import gzip
import json
from pathlib import Path
from statistics import median

from admission import CONNS, PATHS, check_run, definitions, suites
from compare_report import recovery, save
from summarize import group


def read_trials(folder):
    with gzip.open(folder/"trials.jsonl.gz", "rt") as f:
        for raw in f:
            yield json.loads(raw)


def audit(folder):
    env = json.loads((folder/"environment.json").read_text())
    spec = env["suite"]
    if (env["connections"],env["miss_every"],env["sample_ms"]) != (CONNS,20,100):
        raise ValueError("unexpected traffic mix")
    if (env["definitions"] != json.loads(json.dumps(definitions(spec)))
            or env["paths"] != json.loads(json.dumps(PATHS))):
        raise ValueError("different schedule or transfer controls")
    pending = {(job.case.name,path,m.name,rep):(job,m)
               for job in suites(spec) for path in job.paths for m in job.modes
               for rep in range(1,env["repeats"]+1)}
    if not pending:
        raise ValueError("no trials requested")
    for trial in read_trials(folder):
        key = tuple(trial[k] for k in ("case","path","mode","rep"))
        if key not in pending:
            raise ValueError(f"duplicate or unexpected trial {key}")
        job, mode = pending.pop(key)
        if spec == "placement":
            cpu = env["spare_cpu"] if mode.name.endswith("-spare") else env["cpus"][0]
            if (env["spare_cpu"] in env["cpus"] or trial["helper_cpu"] != cpu
                    or trial["reactor_cpu"] != env["cpus"][0] or not 0 < trial["pin_us"] < 100000):
                raise ValueError(f"bad helper placement at {key}")
        if abs(trial["resident_before"] - job.case.warm) > 1:
            raise ValueError(f"unexpected initial page residency at {key}")
        check_run(job,mode,trial)
        yield trial
    if pending:
        raise ValueError(f"missing {len(pending)} trials, starting at {next(iter(pending))}")


def intervals(case):
    if case in ("sweep","verify"):
        return [[1],[2],[3],[4,5]]
    if case in ("short","tight"):
        return [[1],[2],[3]]
    if case in ("cold","resident"):
        return [[1],[3,4]]
    if case == "smoke":
        return [[1]]
    return [[1,2,3]]


def recovery_ms(t):
    # Both peak and recovery may span more than one phase.
    index = {"sweep":6, "verify":6, "short":4, "tight":4}.get(t["case"])
    if index is None:
        return None
    ps = t["phases"]
    return recovery([{},ps[1],{},ps[index]], t["bins"])


def summarize_run(t):
    f = t["server"]
    c, s = f["controller"] or {}, f["stats"]
    completed = s["completed"] - s["rejected"]
    measured = f["service_timed"] and completed
    exits = c.get("total_departures")
    return dict(
        server_cpu_us=f["cpu_us"], elapsed_us=f["elapsed_us"],
        server_cpu_pct=100*f["cpu_us"]/f["elapsed_us"],
        helper_cpu_pct=100*c.get("cpu_us",0)/f["elapsed_us"],
        controller_samples=c.get("samples"), controller_windows=c.get("windows"),
        controller_min=c.get("lowest"), controller_max=c.get("highest"),
        increases=c.get("increases"), decreases=c.get("decreases"), stalls=c.get("stalls"),
        actual_window_us=sum(w["elapsed_us"] for w in f["control_windows"])/c["windows"] if c else None,
        estimated_us=c["total_area_twice_us"]/(2*exits) if exits else None,
        observed_us=s["residence_us"]/completed if measured else None,
        queue_wait_us=s["queue_us"]/s["dequeued"] if s["dequeued"] else None,
        measured_hit_service_us=(s["hit_service_us"]/s["hit_completions"]
                                 if measured and s["hit_completions"] else None),
        reactor_cpu_pct=100*f["usage"]["thread_cpu_us"]/f["elapsed_us"],
        server_clocks=f["clock_reads"],
        clocks_per_received=f["clock_reads"]/s["received"] if s["received"] else None,
        cpu_us_per_completed=f["cpu_us"]/completed if completed else None,
        received=s["received"], admitted=s["admitted"], completed=completed,
        rejected=s["rejected"], dropped_full=s["dropped_full"], limited=s["limited"],
        untimed_drops=s["untimed_drops"], dropped_dispatch=s["dropped_dispatch"],
        dropped_output=s["dropped_output"], max_outstanding=s["max_outstanding"],
        max_queued=s["max_queued"], max_active=s["max_active"], max_reads=s["max_reads"],
        resident_before=t["resident_before"], resident_after=t["resident_after"],
        recovery_ms=recovery_ms(t),
    )


def measure(t, indices):
    rows = [t["phases"][i] for i in indices]
    sec = sum(p["ms"] for p in rows)/1000
    def total(k):
        return sum(p[k] for p in rows)
    good = total("hits")+total("misses")
    offered = total("offered")
    if len({p["load"] for p in rows}) != 1:
        raise ValueError("cannot combine different rates")
    counts = [sum(p["stream_counts"][i] for p in rows) for i in range(CONNS)]
    # Clock origins differ by connection setup. Only include complete control
    # windows inside the approximate cohort boundaries.
    first = rows[0]["start_ms"]*1000
    end = (rows[-1]["start_ms"]+rows[-1]["ms"])*1000
    ws = [w for w in (t["server"]["control_windows"] or [])
          if first <= w["end_us"]-w["elapsed_us"] and w["end_us"] <= end]
    exits = sum(w["exits"] for w in ws)
    time = sum(w["elapsed_us"] for w in ws)
    area = sum(w["area_twice_us"] for w in ws)/2
    # Keep the sampled occupancy as a separate observation when hybrid
    # admission substitutes a direct or carried mean for feedback.
    estimate = sum(w["next_mean_us"] * w["exits"]
                   if w.get("probe", {}).get("use_sample") or w.get("probe", {}).get("carry_us")
                   else w["area_twice_us"]/2 for w in ws)
    def worst(k):
        return max((p[k] for p in rows if p[k] is not None),default=None)
    return dict(load=rows[0]["load"], goodput=good/sec, sent_s=total("sent")/sec,
                hits_s=total("hits")/sec, offered=offered, unsent=total("unsent"),
                limited_pct=100*total("limited")/offered, timeout_pct=100*total("timeouts")/offered,
                late_pct=100*total("late")/offered, rejected_pct=100*total("rejected")/offered,
                p99_us=worst("p99_us"), lag_p99_us=worst("lag_p99_us"),
                weakest_stream_pct=100*min(counts)*CONNS/good if good else None,
                mean_limit=sum(w["limit"]*w["elapsed_us"] for w in ws)/time if time else None,
                avg_outstanding=area/time if time else None, estimate_us=estimate/exits if exits else None,
                pressure_pct=100*sum(w["pressure"] for w in ws)/len(ws) if ws else None)


def aggregate(trials, *keys):
    result = []
    for tags, rows in group(trials,*keys).items():
        entry = dict(zip(keys,tags), repeats=len(rows))
        if "goodput" in rows[0]:
            rates = [r["goodput"] for r in rows]
            entry.update(low=min(rates),high=max(rates),max_unsent=max(r["unsent"] for r in rows))
        if "recovery_ms" in rows[0]:
            entry["recoveries"] = sum(r["recovery_ms"] is not None for r in rows)
        for key in rows[0]:
            if key in keys or key == "rep":
                continue
            data = [r[key] for r in rows if r[key] is not None]
            entry[key] = round(median(data),6) if data else None
        result.append(entry)
    return sorted(result,key=lambda r:tuple(r[k] for k in keys))


def report(folder):
    runs, phases = [], []
    for t in audit(folder):
        tags = {k:t[k] for k in ("case","path","mode","rep")}
        runs.append(tags | summarize_run(t))
        for indices in intervals(t["case"]):
            phases.append(tags | measure(t,indices))
    keys = ("case","path","mode")
    summary = aggregate(phases,*keys,"load")
    save(folder/"runs.csv",runs)
    save(folder/"intervals.csv",phases)
    save(folder/"costs.csv",aggregate(runs,*keys))
    save(folder/"summary.csv",summary)
    print(f"{folder}   {len(runs)} verified trials")
    print("case        path    mode           rate   timely/s    p99 µs    limit   mean µs")
    def num(v):
        return f"{v:8.1f}" if v is not None else "       -"
    for r in summary:
        print(f"{r['case']:10}  {r['path']:6}  {r['mode']:12} {r['load']:7} "
              f"{r['goodput']:10,.0f}  {num(r['p99_us'])} {num(r['mean_limit'])} {num(r['estimate_us'])}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("directories", type=Path, nargs="+")
    for path in parser.parse_args().directories:
        report(path)
