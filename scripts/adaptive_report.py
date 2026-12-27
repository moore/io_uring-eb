#!/usr/bin/env python3
"""Audit both control loops and generate reproducible client experiment tables."""
import argparse
from collections import defaultdict
from pathlib import Path
from statistics import median
import tempfile

from adaptive_client import ADAPTIVE, DEFAULTS, LIMITS, SHORT, audit
from admission_report import aggregate, measure
from batching_report import summarize
from compare_report import recovery, save
from summarize import group

POLICIES = {p.name:p for p in (*DEFAULTS, SHORT, *LIMITS, *ADAPTIVE)}
LONG = ("long200","confirm200","confirm60","limits200","cap200","cap60","server200")
RAMPS = ("steps","capsteps")
CHANGES = (*RAMPS,"burst")
GOAL = 175000


def intervals(t):
    # Cohorts are assigned at the original scheduled start, including losses.
    case = t["case"]
    if case in RAMPS:
        return {"light":[1,2],"medium":[3],"ramp":[4],"busy":[5],"overload":[6,7],
                "return":[8],"settled":[9],"idle":[10,11]}
    if case == "burst":
        return {"before":[1],"overload":[2,3],"return":[4],"settled":[5]}
    if case == "smoke":
        return {"busy":[1],"overload":[2],"return":[3]}
    return {"steady":list(range(1,len(t["phases"])))}


def recovery_ms(t):
    base, step = (2,8) if t["case"] in RAMPS else (1,4)
    ps=t["phases"]
    stop=ps[step]["start_ms"]+1000
    return recovery([{},ps[base],{},ps[step]],[b for b in t["bins"] if b["start_ms"]<stop])


def trace_intervals(t):
    for lane in t["client"].get("client_trace",[]):
        start = 0
        for w in lane["windows"]:
            yield start, w["end_ns"], w
            start = w["end_ns"]


def control_means(t, start, end, policy=None):
    """Use intervals fully inside the cohort. The final drain never contributes."""
    dt = live = width = changes = sent = writes = 0
    for a,b,w in trace_intervals(t):
        if a < start*1_000_000 or b > end*1_000_000:
            continue
        dt += b-a
        live += w["pace"]["live"]*(b-a)
        width += w["pace"]["batch"]*(b-a)
        changes += w["pace"] != w["next"]
        sent += w["sent"]
        writes += w["writes"]
    p = policy or POLICIES[t["policy"]]
    if not dt and "--adaptive-client" in p.args():
        return dict(client_limit=None,group_limit=None,changes_s=None,observed_group=None)
    return dict(client_limit=live/dt if dt else p.live,
                group_limit=width/dt if dt else p.size,
                changes_s=changes*1e9/dt if dt else 0,
                observed_group=sent/writes if writes else None)


def identifier(t):
    mode = "feedback" if t["server"]["controller"] else "fixed"
    return dict(case=t["case"],server=mode,policy=t["policy"],rep=t["rep"])


def transitions(t):
    """Show control changes inside a load step separately from user-visible recovery."""
    lanes = t["client"].get("client_trace")
    if not lanes or t["case"] not in CHANGES:
        return
    phases = t["phases"]
    steps = [p for i,p in enumerate(phases) if i == 0 or p["load"] != phases[i-1]["load"]]
    stop = phases[-1]["start_ms"] + phases[-1]["ms"]
    samples = {b["start_ms"]:b for b in t["bins"]}
    for i,p in enumerate(steps[1:],1):
        start = p["start_ms"]
        end = steps[i+1]["start_ms"] if i+1 < len(steps) else stop
        changes, states = [], []
        for lane in lanes:
            state = lane["windows"][0]["pace"]
            for w in lane["windows"]:
                if w["end_ns"] >= end*1_000_000:
                    break
                state = w["next"]
                if w["end_ns"] >= start*1_000_000 and state != w["pace"]:
                    changes.append((w["end_ns"] - start*1_000_000)/1_000_000)
            states.append(state)
        b = samples[start]
        yield dict(**identifier(t), start_ms=start, end_ms=end, previous=steps[i-1]["load"],
                   load=p["load"], updates=len(changes), first_change_ms=min(changes,default=None),
                   last_change_ms=max(changes,default=None),
                   end_live_min=min(s["live"] for s in states),end_live_max=max(s["live"] for s in states),
                   end_group_min=min(s["batch"] for s in states),end_group_max=max(s["batch"] for s in states),
                   first_100ms_rate=b["goodput"],first_100ms_p99_us=b["p99_us"])


def run_rows(t):
    for name,which in intervals(t).items():
        measured=summarize(t,which)
        ps=[t["phases"][i] for i in which]
        for k in ("case","engine","policy","rep"):
            del measured[k]
        if not t["server"]["controller"]:
            measured["mean_limit"]=t["server"]["limit"]
        if name=="overload" and t["case"] in CHANGES:
            measured["recovery_ms"]=recovery_ms(t)
        server=t["server"]
        stats=server["stats"]
        # The sampler shares the reactor CPU when enabled. Report both
        # thread costs as a fraction of the entire server run.
        sampler=(server["controller"] or {}).get("cpu_us",0)
        measured.update(sampler_cpu_pct=100*sampler/server["elapsed_us"],
                        reactor_cpu_pct=100*server["usage"]["thread_cpu_us"]/server["elapsed_us"])
        measured.update(replies_per_output=stats["completed"]/stats["output_calls"] if stats["output_calls"] else None,
                        gets_per_receive=stats["received"]/stats["recv_calls"] if stats["recv_calls"] else None)
        controls=control_means(t,ps[0]["start_ms"],ps[-1]["start_ms"]+ps[-1]["ms"])
        yield dict(**identifier(t),interval=name,**measured,**controls)


def per_second(t):
    if t["case"] not in LONG:
        return
    for i,p in enumerate(t["phases"][1:],1):
        assert p["ms"]==1000
        start=p["start_ms"]
        end=start+1000
        controls=control_means(t,start,end)
        m=measure(t,[i])
        windows=[w for w in t["server"]["control_windows"] or []
                 if start*1000 <= w["end_us"]-w["elapsed_us"] and w["end_us"]<=end*1000]
        fixed = None if t["server"]["controller"] else t["server"]["limit"]
        yield dict(**identifier(t),second=p["phase"],goodput=p["goodput"],
                   p99_us=p["p99_us"],limited=p["limited"],timeouts=p["timeouts"],
                   server_limit=m["mean_limit"] if windows else fixed,
                   server_min=min((w["limit"] for w in windows),default=fixed),
                   server_changes=sum(w["limit"]!=w["next_limit"] for w in windows),
                   estimate_us=m["estimate_us"],**controls)


def summarize_rates(rows, seconds):
    keys=("case","server","policy","interval")
    by_key = group(rows,*keys)
    times = group(seconds,*keys[:-1])
    for row in aggregate(rows,*keys):
        key = tuple(row[k] for k in keys)
        runs = by_key[key]
        latencies=[r["p99_us"] for r in runs if r["p99_us"] is not None]
        bins=times.get(key[:-1],[])
        target = {60000:lambda r:r["p99_us"] is not None and r["p99_us"] <= 400,
                  200000:lambda r:r["goodput"] >= GOAL}.get(row["load"])
        row.update(p99_high_us=max(latencies,default=None),
                   runs_met=sum(target(r) for r in runs) if target else None,
                   seconds=len(bins) or None,
                   seconds_met=sum(target(b) for b in bins) if bins and target else None,
                   worst_second=min((b["goodput"] for b in bins),default=None),
                   worst_recovery_ms=max((r["recovery_ms"] for r in runs
                                          if r["recovery_ms"] is not None),default=None))
        yield row


def contrasts(rows):
    """Compute differences inside a repetition, before summarizing differences."""
    for (case,interval),rs in sorted(group(rows,"case","interval").items()):
        by_rep=group(rs,"rep")
        estimates=defaultdict(list)
        for trial in by_rep.values():
            data={(r["server"],r["policy"]):r for r in trial}
            def contrast(name,positive,negative):
                if not all(k in data for k in positive+negative):
                    return
                def diff(k):
                    if any(data[i][k] is None for i in positive+negative):
                        return None
                    return sum(data[i][k] for i in positive)-sum(data[i][k] for i in negative)
                estimates[name].append((diff("goodput"),diff("p99_us")))
            for server in ("feedback","fixed"):
                for a,b in (("auto","refill"),("auto","wide"),("auto","full"),("full","wide")):
                    contrast(f"{server}_{a}_minus_{b}",[(server,a)],[(server,b)])
            for p in ("auto","auto16","wide","refill","full"):
                contrast(f"{p}_feedback_minus_fixed",[("feedback",p)],[("fixed",p)])
            contrast("auto16_minus_auto",[("feedback","auto16")],[("feedback","auto")])
            if case == "limits200":
                def cell(live, size):
                    return ("feedback", f"live{live}_group{size}")
                for live in (16,24,32):
                    contrast(f"group16_minus_8_at_live{live}",[cell(live,16)],[cell(live,8)])
                for size in (8,16):
                    for low,high in ((8,16),(16,24),(24,32),(16,32)):
                        if low >= size:
                            contrast(f"live{high}_minus_{low}_at_group{size}",
                                     [cell(high,size)],[cell(low,size)])
                contrast("auto_minus_live32_group16",[("feedback","auto")],[cell(32,16)])
                contrast("extra_group_benefit_at_32_vs_16",[cell(32,16),cell(16,8)],
                         [cell(32,8),cell(16,16)])
            # Is the effect of changing live limits and group sizes different
            # when the server is adapting? Both clients use identical flush rules.
            contrast("interaction",[("feedback","auto"),("fixed","full")],
                     [("feedback","full"),("fixed","auto")])
        for name,pairs in estimates.items():
            changes,latencies=zip(*pairs)
            # A run without timely replies still contributes zero goodput.
            # Only report a paired p99 shift when all its latencies exist.
            latency = None if None in latencies else round(median(latencies),3)
            yield dict(case=case,interval=interval,comparison=name,pairs=len(pairs),
                       delta_on_time_s=round(median(changes),3),low=round(min(changes),3),
                       high=round(max(changes),3),positive=sum(d>0 for d in changes),
                       delta_p99_us=latency)


def timeline(t):
    # Associate each observed control state with its interval midpoint for
    # display only. Use complete intervals, weighted by duration, in runs.csv.
    buckets=defaultdict(list)
    duration=sum(p["ms"] for p in t["phases"])*1_000_000
    for start,end,w in trace_intervals(t):
        if end<duration:
            buckets[(start+end)//200_000_000].append(w["pace"])
    server=defaultdict(list)
    for w in t["server"]["control_windows"] or []:
        server[(2*w["end_us"]-w["elapsed_us"])//200000].append(w["limit"])
    p=POLICIES[t["policy"]]
    for i,b in enumerate(t["bins"]):
        if buckets[i]:
            live=median(w["live"] for w in buckets[i])
            width=median(w["batch"] for w in buckets[i])
        elif p in ADAPTIVE:
            live=width=None
        else:
            live,width=p.live,p.size
        cap=median(server[i]) if server[i] else (t["server"]["limit"] if not t["server"]["controller"] else None)
        yield dict(**identifier(t),start_ms=b["start_ms"],load=b["load"],goodput=b["goodput"],
                   p99_us=b["p99_us"],unsent=b["unsent"],skip_pct=100*b["limited"]/b["offered"],
                   timeout_pct=100*b["timeouts"]/b["offered"],client_limit=live,
                   group_limit=width,server_limit=cap)


def report(folder,dest):
    rows,seconds,bins,steps=[],[],[],[]
    trials=0
    for t in audit(folder):
        trials+=1
        rows.extend(run_rows(t))
        seconds.extend(per_second(t))
        bins.extend(timeline(t))
        steps.extend(transitions(t))
    summary=list(summarize_rates(rows,seconds))
    if not summary:
        raise ValueError("empty archive")
    tables={"runs.csv":rows, "summary.csv":summary, "effects.csv":list(contrasts(rows)),
            "timeline.csv":aggregate(bins,"case","server","policy","start_ms")}
    if seconds:
        tables["seconds.csv"]=seconds
    if steps:
        tables["transitions.csv"]=steps
    for name,entries in tables.items():
        save(dest/name,entries)
    print(folder, trials, "verified trials")
    return tables


def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("folders",type=Path,nargs="+")
    p.add_argument("--check",action="store_true")
    opts=p.parse_args()
    for folder in opts.folders:
        if not opts.check:
            report(folder,folder)
            continue
        with tempfile.TemporaryDirectory() as d:
            for name in report(folder,Path(d)):
                if (folder/name).read_bytes()!=(Path(d)/name).read_bytes():
                    raise ValueError(f"{folder/name} differs from raw observations")


if __name__=="__main__":
    main()
