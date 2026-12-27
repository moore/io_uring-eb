#!/usr/bin/env python3
"""Build a standalone comparison from the audited controller measurements."""
import argparse
import json
from pathlib import Path
import tempfile

from adaptive_client import LIMITS, suite
from adaptive_report import intervals, report

TITLES = {
    "steps":"Load changes · 20–300k/s",
    "burst":"Overload · 20 → 300 → 20k/s",
    "long200":"Sustained · 200k/s",
    "confirm200":"30-second check · 200k/s",
    "confirm60":"10-second check · 60k/s",
    "tight":"500 µs deadline · 100k/s",
    "limits200":"Live slots × batch size · 200k/s",
    "cap200":"Adaptive 16 vs 32 · 200k/s",
    "cap60":"Adaptive 16 vs 32 · 60k/s",
    "capsteps":"Adaptive 16 vs 32 · ramp",
    "server200":"Server check · 16 live · 200k/s",
}
POLICIES = {"auto":"Adaptive, max 32", "auto16":"Adaptive, max 16",
            "refill":"8 live, immediate", "wide":"32 live, early refill",
            "full":"32 live, full groups", "collect4":"4 GETs, 250 µs timer"}
POLICIES.update({p.name:f"{p.live} live, {p.size} per group" for p in LIMITS})
SUMMARY = ("goodput","low","high","p99_us","limited_pct","timeout_pct","client_queue_us",
           "client_limit","group_limit","mean_limit","gets_per_write","server_us_per_reply",
           "recovery_ms","recoveries","runs_met","seconds","seconds_met","worst_second","repeats")


def compact(value):
    return round(value,3) if isinstance(value,float) else value


def collect(root):
    cases={}
    for key in ("changes","sustained","steady","holdout","limits","ceiling","server"):
        folder=root/key
        if not (folder/"environment.json").exists():
            continue
        with tempfile.TemporaryDirectory() as tmp:
            tables=report(folder,Path(tmp))
            for name in tables:
                if (Path(tmp)/name).read_bytes() != (folder/name).read_bytes():
                    raise ValueError(f"stale table {folder/name}")
        for test in suite(key):
            c=test.case
            parts=intervals(dict(case=c.name,phases=c.loads))
            case=cases.setdefault(c.name,dict(title=TITLES.get(c.name,f"Steady · {c.loads[0]//1000}k/s"),
                deadline=c.deadline,loads=[n for n in c.loads for _ in range(c.ms//100)],
                parts={name:[min(v)*c.ms//100,(max(v)+1)*c.ms//100] for name,v in parts.items()},
                modes={}))
            mode="fixed" if test.fixed else "feedback"
            case["modes"][mode]={p.name:dict(stats={},series=[]) for p in test.policies}
        for name in ("summary.csv","timeline.csv"):
            for row in tables[name]:
                case=cases[row["case"]]
                dest=case["modes"][row["server"]][row["policy"]]
                if name=="summary.csv":
                    dest["stats"][row["interval"]]={k:compact(row[k]) for k in SUMMARY}
                else:
                    i=len(dest["series"])
                    if row["start_ms"]!=i*100 or row["load"]!=case["loads"][i]:
                        raise ValueError("misaligned timeline")
                    dest["series"].append([compact(row[k]) for k in
                        ("goodput","p99_us","client_limit","group_limit","server_limit","skip_pct","timeout_pct")])
        for row in tables.get("seconds.csv",[]):
            case=cases[row["case"]]
            dest=case["modes"][row["server"]][row["policy"]]
            runs=dest.setdefault("seconds",{})
            values=runs.setdefault(row["rep"],[])
            if row["second"]!=len(values)+1:
                raise ValueError("out-of-order measured second")
            field="p99_us" if case["loads"][0]==60000 else "goodput"
            values.append(row[field])
    if not cases:
        raise ValueError("no experiment archives")
    for case in cases.values():
        for clients in case["modes"].values():
            for data in clients.values():
                if len(data["series"])!=len(case["loads"]) or data["stats"].keys()!=case["parts"].keys():
                    raise ValueError("incomplete results")
                if "seconds" in data:
                    stats=data["stats"]["steady"]
                    runs=data["seconds"].values()
                    light=case["loads"][0]==60000
                    met=sum(x is not None and (x<=400 if light else x>=175000)
                            for run in runs for x in run)
                    if (met!=stats["seconds_met"] or len(runs)!=stats["repeats"]
                            or any(len(r)*10!=len(case["loads"])-10 for r in runs)):
                        raise ValueError("inconsistent target counts")
    return dict(cases=cases,labels=POLICIES)


def render(root):
    data=json.dumps(collect(root),allow_nan=False,separators=(",",":")).replace("<","\\u003c")
    return Path(__file__).with_suffix(".html").read_text().replace("__DATA__",data)


if __name__=="__main__":
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("root",type=Path)
    p.add_argument("--check",action="store_true")
    opts=p.parse_args()
    html=render(opts.root)
    dest=opts.root/"explore.html"
    if opts.check:
        if html!=dest.read_text():
            raise ValueError("viewer does not match the measurements")
    else:
        dest.write_text(html)
    print(dest,"verified" if opts.check else "written")
