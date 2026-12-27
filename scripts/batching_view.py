#!/usr/bin/env python3
"""Generate the offline comparison from the validated raw measurements."""
import argparse
import json
from pathlib import Path
from statistics import median

from admission_report import aggregate
from batching import SUITES, suite
from batching_report import RECOVERY_CASES, audit, summarize
from summarize import group

POLICIES = {
    "direct": "Immediate",
    "skip": "Skip when full",
    "singles": "Queue, single writes",
    "refill": "Queue, grouped writes",
    "shared32": "32 shared slots",
    "collect8": "Collect up to 8 · 250 µs",
    "deeper": "8 live · 16 waiting",
    "live10": "10 live · 8 waiting",
    "live12": "12 live · 8 waiting",
}
CASES = {
    "tight":"500 µs deadline · 100k/s",
    "fair":"All readers · 100k/s",
    "stall":"One paused reader · 100k/s",
    "recovery":"Overload and recovery · 300k/s",
    "capacity150":"Window sizes · 150k/s",
    "capacity200":"Window sizes · 200k/s",
    "holdout60":"Holdout · 60k/s",
    "holdout150":"Holdout · 150k/s",
    "holdout200":"Holdout · 200k/s",
    "holdout_burst":"Holdout · overload and recovery",
    "cold":"Cold start · 512 MiB",
    "resident":"Resident · 512 MiB",
}
FIELDS = ("goodput","p99_us","timeout_pct","limited_pct","rejected_pct","gets_per_write",
          "low","high","repeats","p50_us","p999_us","client_queue_us","mean_limit",
          "server_queue_us","server_us_per_reply","unanswered_pct","recovery_ms","recoveries",
          "other_min_s","end_first_s","peak_live","peak_waiting","peak_total","estimate_us")


def collect(root):
    cases = {}
    for key in SUITES:
        folder = root/key
        if key == "smoke" or not (folder/"environment.json").exists():
            continue
        trials = list(audit(folder))
        runs = [summarize(t) for t in trials]
        rows = aggregate(runs, "case", "policy", "engine")
        by_key = group(trials, "case", "policy", "engine")
        for test in suite(key):
            case = test.case
            policies = []
            for p in test.policies:
                results = {}
                for r in rows:
                    if (r["case"], r["policy"]) != (case.name, p.name):
                        continue
                    rs = by_key[case.name, p.name, r["engine"]]
                    timeline = [round(median(t["bins"][i]["goodput"] for t in rs))
                                for i in range(len(rs[0]["bins"]))]
                    results[r["engine"]] = {k:r[k] for k in FIELDS} | dict(timeline=timeline)
                if results:
                    label = POLICIES.get(p.name, f"Up to {p.size} · {p.wait} µs")
                    if p.name == "refill" and key in ("capacity", "holdout"):
                        label = "8 live · 8 waiting"
                    policies.append(dict(label=label, key=p.name, args=" ".join(p.args()), results=results))
            if policies:
                title = CASES.get(case.name, f"Steady · {case.loads[0]//1000}k/s")
                cases[case.name] = dict(title=title, deadline=case.deadline, ms=case.ms,
                                        target=test.server.target, loads=case.loads,
                                        recovery=case.name in RECOVERY_CASES,
                                        stall=test.stall_ms, policies=policies)
    if not cases:
        raise ValueError("no measured batching suites")
    return cases


def render(root):
    template = Path(__file__).with_suffix(".html").read_text()
    data = json.dumps(collect(root), allow_nan=False, separators=(",",":")).replace("<", "\\u003c")
    return template.replace("__MEASUREMENTS__", data)


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("directory", type=Path)
    p.add_argument("--check", action="store_true")
    args = p.parse_args()
    html = render(args.directory)
    out = args.directory/"explore.html"
    if args.check:
        if out.read_text() != html:
            raise ValueError("HTML does not match the archived trials")
    else:
        out.write_text(html)
    print(out, "verified" if args.check else "written")


if __name__ == "__main__":
    main()
