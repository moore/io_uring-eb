#!/usr/bin/env python3
"""Build a standalone offline view straight from the checked trials."""
import argparse
import json
from pathlib import Path

from admission import PATHS, suites
from admission_report import aggregate, audit, intervals, measure, summarize_run
from diagnosis_report import audit as db_audit, summarize as db_summarize

LABELS = {
    "verify":"Fixed limits and stream sharing", "sweep":"Initial load sweep", "steady":"Sustained overload",
    "short":"Short deadline", "tight":"Short deadline with new seeds", "light":"Light load",
    "cold":"512 MiB, cold start", "resident":"512 MiB, resident start",
    "open":"Heavy load, open client", "live4":"Heavy load, four live per stream",
    "pin-light":"Sampler placement, light", "pin-mid":"Sampler placement, moderate",
    "pin-busy":"Sampler placement, busy",
    "smoke":"Smoke test", "db-step":"Database comparison, open client",
    "db-live4":"Database comparison, four live per stream",
}
NAMES = {
    "adaptive":"Adaptive · fresh", "receive":"Adaptive · per read",
    "sampled":"Adaptive · last tick", "reject":"Adaptive · refusals",
    "faster-tick":"Adaptive · faster tick", "timed":"Adaptive · full timing",
    "timed-spare":"Full timing · spare CPU", "receive-spare":"Per read · spare CPU",
    "fair":"Shared evenly · fresh", "fair-receive":"Shared evenly · per read",
    "fair-sampled":"Shared evenly · tick", "early4":"Early drop · 4 per stream",
    "early4-recv":"Early drop · 4 · per read",
    "feedback-policy":"Buffered · adaptive · fresh", "feedback-receive":"Buffered · adaptive · per read",
    "feedback-fair":"Buffered · shared · per read", "fixed96-receive":"Buffered · fixed 96 · per read",
    "batch-no-probe-policy":"Buffered · 16 per stream", "splice-policy":"Splice · 16 per stream",
    "redis":"Redis", "lmdb":"LMDB TCP adapter",
}


def name(key):
    if key in NAMES:
        return NAMES[key]
    for prefix, template in (("per","{} per stream"), ("fixed","Fixed {} · fresh"),
                             ("recv","Fixed {} · per read"), ("start","Start at {}"),
                             ("target","Target {} µs")):
        if key.startswith(prefix):
            return template.format(key[len(prefix):])
    raise ValueError(f"unknown mode {key}")


def compact(r, flags, target, cost=None):
    return [r["load"], name(r["mode"]), r["repeats"], r["low"], r["goodput"], r["high"],
            r.get("p99_us", r.get("worst_phase_p99_us")), r["timeout_pct"], r["limited_pct"],
            r.get("rejected_pct", 0), r.get("mean_limit"), r.get("estimate_us"), target, flags,
            [cost[k] for k in ("estimated_us","observed_us","queue_wait_us","helper_cpu_pct")]
            if cost else None]


def collect(root, db):
    data = {}
    # Recompute instead of trusting an edited or outdated summary CSV.
    for folder in sorted(root.glob("*/")):
        if not (folder/"environment.json").is_file():
            continue
        spec = json.loads((folder/"environment.json").read_text())["suite"]
        jobs = {(j.case.name, p, m.name):(j.case.deadline, m)
                for j in suites(spec) for p in j.paths for m in j.modes}
        rows, runs = [], []
        for t in audit(folder):
            tags = {k:t[k] for k in ("case","path","mode","rep")}
            rows.extend(tags | measure(t, ix) for ix in intervals(t["case"]))
            runs.append(tags | summarize_run(t))
        costs = {(c["case"], c["path"], c["mode"]):c for c in aggregate(runs,"case","path","mode")}
        for r in aggregate(rows,"case","path","mode","load"):
            key, path = r["case"], r["path"]
            deadline, mode = jobs[key,path,r["mode"]]
            flags = " ".join([*PATHS[path], *mode.args()])
            if r["mode"].endswith("-spare"):
                flags += "   (helper pinned to a spare CPU)"
            case = data.setdefault(key, dict(title=LABELS[key], deadline=deadline, paths={}))
            cost = costs[key,path,r["mode"]]
            case["paths"].setdefault(path,[]).append(compact(r,flags,mode.target,cost))
    if db:
        env = json.loads((db/"environment.json").read_text())
        if env["suite"] != "feedback":
            raise ValueError("expected the feedback database comparison")
        for r in db_summarize(db_audit(db)):
            key, mode = "db-"+r["case"], r["mode"]
            flags = {"redis":"Redis · standalone, persistence disabled",
                     "lmdb":"lmdb-serve"}.get(mode, "--per-connection 16 "+env["arguments"][mode])
            case = data.setdefault(key, dict(title=LABELS[key], deadline=2000, paths={"all":[]}))
            case["paths"]["all"].append(compact(r, flags, 700 if mode.startswith("feedback") else 0))
    if not data:
        raise ValueError("no admission suites found")
    return [data[k] for k in LABELS if k in data]


def build(root, db=None):
    raw = json.dumps(collect(root, db), separators=(",",":"), ensure_ascii=False).replace("<","\\u003c")
    template = Path(__file__).with_suffix(".html").read_text()
    (root/"explore.html").write_text(template.replace("/*MEASUREMENTS*/",raw))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("root",type=Path)
    parser.add_argument("--comparison",type=Path)
    opts = parser.parse_args()
    build(opts.root, opts.comparison)
