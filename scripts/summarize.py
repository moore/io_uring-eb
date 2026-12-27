#!/usr/bin/env python3
"""Validate saved runs and summarize paired measurements without rerunning I/O."""
import argparse
import csv
import json
from collections import defaultdict
from pathlib import Path
from statistics import median

from experiment import select, validate


def read(path):
    def decode(v):
        if v in ("True", "False"):
            return v == "True"
        if v == "":
            return None
        try:
            return float(v) if "." in v or "e" in v.lower() else int(v)
        except ValueError:
            return v
    with path.open() as f:
        return [{k: decode(v) for k, v in row.items()} for row in csv.DictReader(f)]


def group(rows, *keys):
    out = defaultdict(list)
    for row in rows:
        out[tuple(row[k] for k in keys)].append(row)
    return out


def nearest(samples, t_ms):
    return min(samples, key=lambda s: abs(s["elapsed_us"] - t_ms * 1000))


def recovery(phases, samples, server):
    """Apply the prospectively defined two-bin confirmation rule in PLAN.md."""
    base = phases[1]
    baseline = [nearest(server, b["start_ms"] + b["ms"])
                for b in samples if b["phase"] == 1]
    max_backlog = max(s["active"] + s["queued"] for s in baseline)
    streak = 0
    for row in samples:
        if row["phase"] != phases[-1]["phase"]:
            continue
        end = row["start_ms"] + row["ms"]
        snapshot = nearest(server, end)
        ok = (row["goodput"] >= base["goodput"] * .95
              and row["p99_us"] is not None
              and row["p99_us"] <= max(base["p99_us"]*2, 250)
              and snapshot["active"] + snapshot["queued"] <= max_backlog + 2)
        streak = streak+1 if ok else 0
        if streak == 2:
            return end - phases[-1]["start_ms"]
    return None


def enrich(p, server):
    """Client start cohorts and separate approximate server interval deltas."""
    a = nearest(server, p["start_ms"]) if p["start_ms"] else defaultdict(int)
    b = nearest(server, p["start_ms"] + p["ms"])
    seconds = p["ms"] / 1000

    def diff(key):
        return b[key] - a[key]

    return dict(
        offered_s=p["offered"]/seconds,
        sent_s=p["sent"]/seconds,
        goodput=p["goodput"],
        hits_s=p["hits"]/seconds,
        misses_s=p["misses"]/seconds,
        mib_s=p["useful_bytes"]/seconds/(1 << 20),
        timeout_pct=100*p["timeouts"]/max(1, p["offered"]),
        late_pct=100*p["late"]/max(1, p["offered"]),
        unsent_pct=100*p["unsent"]/max(1, p["offered"]),
        **{k: p[k] for k in ("p50_us", "p99_us", "p999_us", "lag_p99_us")},
        server_admitted_s=diff("admitted")/seconds,
        server_full_s=diff("dropped_full")/seconds,
        server_expired_output_s=diff("dropped_output")/seconds,
        server_discarded_pipes_s=diff("discarded_pipes")/seconds,
        server_file_reads_s=diff("file_reads")/seconds,
        server_queue_avg_us=diff("queue_us")/max(1, diff("dequeued")),
        server_hit_service_avg_us=diff("hit_service_us")/max(1, diff("hit_completions")),
        server_cpu_pct=100*diff("cpu_us")/diff("elapsed_us"),
    )


def summarize(folder):
    info = json.loads((folder/"environment.json").read_text())
    runs = read(folder/"runs.csv")
    phases = group(read(folder/"phases.csv"), "case", "rep")
    clients = group(read(folder/"client.csv"), "case", "rep")
    servers = group(read(folder/"server.csv"), "case", "rep")
    cases = select(info["suite"])
    keys = {(case.name, i+1) for case in cases for i in range(info["repeats"])}
    assert keys == set(phases) == set(clients) == set(servers)
    assert len(runs) == len(keys) == len({(r["case"],r["rep"]) for r in runs})
    summary = []
    for case in cases:
        timings = []
        for name, rep in sorted(keys):
            if name != case.name:
                continue
            key = (name, rep)
            final = servers[key][-1]
            assert final["kind"] == "final"
            validate(case, clients[key], phases[key], final | {"stats":final})
            assert final["completed"] == sum(p["hits"] + p["misses"] + p["rejected"] + p["late"]
                                               for p in phases[key])
            if case.suite == "rate":
                timings.append(recovery(phases[key], clients[key], servers[key]))
        if timings:
            print(f"{case.name} recovery confirmed (ms): {timings}")
        for phase, load in enumerate(case.loads):
            values = [enrich(phases[key][phase], servers[key]) for key in sorted(keys) if key[0] == case.name]
            row = dict(case=case.name, phase=phase, load=load)
            for k in values[0]:
                available = [v[k] for v in values if v[k] is not None]
                row[k] = round(median(available), 4) if available else None
            good = [v["goodput"] for v in values]
            row.update(low=min(good), high=max(good))
            summary.append(row)
    with (folder/"summary.csv").open("w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=summary[0].keys(), lineterminator="\n")
        w.writeheader()
        w.writerows(summary)
    print(f"Verified {len(runs)} runs")
    for k in ["offered","sent","hits","misses","timeouts","late","rejected","unsent"]:
        print(k, sum(p[k] for rows in phases.values() for p in rows))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("folder", type=Path)
    summarize(parser.parse_args().folder)
