#!/usr/bin/env python3
"""Audit the matched Redis trials and regenerate the comparison without sockets."""
import argparse
from pathlib import Path
from statistics import median
import tempfile

from adaptive_report import control_means
from admission_report import aggregate
from batching_report import summarize
from compare_report import recovery, save
from redis_match import PIN4, audit, mode_of
from summarize import group

MODES = ("redis", "fixed", "feedback")
TARGETS = {"long200":175_000, "long300":175_000, "longtight":95_000, "pintight":95_000}


def intervals(t):
    if t["case"] == "burst":
        return {"before":[1], "overload":[2,3], "return":[4], "settled":[5]}
    if t["case"] == "smoke":
        return {"busy":[1], "overload":[2], "return":[3]}
    return {"steady":list(range(1, len(t["phases"])))}


def output_groups(t):
    """Keep Redis INFO events separate from the prototype's output calls."""
    server = t["server"]
    stats = server.get("stats", {})
    calls = stats.get("output_calls")
    events = server.get("redis_writes")
    return dict(replies_per_output=stats["completed"]/calls if calls else None,
                replies_per_redis_write_event=server["completed"]/events if events else None)


def cohorts(t, policy=None):
    server = mode_of(t)
    if policy is None and t["policy"] == PIN4.name:
        policy = PIN4
    for interval, indices in intervals(t).items():
        row = summarize(t, indices)
        del row["engine"]
        phases = [t["phases"][i] for i in indices]
        start = phases[0]["start_ms"]
        end = phases[-1]["start_ms"] + phases[-1]["ms"]
        if t["case"] == "burst" and interval == "overload":
            row["recovery_ms"] = recovery([{}, t["phases"][1], {}, t["phases"][4]], t["bins"])
        if server == "fixed":
            row["mean_limit"] = t["server"]["limit"]
        good = sum(p["hits"] + p["misses"] for p in phases)
        skipped = sum(p["limited"] for p in phases)
        expired = sum(p["timeouts"] for p in phases)
        if good + skipped + expired + sum(p["rejected"] for p in phases) != row["offered"]:
            raise ValueError("missing starts in measured interval")
        controls = control_means(t, start, end, policy)
        yield dict(server=server, interval=interval, measured_ms=end-start,
                   on_time=good, skipped=skipped, timeouts=expired,
                   on_time_pct=100*good/row["offered"], **row, **controls, **output_groups(t))


def seconds(t):
    if t["case"] not in TARGETS:
        return
    target = TARGETS[t["case"]]
    for p in t["phases"][1:]:
        if p["ms"] != 1000:
            raise ValueError("expected one-second phases")
        yield dict(case=t["case"], server=mode_of(t), rep=t["rep"], second=p["phase"],
                   goodput=p["goodput"], p99_us=p["p99_us"], skipped=p["limited"],
                   timeouts=p["timeouts"], target=target, meets_target=int(p["goodput"] >= target))


def summaries(rows, bins):
    keys = ("case", "interval", "policy", "server")
    trials = group(rows, *keys)
    times = group(bins, "case", "server")
    for entry in aggregate(rows, *keys):
        subset = trials[tuple(entry[k] for k in keys)]
        measured = times.get((entry["case"], entry["server"]), [])
        if measured and len(measured)*1000 != sum(r["measured_ms"] for r in subset):
            raise ValueError("incorrect number of measured seconds")
        yield dict(**entry,
                   p99_high_us=max((r["p99_us"] for r in subset if r["p99_us"] is not None), default=None),
                   recovery_high_ms=max((r["recovery_ms"] for r in subset if r["recovery_ms"] is not None),
                                        default=None),
                   seconds=len(measured) or None,
                   seconds_met=sum(s["meets_target"] for s in measured) if measured else None,
                   worst_second=min((s["goodput"] for s in measured), default=None),
                   target=TARGETS.get(entry["case"]),
                   runs_met=sum(r["goodput"] >= TARGETS[entry["case"]] for r in subset) if measured else None)


def differences(rows):
    """Always pair identical logical arrival schedules before computing differences."""
    for (case, interval, policy), subset in sorted(group(rows, "case","interval","policy").items()):
        sets = []
        for triple in group(subset, "rep").values():
            by_server = {r["server"]:r for r in triple}
            if (len(triple) != 3 or set(by_server) != set(MODES)
                    or len({(r["offered"], r["load"], r["measured_ms"]) for r in triple}) != 1):
                raise ValueError("unmatched workload or repetition")
            sets.append(by_server)
        for mode in ("fixed", "feedback"):
            diff = [s[mode]["goodput"]-s["redis"]["goodput"] for s in sets]
            lat = [s[mode]["p99_us"]-s["redis"]["p99_us"] for s in sets
                   if s[mode]["p99_us"] is not None and s["redis"]["p99_us"] is not None]
            redis_rate = median(s["redis"]["goodput"] for s in sets)
            rate = median(s[mode]["goodput"] for s in sets)
            yield dict(case=case, interval=interval, policy=policy, server=mode,
                       pairs=len(sets), wins=sum(v>0 for v in diff), ties=diff.count(0),
                       losses=sum(v<0 for v in diff),
                       pct_of_redis=round(100*rate/redis_rate,6) if redis_rate else None,
                       delta_s=round(median(diff),6), low_s=round(min(diff),6),
                       high_s=round(max(diff),6),
                       delta_p99_us=round(median(lat),6) if len(lat)==len(sets) else None)


def report(folder, dest):
    rows, bins = [], []
    count = 0
    for t in audit(folder):
        count += 1
        rows.extend(cohorts(t))
        bins.extend(seconds(t))
    if not rows:
        raise ValueError("no trials")
    tables = {"runs.csv":rows, "summary.csv":list(summaries(rows, bins)),
              "paired.csv":list(differences(rows))}
    if bins:
        tables["seconds.csv"] = bins
    for name, entries in tables.items():
        save(dest/name, entries)
    print(folder, count, "verified trials")
    return tables


def verified(folder):
    with tempfile.TemporaryDirectory() as tmp:
        tables = report(folder, Path(tmp))
        for name in tables:
            if (Path(tmp)/name).read_bytes() != (folder/name).read_bytes():
                raise ValueError(f"stale table {folder/name}")
    return tables


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("folders", nargs="+", type=Path)
    p.add_argument("--check", action="store_true")
    args = p.parse_args()
    for folder in args.folders:
        if args.check:
            verified(folder)
        else:
            report(folder, folder)


if __name__ == "__main__":
    main()
