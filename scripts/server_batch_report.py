#!/usr/bin/env python3
"""Verify server grouping trials and reconstruct the paired tables offline."""
import argparse
import json
from pathlib import Path
from statistics import median
import tempfile

from admission_report import aggregate
from compare_report import save
from plot import INK, MUTED, line, text, write
from redis_match_report import cohorts, intervals
from server_batch import SUITES, WIDTHS, audit, clients
from summarize import group

STEPS = {("clock", "queue"), ("full", "clock"), ("feedback-full", "full"),
         ("feedback-clock", "clock"), ("feedback-clock", "feedback-off"),
         ("feedback-full", "feedback-off"), ("feedback-full", "feedback-clock"),
         *zip(WIDTHS[1:], WIDTHS)}


def ratio(a, b):
    return a / b if b else None


def counters(t):
    """The server reports whole-run totals, including warmup and drain."""
    s = t["server"]
    a, x, g = s.get("stats", {}), s.get("transfer", {}), s.get("groups", {})
    original = s.get("server_batch") == "off"
    entries = a.get("admitted") if original else g.get("enqueued")
    slices = a.get("dequeued") if original else g.get("slices")
    timed = g.get("timed_groups")
    return dict(
        admitted=a.get("admitted"), fifo_entries=entries, dispatch_slices=slices,
        gets_per_entry=ratio(a.get("admitted"), entries),
        gets_per_slice=ratio(a.get("dequeued"), slices),
        peak_entries=a.get("max_queued") if original else g.get("peak_queued"),
        peak_queued_gets=a.get("max_queued"), peak_group_size=1 if original else g.get("peak_size"),
        clock_reads=s.get("clock_reads"), clocks_per_reply=ratio(s.get("clock_reads"), a.get("completed")),
        gets_per_recv=ratio(a.get("received"), a.get("recv_calls")),
        reads=a.get("file_reads"), pushes=x.get("pushes"), enters=x.get("enters"),
        reads_per_push=ratio(a.get("file_reads"), x.get("pushes")),
        reads_per_enter=ratio(a.get("file_reads"), x.get("enters")),
        gets_per_ready_run=ratio(g.get("ready_gets"), g.get("ready_runs")),
        timed_groups=timed or None, max_prepare_us=g["max_prepare_us"] if timed else None,
        possible_late_reads=g["possible_late_reads"] if timed else None,
        possible_late_ppm=ratio(1_000_000*g["possible_late_reads"], g["first_reads"]) if timed else None,
    )


def seconds(t, server, deadline):
    for p in t["phases"][1:]:
        if p["ms"] != 1000:
            continue
        goal = 95_000 if deadline <= 500 else 175_000
        good = p["hits"] + p["misses"]
        yield dict(case=t["case"], server=server, policy=t["policy"], rep=t["rep"], second=p["phase"],
                   offered=p["offered"], goodput=good, p99_us=p["p99_us"],
                   skipped=p["limited"], timeouts=p["timeouts"], rejected=p["rejected"],
                   goal=goal, meets_goal=int(good >= goal),
                   meets_99pct=int(100*good >= 99*p["offered"]))


def summaries(rows, bins):
    keys = ("case", "interval", "policy", "server")
    trials = group(rows, *keys)
    times = group(bins, "case", "server", "policy")
    for entry in aggregate(rows, *keys):
        subset = trials[tuple(entry[k] for k in keys)]
        measured = times.get((entry["case"], entry["server"], entry["policy"]), [])
        if measured and len(measured)*1000 != sum(r["measured_ms"] for r in subset):
            raise ValueError("incorrect number of measured seconds")
        yield dict(**entry,
                   p99_high_us=max((r["p99_us"] for r in subset if r["p99_us"] is not None), default=None),
                   seconds=len(measured) or None,
                   goal=measured[0]["goal"] if measured else None,
                   seconds_met=sum(s["meets_goal"] for s in measured) if measured else None,
                   seconds_99pct=sum(s["meets_99pct"] for s in measured) if measured else None,
                   worst_second=min((s["goodput"] for s in measured), default=None))


def paired(rows, variants):
    """Compare the same case, interval and seed, including individual stage changes."""
    for tags, runs in sorted(group(rows, "case", "interval", "policy").items()):
        sets = []
        for peers in group(runs, "rep").values():
            by_name = {r["server"]: r for r in peers}
            if (len(peers) != len(variants) or set(by_name) != set(variants)
                    or len({(r["offered"], r["load"], r["measured_ms"]) for r in peers}) != 1):
                raise ValueError("unmatched workload or repetition")
            sets.append(by_name)
        for mode in variants:
            for base in variants:
                if (mode == base or mode == "redis" or mode.startswith("audit-")
                        or mode.endswith("-audit") or base.endswith("-audit")):
                    continue
                if (not mode.startswith(("admission","hybrid","retire")) and base not in ("off", "redis", "width1")
                        and (mode, base) not in STEPS):
                    continue
                pairs = [(p[mode], p[base]) for p in sets]
                diff = [a["goodput"] - b["goodput"] for a, b in pairs]
                pct = [100*d/b["goodput"] for d, (_, b) in zip(diff, pairs) if b["goodput"]]

                def delta(key):
                    values = [a[key] - b[key] for a, b in pairs
                              if a[key] is not None and b[key] is not None]
                    return round(median(values), 6) if len(values) == len(pairs) else None

                yield dict(case=tags[0], interval=tags[1], policy=tags[2], server=mode, baseline=base,
                           pairs=len(diff), wins=sum(v>0 for v in diff), ties=diff.count(0),
                           losses=sum(v<0 for v in diff), delta_s=delta("goodput"),
                           delta_pct=round(median(pct), 6) if len(pct) == len(diff) else None,
                           low_s=round(min(diff), 6), high_s=round(max(diff), 6),
                           delta_p99_us=delta("p99_us"), delta_cpu_us=delta("server_us_per_reply"),
                           delta_clocks=delta("clocks_per_reply"))


def gain_shares(rows):
    """Use each seed's control gap. Never divide a pair of summary medians."""
    for (case, policy, interval, rep), peers in sorted(
            group(rows, "case", "policy", "interval", "rep").items()):
        rates = {r["server"]: r["goodput"] for r in peers}
        if not {"off", "clock", "admission"} <= rates.keys():
            continue
        gain = rates["clock"] - rates["off"]
        yield dict(case=case, policy=policy, interval=interval, rep=rep,
                   off=rates["off"], clock=rates["clock"], admission=rates["admission"],
                   shared_gain=gain, fifo_gain=rates["admission"] - rates["off"],
                   recovered_pct=100*(rates["admission"] - rates["off"])/gain if gain > 0 else None)


def controller_totals(t, variant):
    """Only full periods count. The helper and client start independently."""
    s = t["server"]
    c, windows = s["controller"], s["control_windows"]
    elapsed = [w["elapsed_us"] for w in windows]
    busy = [w for w in windows if w["exits"]]
    above = sum(w["next_mean_us"] > c["target_us"] if "probe" in w else
                w["area_twice_us"] > 2*c["target_us"]*w["exits"] for w in busy)
    ceiling_at = 0 if c["initial"] == c["ceiling"] else next(
        (w["end_us"] for w in windows if w["next_limit"] == c["ceiling"]), None)
    return dict(case=t["case"], policy=t["policy"], server=variant, rep=t["rep"],
                initial=c["initial"], final=c["limit"], lowest=c["lowest"], highest=c["highest"],
                increases=c["increases"], decreases=c["decreases"], stalls=c["stalls"],
                target_us=c["target_us"], windows=c["windows"], busy=len(busy), above_target=above,
                empty_boundaries=sum(w["occupancy"] == [0, 0] for w in busy),
                min_tick_us=min(elapsed), median_tick_us=median(elapsed), max_tick_us=max(elapsed),
                sampled_us=sum(elapsed), helper_cpu_us=c["cpu_us"],
                helper_cpu_pct=100*c["cpu_us"]/sum(elapsed),
                first_ceiling_us=ceiling_at, helper_cpu=t.get("helper_cpu"), pin_us=t.get("pin_us"),
                drops=s["stats"]["dropped_full"], reactor_clocks=s["clock_reads"])


def outcome_totals(rows):
    for tags, runs in sorted(group(rows, "case", "policy", "interval", "server").items()):
        totals = {k: sum(r[k] for r in runs) for k in
                  ("offered", "on_time", "skipped", "unsent", "late", "unanswered_sent", "rejections")}
        if totals["offered"] != sum(n for k, n in totals.items() if k != "offered"):
            raise ValueError("loss categories do not account for all starts")
        yield dict(zip(("case", "policy", "interval", "server"), tags),
                   repeats=len(runs), **totals)


def retirement_results(t, variant):
    """Whole-run counters include warmup, every partial drain and the final release."""
    s = t["server"]
    r, c, a = s["retirement"], s["controller"], s["stats"]
    n, busy, full = a["admitted"], r["busy_us"], r["count_exits"]
    return dict(case=t["case"], server=variant, rep=t["rep"], exits=n, windows=c["windows"],
                drains=r["drains"], count_windows=r["count_windows"], count_exits=full,
                count_exit_pct=100*full/n, mean_exits=n/c["windows"], max_exits=r["max_exits"],
                idle_resets=r["idle_resets"], idle_refusals=r["idle_refusals"],
                pressure_windows=r["pressure_windows"], busy_us=busy, mean_busy_limit=r["limit_us"]/busy,
                lowest=c["lowest"], highest=c["highest"], increases=c["increases"],
                decreases=c["decreases"], final=c["limit"], mean_depth=r["depth_sum"]/n,
                estimate_us=c["total_area_twice_us"]/(2*n), reactor_clocks=s["clock_reads"],
                clocks_per_exit=s["clock_reads"]/n, reads=a["file_reads"],
                samples=a["probe_exits"], shared_probe_reads=r.get("shared_probe_reads", 0),
                sample_mean_us=ratio(a["probe_us"], a["probe_exits"]),
                reference_us=a["audit_us"]/n if s["residence_audit"] else None,
                mae_us=r["audit_absolute_us"]/n if s["residence_audit"] else None,
                cohort_mae_us=r["cohort_absolute_us"]/n if s["residence_audit"] else None)


def depth_comparison(run, cohort_area_twice, release_area_twice=None, midpoint=False):
    """Score two estimates against one sample without mixing different runs."""
    ref = run["sample_mean_us"]
    release = (release_area_twice / (2*run["exits"]) if release_area_twice is not None
               else run["estimate_us"])
    cohort = cohort_area_twice / (2*run["exits"])
    middle = run["estimate_us"] if midpoint else (release+cohort)/2
    return {k: run[k] for k in ("case", "server", "rep", "samples")} | dict(
        sample_us=ref, release_us=release, cohort_us=cohort, midpoint_us=middle,
        release_error_pct=100*(release-ref)/ref if ref else None,
        cohort_error_pct=100*(cohort-ref)/ref if ref else None,
        midpoint_error_pct=100*(middle-ref)/ref if ref else None)


def probe_results(t, variant):
    """Compare estimates within the same complete post-warmup helper windows."""
    s = t["server"]
    a, phases = s["stats"], t["phases"]
    first, last = phases[0]["ms"]*1000, sum(p["ms"] for p in phases)*1000
    windows = [w for w in s["control_windows"] or [] if w["end_us"]-w["elapsed_us"] >= first
               and w["end_us"] <= last and w["exits"]]
    probes = [w.get("probe") or {} for w in windows]
    endpoint = [w["area_twice_us"]/(2*w["exits"]) for w in windows]
    chosen = [w["next_mean_us"] for w in windows]
    reference = [ratio(p["audit"]["sum_us"], p["audit"]["count"]) if p.get("audit") else None
                 for p in probes]
    def mae(estimates):
        errors = [abs(x-y) for x,y in zip(estimates, reference) if y is not None]
        return sum(errors)/len(errors) if errors else None
    def mean(numbers):
        data = [x for x in numbers if x is not None]
        return sum(data)/len(data) if data else None
    sampled = sum(p["sample"]["count"] for p in probes if p)
    exits = sum(w["exits"] for w in windows)
    # Every late frame is verified, including a late rejection. Keep late
    # answers separate so a cheap refusal cannot mask wasted file work.
    timely = sum(p["hits"] + p["misses"] for p in phases)
    late_answers = t["client"]["verified_hits"] + t["client"]["verified_misses"] - timely
    late_refusals = a["rejected"] - sum(p["rejected"] for p in phases)
    if min(late_answers, late_refusals) < 0 or late_answers + late_refusals != sum(p["late"] for p in phases):
        raise ValueError("late frame types do not match")
    if s.get("retirement"):
        timed = a["audit_exits"] if s["residence_audit"] else a["probe_exits"]
    else:
        timed = s["clock_reads"]//2
    return dict(case=t["case"], server=variant, rep=t["rep"], windows=len(windows),
                direct_windows=sum(bool(p.get("use_sample")) and not p.get("carry_us")
                                   for p in probes),
                carried_windows=sum(bool(p.get("carry_us")) for p in probes),
                empty_endpoints=endpoint.count(0), zero_estimates=chosen.count(0),
                endpoint_us=mean(endpoint), chosen_us=mean(chosen), reference_us=mean(reference),
                endpoint_mae_us=mae(endpoint), chosen_mae_us=mae(chosen),
                samples=sampled, exits=exits, sampled_exit_pct=ratio(100*sampled, exits),
                disabled_windows=sum(not p.get("stride") for p in probes),
                timed_gets=timed, admissions=a["admitted"], timed_pct=ratio(100*timed, a["admitted"]),
                reads=a["file_reads"], timely=timely,
                predicted_refusals=a["infeasible"], capacity_drops=a["dropped_full"],
                late_answers=late_answers, late_refusals=late_refusals)


def budget_deltas(probes):
    """Count changes with prediction enabled, over matched entire runs."""
    fields = ("timely", "reads", "admissions", "capacity_drops",
              "predicted_refusals", "late_answers", "late_refusals")
    for (case, rep), runs in sorted(group(probes, "case", "rep").items()):
        modes = {r["server"]: r for r in runs}
        for name, control in modes.items():
            if (forecast := modes.get(name+"-predict")) is not None:
                yield dict(case=case, rep=rep, clock=name,
                           **{f"delta_{k}": forecast[k]-control[k] for k in fields})


def replay_estimates(t):
    """Score each candidate against the same audit, including one tick ahead."""
    first = t["phases"][0]["ms"]*1000
    end = sum(p["ms"] for p in t["phases"])*1000
    prior, last_fresh, last_guarded = None, 0, 0
    rows = []
    for w in t["server"]["control_windows"]:
        p, exits = w["probe"], w["exits"]
        ref, measured = p["audit"], p["sample"]
        if not exits or not ref["count"]:
            prior, last_fresh, last_guarded = None, 0, 0
            continue
        truth = ref["sum_us"]/ref["count"]
        raw = w["area_twice_us"]//(2*exits)
        direct = measured["sum_us"]//measured["count"] if measured["count"] else 0
        # Reconstruct the original quiet-only estimator even on a trace
        # from a later build that used interrupted samples and history.
        spare = not w["pressure"] and p["drains"] > 0 and p["drains"]*w["limit"] >= exits
        original = direct if spare and measured["count"] else raw
        available = original or direct
        guarded = original or (direct if measured["count"] >= 8 else 0)
        candidates = dict(endpoints=raw, original=original, available=available,
                          carry=available or last_fresh, guarded=guarded or last_guarded)
        if first <= w["end_us"]-w["elapsed_us"] and w["end_us"] <= end and prior:
            rows.append(dict(reference_us=truth, original_zero=int(not original),
                             recovered_by_probe=int(not original and available > 0),
                             recovered_by_history=int(not available and last_fresh > 0),
                             still_zero=int(not candidates["carry"]),
                             guarded_zero=int(not candidates["guarded"]),
                             **{f"{k}_mae_us": abs(v-truth) for k,v in candidates.items()},
                             **{f"{k}_ahead_mae_us": abs(v-truth) for k,v in prior.items()}))
        prior, last_fresh, last_guarded = candidates, available, guarded
    if not rows:
        raise ValueError("no adjacent measured audit windows")
    totals = {key: sum(r[key] for r in rows) for key in rows[0]}
    return dict(case=t["case"], rep=t["rep"], windows=len(rows),
                **{k: v/len(rows) if k.endswith("_us") else v for k,v in totals.items()})


def stages_chart(rows, path, counter=False):
    """One static figure, including run ranges, without a script or external data."""
    modes = [("off", "Per-GET FIFO", "#a8bed2"), ("queue", "Grouped FIFO", "#a8bed2"),
             ("clock", "+ Shared clocks", "#56b7a7"), ("full", "+ Grouped I/O", "#56b7a7"),
             ("redis", "Redis", "#e7a26c")]
    if counter:
        modes = [modes[0], ("clock", "Shared clocks", "#a8bed2"),
                 ("full", "Shared + I/O", "#a8bed2"),
                 ("admission", "100 ms FIFO", "#38aea0"),
                 ("admission-full", "100 ms + I/O", "#38aea0"), modes[-1]]
    height = 464 + 53*(len(modes)-5)
    high = max(r["load"] for r in rows)
    results = {r["server"]: r for r in rows if r["load"] == high}
    first = results["off"]
    title = f"On-time GETs at {high:,.0f} offered per second"
    svg = [f'<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 1080 {height}" '
           f'width="1080" height="{height}" font-family="DejaVu Sans, sans-serif" role="img">',
           f'<title>{title}</title>',
           '<rect width="100%" height="100%" fill="white"/>',
           text(30, 46, title, 30, 700, INK),
           text(32, 81, f'{first["repeats"]} runs per mode   ·   {first["measured_ms"]/1000:g} s measured each'
                '   ·   2 ms deadline   ·   4 KiB values   ·   8 streams', 18)]

    def x(v):
        return 220 + 440*v/high

    for i in range(4):
        v = high*i/3
        svg += [line(x(v), 137, x(v), height-66), text(x(v), 124, f"{v/1000:g}k" if i else 0,
                                                16, 400, MUTED, "middle")]
    for col, label in [(784, "On time/s"), (916, "CPU µs/reply"), (1050, "Clocks/reply")]:
        svg.append(text(col, 124, label, 16, 700, INK, "end"))
    for i, (mode, label, color) in enumerate(modes):
        s, y = results[mode], 161 + 53*i
        clocks = "—" if mode == "redis" else f'{s["clocks_per_reply"]:.2f}'
        svg += [text(31, y+7, label, 19, 500, INK),
                f'<rect x="220" y="{y-13}" width="{x(s["goodput"])-220:.1f}" height="26" fill="{color}"/>',
                line(x(s["low"]), y, x(s["high"]), y, INK, 2),
                text(784, y+7, f'{s["goodput"]:,.0f}', 20, 700, INK, "end"),
                text(916, y+7, f'{s["server_us_per_reply"]:.2f}', 19, 400, INK, "end"),
                text(1050, y+7, clocks, 19, 400, INK, "end")]
        for k in ("low", "high"):
            svg.append(line(x(s[k]), y-7, x(s[k]), y+7, INK, 2))
    note = ("Medians and ranges. CPU includes the helper. Clock counts cover the reactor only. Both include warmup."
            if counter else "Bars show medians. Whiskers span the trials. CPU and policy clock counts include warmup and drain.")
    svg += [text(30, height-30, note, 17)]
    write(svg, path)


def report(folder, dest):
    key = json.loads((folder/"environment.json").read_text())["suite"]
    cases, variants = SUITES[key]
    deadlines = {c.name: c.deadline for c in cases}
    policies = {p.name: p for p in clients(key)}
    rows, bins, controllers, burst, probes, replay, retired = [], [], [], [], [], [], []
    estimates = []
    count = 0
    for variant, t in audit(folder):
        count += 1
        totals = counters(t)
        if variant.startswith(("admission","hybrid")):
            controllers.append(controller_totals(t, variant))
        if variant.startswith("retire"):
            retired.append(retirement_results(t, variant))
            timings = t["server"]["retirement"]
            cohort_area = timings.get("cohort_area_twice_us")
            if cohort_area is not None:
                estimates.append(depth_comparison(retired[-1], cohort_area,
                                                  timings.get("release_area_twice_us"),
                                                  timings.get("midpoint", False)))
            elif key == "retire-cohort" or variant == "retire-midpoint-check":
                raise ValueError("missing grouped depth in the sample check")
        if key.startswith(("hybrid-", "retire-")):
            probes.append(probe_results(t, variant))
        if key in ("hybrid-calibration", "hybrid-validation", "hybrid-pressure") and variant == "hybrid-audit":
            replay.append(replay_estimates(t))
        for r in cohorts(t, policies[t["policy"]]):
            if key.startswith(("admission-", "hybrid-", "retire-")):
                ps = [t["phases"][i] for i in intervals(t)[r["interval"]]]
                late = sum(p["late"] for p in ps)
                r.update(late=late, unanswered_sent=r["timeouts"]-r["unsent"]-late,
                         rejections=sum(p["rejected"] for p in ps))
            rows.append(dict(r, server=variant, **totals))
        if t["case"] == "burst" and key.startswith(("admission-", "retire-")):
            for b in t["bins"]:
                burst.append(dict(server=variant, rep=t["rep"], start_ms=b["start_ms"],
                                  load=b["load"], goodput=b["goodput"], skipped=b["limited"],
                                  timeouts=b["timeouts"], late=b["late"], p99_us=b["p99_us"]))
        bins.extend(seconds(t, variant, deadlines[t["case"]]))
    if not rows:
        raise ValueError("no trials")
    tables = {"runs.csv": rows, "summary.csv": list(summaries(rows, bins)),
              "paired.csv": list(paired(rows, variants)), "seconds.csv": bins}
    if controllers or retired:
        tables.update({"controllers.csv": controllers, "outcomes.csv": list(outcome_totals(rows)),
                       "burst.csv": burst})
        if key == "admission-main":
            tables["gains.csv"] = list(gain_shares(rows))
    if probes:
        tables["probes.csv"] = probes
        tables["probe-summary.csv"] = aggregate(probes, "case", "server")
        tables["budget-deltas.csv"] = list(budget_deltas(probes))
    if retired:
        tables["retirement.csv"] = retired
        tables["retirement-summary.csv"] = aggregate(retired, "case", "server")
    if estimates:
        tables["depth.csv"] = estimates
    if replay:
        tables["forecast-replay.csv"] = replay
    for name, entries in tables.items():
        if entries:
            save(dest/name, entries)
    files = [name for name, entries in tables.items() if entries]
    if key in ("stages", "admission-main"):
        stages_chart(tables["summary.csv"], dest/"stages.svg", counter=key == "admission-main")
        files.append("stages.svg")
    print(folder, count, "verified trials")
    return files


def verified(folder):
    with tempfile.TemporaryDirectory() as tmp:
        for name in report(folder, Path(tmp)):
            if (Path(tmp)/name).read_bytes() != (folder/name).read_bytes():
                raise ValueError(f"stale table {folder/name}")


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
