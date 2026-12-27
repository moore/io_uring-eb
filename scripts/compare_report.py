#!/usr/bin/env python3
"""Check a database comparison archive and reproduce its medians and figure."""
import argparse
import csv
import json
from math import ceil
from pathlib import Path
from statistics import median

from compare import CONNS, SUITES, backends, check
from plot import INK, LEFT, RIGHT, WIDTH, axes, line, text, write
from summarize import group, read


def save(path, rows):
    with path.open("w", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=rows[0].keys(), lineterminator="\n")
        writer.writeheader()
        writer.writerows(rows)


def recovery(phases, samples):
    """Client-only confirmation rule for independent bursts, in milliseconds."""
    base = phases[1]
    if not base["goodput"] or base["p99_us"] is None:
        return None
    step = phases[3]["start_ms"]
    streak = 0
    for b in samples:
        if b["start_ms"] < step:
            continue
        ok = (b["goodput"] >= .95 * base["goodput"] and b["p99_us"] is not None
              and b["p99_us"] <= max(250, 2 * base["p99_us"]))
        streak = streak + 1 if ok else 0
        if streak == 2:
            return b["start_ms"] + b["ms"] - step
    return None


def validate(directory, env):
    if (env["connections"], env["sample_ms"], env["miss_every"]) != (CONNS, 100, 20):
        raise ValueError("unexpected workload configuration")
    cases = SUITES[env["suite"]]
    expected = {(c.name, e, rep): c for c in cases for e in backends(c, env["backends"], env["suite"])
                for rep in range(1, env["repeats"]+1)}
    runs, phases, samples = [group(read(directory / f"{file}.csv"), "case", "engine", "rep")
                             for file in ("runs", "phases", "client")]
    if not expected or not runs.keys() == phases.keys() == samples.keys() == expected.keys():
        raise ValueError("incomplete comparison or unexpected runs")
    recoveries = []
    for key, case in expected.items():
        name, engine, rep = key
        run, = runs[key]
        ps, bins = phases[key], samples[key]
        workers = len(env["cpus"])-1 if case.suite == "burst" else 1
        if (run["seed"], run["bytes"], run["records"], run["model"], run["deadline_us"],
                run["generators"]) != (41+rep, case.size, case.records, case.model,
                                       case.deadline, workers):
            raise ValueError(f"unmatched workload in {key}")
        check(case, engine, run, run, ps, bins, matched=env["suite"] == "matched")
        for rows, kind, ms in [(ps, "phase", case.ms), (bins, "sample", 100)]:
            for i, row in enumerate(rows):
                phase = i * ms // case.ms
                if (row["kind"], row["start_ms"], row["ms"], row["phase"], row["load"]) != (
                        kind, i*ms, ms, phase, case.loads[phase]):
                    raise ValueError(f"invalid {kind} interval in {key}")
                lat = [row[k] for k in ("p50_us", "p99_us", "p999_us")]
                if row["hits"] + row["misses"]:
                    if None in lat or not 0 <= lat[0] <= lat[1] <= lat[2] < case.deadline:
                        raise ValueError(f"invalid on-time quantiles in {key}")
                elif any(v is not None for v in lat):
                    raise ValueError(f"unexpected quantiles in {key}")
        if engine == "uring":
            if (run["max_reads"] > 32 or run["max_pipes"] > 64 or run["max_queued"] > 128
                    or run["max_active"] > CONNS * case.cap or (case.linked and not run["full_chains"])):
                raise ValueError(f"server resource checks failed in {key}")
        if case.suite == "burst":
            recoveries.append(dict(case=name, engine=engine, rep=rep, load=case.loads[2],
                                   recovery_ms=recovery(ps, bins)))
    return phases, recoveries


def stats(rows):
    values = [r["goodput"] for r in rows]
    return dict(goodput=median(values), low=min(values), high=max(values))


def summary(phases):
    rows = []
    for (name, engine, phase), ps in group(
            [p for trial in phases.values() for p in trial], "case", "engine", "phase").items():
        row = dict(case=name, engine=engine, phase=phase, load=ps[0]["load"], runs=len(ps),
                   **stats(ps), offered_s=median(p["offered"]*1000/p["ms"] for p in ps),
                   sent_s=median(p["sent"]*1000/p["ms"] for p in ps),
                   useful_mib_s=median(p["useful_bytes"]*1000/p["ms"]/(1 << 20) for p in ps),
                   max_unsent=max(p["unsent"] for p in ps))
        for field in ("timeouts", "late", "unsent", "rejected", "limited"):
            values = [100*p.get(field, 0)/p["offered"] for p in ps if p["offered"]]
            row[field + "_pct"] = median(values) if values else None
        for field in ("p50_us", "p99_us", "p999_us", "lag_p99_us"):
            values = [p[field] for p in ps if p[field] is not None]
            row[field] = median(values) if values else None
        rows.append(row)
    return rows


def combined(phases):
    # Equal-duration phases. First average within each repetition, then take
    # the median. Phase percentiles cannot be combined from these aggregates.
    trials = []
    for (case, engine, _), ps in phases.items():
        if case == "linked":
            start = 1
        elif case in ("cold", "mixed", "resident"):
            start = 3
        else:
            continue
        pair = ps[start:start+2]
        trials.append(dict(case=case, engine=engine, first_phase=start,
                           goodput=sum(p["goodput"] for p in pair)/2,
                           limited_pct=100*sum(p.get("limited", 0) for p in pair)/sum(p["offered"] for p in pair)))
    return [dict(case=k[0], engine=k[1], first_phase=k[2], last_phase=k[2]+1,
                 runs=len(rows), limited_pct=median(r["limited_pct"] for r in rows), **stats(rows))
            for k, rows in group(trials, "case", "engine", "first_phase").items()]


def chart(path, data, env):
    """Paired bars keep overlapping rates and run-to-run spread visible."""
    colors = {"uring": ("io_uring", "#007570"), "redis": ("Redis", "#bc4823"),
              "lmdb": ("LMDB over TCP", "#4363a8")}
    engines = env["backends"]
    title = "Correct GETs delivered within 2 ms"
    repeats = env["repeats"]
    label = f"Median of {repeats} runs" if repeats > 1 else "Single run"
    c = ['<svg xmlns="http://www.w3.org/2000/svg" width="1080" height="932" '
         'viewBox="0 0 1080 932" font-family="DejaVu Sans, sans-serif">',
         f"<title>{title}</title>", '<rect width="100%" height="100%" fill="white"/>',
         text(36, 51, title, 32, 700, INK),
         text(38, 87, f"Eight TCP streams   ·   4 KiB values   ·   5% misses   ·   {label}", 18)]
    for i, engine in enumerate(engines):
        name, color = colors[engine]
        x = 40 + i*248
        c.append(f'<rect x="{x}" y="113" width="28" height="18" fill="{color}"/>')
        c.append(text(x+40, 129, name, 18, 700, color))
    workers = len(env["cpus"])-1
    for burst, top, caption in [
        (False, 202, "Rate sweep   /   2 s per step, one client worker"),
        (True, 560, f"Independent bursts   /   1 s per burst, {workers} client worker{'s' if workers > 1 else ''}"),
    ]:
        selected = [r for r in data if (r["case"].startswith("burst") and r["phase"] == 2
                                         if burst else r["case"] == "tight" and 1 <= r["phase"] <= 7)]
        loads = sorted(set(r["load"] for r in selected))
        ceiling = max(1, ceil(max(r["high"] for r in selected)/50000))*50000
        ticks = range(0, ceiling+1, 50000 if ceiling > 100000 else 25000)
        y = axes(c, caption, top, 232, ticks, lambda v: f"{v//1000}k" if v else "0", [])
        w = 28
        for i, load in enumerate(loads):
            center = LEFT + (i+.5)*WIDTH/len(loads)
            c.append(text(center, top+262, f"{load//1000}k", 17, 400, INK, "middle"))
            for r in (r for r in selected if r["load"] == load):
                x = center + (engines.index(r["engine"]) - (len(engines)-1)/2)*(w+4)
                c.append(f'<rect x="{x-w/2:.1f}" y="{y(r["goodput"]):.2f}" width="{w}" '
                         f'height="{y(0)-y(r["goodput"]):.2f}" fill="{colors[r["engine"]][1]}"/>')
                if r["high"] != r["low"]:
                    c.append(line(x,y(r["low"]),x,y(r["high"]),INK,1.8))
                    for v in (r["low"],r["high"]):
                        c.append(line(x-5,y(v),x+5,y(v),INK,1.8))
    c.append(text((LEFT+RIGHT)/2, 863, "Scheduled GETs per second", 18, 700, INK, "middle"))
    c.append(text(36, 906, "Bar height shows on-time GETs/s. Whiskers span all runs. Each panel has its own scale.", 16))
    write(c, path)


def control_chart(path, data, pairs, env):
    """Show how many scheduled starts succeed or are deliberately skipped."""
    labels = {"uring": ("io_uring", "#007570"), "redis": ("Redis", "#bc4823"),
              "redis4": ("Redis, cap 4", "#bc4823"), "lmdb": ("LMDB", "#4363a8"),
              "lmdb4": ("LMDB, cap 4", "#4363a8")}
    title = "What changes when the client limits outstanding GETs?"
    label = f"Median of {env['repeats']} runs" if env["repeats"] > 1 else "Single run"
    c = ['<svg xmlns="http://www.w3.org/2000/svg" width="1080" height="748" '
         'viewBox="0 0 1080 748" font-family="DejaVu Sans, sans-serif">',
         f"<title>{title}</title>", '<rect width="100%" height="100%" fill="white"/>',
         text(36, 48, title, 29, 700, INK),
         text(37, 84, f"Correct replies within 2 ms   ·   4 KiB values   ·   {label}", 18)]
    peaks = {r["engine"]: r for r in data if r["case"] == "burst300" and r["phase"] == 2}
    cold = {r["engine"]: r for r in pairs if r["case"] == "cold"}
    left, width = 225, 517
    for top, rows, load, heading in [
        (142, peaks, 300000, "Resident data   /   300,000 scheduled GETs/s"),
        (470, cold, 60000, "Cold start   /   60,000 scheduled GETs/s"),
    ]:
        c.append(text(36, top, heading, 20, 700, INK))
        c.append(text(885, top, "Timely/s", 17, 700, INK, "end"))
        c.append(text(1032, top, "Skipped", 17, 700, INK, "end"))
        for i, engine in enumerate(e for e in labels if e in rows):
            label, color = labels[engine]
            row = rows[engine]
            y = top + 44 + 49*i
            c.append(text(38, y+6, label, 18, 700, color))
            c.append(line(left, y, left+width, y, "#eaf0f3", 22))
            c.append(line(left, y, left+width*row["goodput"]/load, y, color, 22))
            lo, hi = [left+width*row[k]/load for k in ("low", "high")]
            c.extend([line(lo, y, hi, y, INK, 2), line(lo, y-5, lo, y+5, INK, 2),
                      line(hi, y-5, hi, y+5, INK, 2)])
            c.append(text(885, y+6, f'{row["goodput"]:,.0f}', 18, 700, INK, "end"))
            c.append(text(1032, y+6, f'{row["limited_pct"]:.1f}%', 18, 400, INK, "end"))
    c.append(text(36, 686, "Each bar shows the median share delivered on time. Whiskers span all runs.", 16))
    c.append(text(36, 716, "Skipped starts occur only with a cap of four unanswered GETs per connection. They earn no credit.", 16))
    write(c, path)


def show_rates(rows, pairs, suite):
    """Give short runs the same side-by-side comparison as the saved report."""
    engines = list(dict.fromkeys(row["engine"] for row in rows))
    print("Median on-time GETs/s")
    print(f"{'Workload':<22}" + "".join(f"{e:>13}" for e in engines))

    def show(label, points):
        rates = {p["engine"]: f'{p["goodput"]:,.1f}' for p in points}
        print(f"{label:<22}" + "".join(f"{rates.get(e, '-'):>13}" for e in engines))

    for (name, phase, load), ps in group(rows, "case", "phase", "load").items():
        if (name == "tight" and 1 <= phase <= 7) or (name == "smoke" and phase == 1):
            show(f"{load:,}/s", ps)
        elif name == "window4" and 1 <= phase <= 6:
            show(f"Window {load}", ps)
        elif name.startswith("burst") and phase == 2:
            show(f"Burst {load:,}/s", ps)
    for (name,), ps in group(pairs, "case").items():
        show("Linked, window 1" if name == "linked" else f"{name}, 60,000/s", ps)
    if "redis4" in engines or "lmdb4" in engines:
        print("The suffix 4 means at most four unanswered GETs per connection.")
    if suite == "matched":
        print("All clients allow four live GETs per connection. A reply or timeout releases a slot.")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("directory", type=Path)
    folder = parser.parse_args().directory
    env = json.loads((folder/"environment.json").read_text())
    phases, recoveries = validate(folder, env)
    rows = summary(phases)
    save(folder/"summary.csv", rows)
    pairs = combined(phases)
    if pairs:
        save(folder/"combined.csv", pairs)
    if recoveries:
        save(folder/"recovery.csv", recoveries)
    if env["suite"] == "all":
        chart(folder/"comparison.svg", rows, env)
    if env["suite"] == "control" and len(env["backends"]) == 3:
        control_chart(folder/"control.svg", rows, pairs, env)
    print(f"Validated {len(phases)} runs and summarized {len(rows)} phase groups.")
    show_rates(rows, pairs, env["suite"])


if __name__ == "__main__":
    main()
