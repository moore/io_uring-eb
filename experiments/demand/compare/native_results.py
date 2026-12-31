"""Replay the native record comparisons without starting a server."""
import argparse
from collections import defaultdict
import json
from pathlib import Path
from statistics import median

import check
import native_warm as native
import native_storage as disk
from analyze import write
from record_stats import record_counters


def pair(group, a, b):
    seeds = sorted({s for s, _ in group})
    return [(group[s, a], group[s, b]) for s in seeds]


def compare(group, a, b, higher, lower):
    paired = pair(group, a, b)
    result = dict(reader=a, reference=b, pairs=len(paired))
    for key in higher + lower:
        deltas = [x[key]-y[key] for x, y in paired]
        result["delta_" + key] = median(deltas)
        result["wins_" + key] = sum(d > 0 if key in higher else d < 0 for d in deltas)
        if key in ("goodput", "active_us_per_get"):
            result["change_pct_" + key] = median(100*(x[key]/y[key]-1) for x, y in paired)
    return result


def prior_schedules():
    # Match archived arrival schedules millisecond-by-millisecond without running any VM.
    paths = [native.HERE/"records/hybrid", native.HERE/"records/hybrid/buffered"]
    result = {}
    for directory in paths:
        rows = native.read(directory/"measurements.jsonl.xz")
        next(rows)
        for d in rows:
            cfg = d["config"]
            if not cfg["name"].endswith("reuse"):
                continue
            index = "buffered" if cfg["name"].startswith("buffered") else "locked"
            if (index, cfg["rate"]) in native.LOADS:
                result[index, cfg["rate"], cfg["seed"]] = native.schedule_of(d)
    return result


def warm_results(meta, items):
    trials, summary, pairs = [], [], []
    prior = {} if meta["smoke"] else prior_schedules()
    groups = defaultdict(dict)
    for i, (cfg, d) in enumerate(zip(meta["plan"], items, strict=True)):
        key = cfg["index"], cfg["rate"], cfg["seed"]
        if meta["smoke"] and i % len(native.ARMS) == 0:
            prior[key] = native.schedule_of(d)
        native.validate(d, cfg, prior[key])
        counters = record_counters(d)
        client, start, later, _ = d["rows"]
        for name, p in (("startup", start), ("later", later)):
            rec = dict(order=i+1, seed=cfg["seed"], schedule_id=client["schedule_id"],
                       index=cfg["index"], load=cfg["rate"], reader=cfg["reader"], phase=name,
                       **{k: p[k] for k in ("offered", "sent", "hits", "misses", "late", "unanswered",
                                            "goodput", "timely_offered_pct", "answer_p50_us",
                                            "answer_p99_us", "wire_answer_p99_us", "answer_p999_us")},
                       generator_late_pct=100*p["generator_late"]/p["offered"],
                       full_run_hits=counters["run_hits"], full_run_reuse_pct=counters["run_reuse_pct"])
            groups[cfg["index"], cfg["rate"], name][cfg["seed"],cfg["reader"]] = rec
            trials.append(rec)
    for (index, rate, phase), group in sorted(groups.items()):
        base = dict(index=index, load=rate, phase=phase)
        for reader in native.ARMS:
            rows = [r for r in group.values() if r["reader"] == reader]
            assert len(rows) == meta["reps"]
            fields = list(rows[0])[7:]
            summary.append(dict(**base, reader=reader, runs=len(rows),
                                **{k: median(r[k] for r in rows) for k in fields}))
        for ref in ("hybrid", "reuse"):
            pairs.append(dict(**base, **compare(group, "direct", ref, ["goodput", "timely_offered_pct"],
                                                ["answer_p99_us", "wire_answer_p99_us"])))
    print(f"{len(trials)//2} native servers, {len(prior)} schedules, "
          f"{sum(r['hits']+r['misses']+r['late'] for r in trials):,} verified replies")
    return trials, summary, pairs


def pct(xs, n):
    return 100*xs/n if n else None


def p99(times):
    return sorted(times)[(99*len(times)+99)//100-1]/1000 if times else None


def stats(runs, width):
    # Pooled over replies, with the paired comparisons calculated separately.
    times, spans, issues = [], [], []
    early, later = [], []
    hot, waiting, cold, overlap = [], [], [], []
    passed = count = 0
    for x in runs:
        ns, cached, issued = x["ns"], x["resident"], x["issued"]
        times.extend(ns)
        # Split by burst ordinal within each trial, never by response time.
        # Keep all requests in the main results, including start-of-run stalls.
        assert len(ns) % (2*width) == 0
        early.extend(ns[:len(ns)//2])
        later.extend(ns[len(ns)//2:])
        for i in range(0, len(ns), width):
            ends = [issued[k]+ns[k] for k in range(i, i+width)]
            spans.append(max(ends))
            issues.append(issued[i+width-1])
            # Distinguish a hot GET sent behind a still-outstanding cold GET
            # from one sent only after its cold predecessor has completed.
            latest_cold_reply = 0
            for k in range(i, i+width):
                if cached[k] == 0:
                    cold.append(ns[k])
                    latest_cold_reply = max(latest_cold_reply, issued[k] + ns[k])
                else:
                    hot.append(ns[k])
                    if latest_cold_reply:
                        waiting.append(ns[k])
                    if latest_cold_reply > issued[k]:
                        overlap.append(ns[k])
            if width == 2:
                count += 1
                passed += ends[1] < ends[0]
    n = len(times)
    kib = sum(x["read_bytes"] for x in runs)/1024
    late = sum(t > 2_000_000 for t in times)
    return dict(runs=len(runs), gets=n, cold_gets=len(cold), p50_us=median(times)/1000,
                p99_us=p99(times), max_us=max(times)/1000, late=late, late_pct=pct(late,n),
                first_half_p99_us=p99(early), second_half_p99_us=p99(later),
                first_half_late_pct=pct(sum(t > 2_000_000 for t in early),len(early)),
                second_half_late_pct=pct(sum(t > 2_000_000 for t in later),len(later)),
                hot_gets=len(hot), hot_p99_us=p99(hot), cold_p99_us=p99(cold),
                hot_after_cold=len(waiting), hot_after_cold_p99_us=p99(waiting),
                hot_during_cold=len(overlap), hot_during_cold_p99_us=p99(overlap),
                hot_during_cold_late=sum(t > 2_000_000 for t in overlap),
                hot_late=sum(t > 2_000_000 for t in hot),
                hot_late_pct=pct(sum(t > 2_000_000 for t in hot),len(hot)),
                active_us_per_get=sum(spans)/n/1000, issue_span_us=median(issues)/1000,
                mean_inflight=sum(times)/sum(spans), burst_p99_us=p99(spans),
                server_kib=kib, kib_per_cold_get=kib/len(cold) if cold else None,
                query_minor=sum(x["query_minor"] for x in runs), query_major=sum(x["query_major"] for x in runs),
                process_major=sum(x["process_major"] for x in runs),
                second_first_pct=pct(passed,count),
                second_p50_us=median(times[1::2])/1000 if count else None,
                second_p99_us=p99(times[1::2]) if count else None,
                first_p99_us=p99(times[::2]) if count else None)


def storage_results(meta, items):
    trials, summary, pairs = [], [], []
    readers = ("direct", "hybrid") if meta.get("rare") else disk.READERS
    groups = defaultdict(dict)
    pooled = defaultdict(list)
    for i, (cfg, d) in enumerate(zip(meta["plan"], items, strict=True)):
        disk.validate(d, cfg)
        for j, x in enumerate(d["passes"], 1):
            key = cfg["kind"], cfg["width"], cfg["cold"], j
            row = dict(order=i+1, **cfg, sweep=j, ptes_before=d["ptes"][j-1],
                       ptes_after=d["ptes"][j], **stats([x], cfg["width"]))
            groups[key][cfg["seed"],cfg["reader"]] = row
            pooled[*key, cfg["reader"]].append(x)
            trials.append(row)
    for key, group in sorted(groups.items()):
        kind, width, cold, sweep = key
        base = dict(kind=kind, width=width, cold=cold,
                    cold_pct=100*cold/(disk.N*(2 if kind == "pair" else 1)) if sweep == 1 else 0, sweep=sweep)
        for reader in readers:
            rows = pooled[*key, reader]
            assert len(rows) == meta["reps"]
            summary.append(dict(**base, reader=reader, **stats(rows,width)))
        for ref in readers[1:]:
            counts = compare(group, "direct", ref, [], ["p50_us", "p99_us", "late_pct", "active_us_per_get"])
            counts["reference_lower_p99"] = sum(y["p99_us"] < x["p99_us"] for x,y in pair(group, "direct", ref))
            pairs.append(dict(**base, **counts))
    print(f"{len(meta['plan'])} native servers, {sum(r['gets'] for r in trials):,} timed replies, "
          f"{sum(r['cold_gets'] for r in trials):,} verified cold targets")
    return trials, summary, pairs


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("kind", choices=["warm", "storage", "rare"])
    p.add_argument("source", type=Path)
    p.add_argument("out", type=Path)
    p.add_argument("--archive", action="store_true")
    args = p.parse_args()
    if not __debug__:
        p.error("Enable assertions")
    records = native.read(args.source)
    meta = next(records)
    m = meta["machine"]
    assert m["execution"] == "native" and m["page_bytes"] == 4096
    assert m["server_cpus"] == native.SERVER
    storage = args.kind != "warm"
    assert m["generator_cpus"] == ([10,12] if storage else native.CLIENT)
    assert meta.get("rare", False) == (args.kind == "rare")
    config = (meta["reps"], meta["smoke"])
    plan = disk.cases(*config, rare=meta.get("rare", False)) if storage else native.cases(*config)
    assert meta["plan"] == list(plan)
    handler = storage_results if storage else warm_results
    results = handler(meta, records)
    args.out.mkdir(parents=True)
    (args.out/"machine.json").write_text(json.dumps(m, indent=2)+"\n")
    for name, rows in zip(("trials", "summary", "pairs"), results, strict=True):
        write(args.out/f"{name}.csv", rows)
    if args.archive:
        native.archive(args.source, args.out)


if __name__ == "__main__":
    main()
