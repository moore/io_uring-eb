#!/usr/bin/env python3
"""Verify record experiments against the previous workload and reconcile every GET."""
import argparse
import csv
import json
from pathlib import Path
import re
from statistics import median

import analyze
from check import DEMAND, replay, verify
from records import BIN, BUFFERED, DIAGNOSTICS, HYBRID, MODES, WHOLE, cases, suite_option

HERE = Path(__file__).resolve().parent
METRICS = ("offered_rate", "send_rate", "goodput", "timely_offered_pct", "timely_sent_pct",
           "answer_p50_us", "answer_p99_us", "wire_answer_p99_us", "generator_late_pct",
           "client_gated_pct", "timeout_offered_pct", "cpu_query_or_main_pct", "cpu_wq_pct",
           "cpu_query_with_wq_pct", "cpu_server_with_wq_pct",
           "cpu_receive_pct", "cpu_writers_or_io_pct", "cpu_server_pct", "cpu_generators_pct",
           "minor_faults", "major_faults", "run_advice_per_hit", "run_reads_per_hit",
           "run_enter_per_hit", "run_reuse_pct")
STARTUP = ("startup_goodput", "startup_timely_offered_pct", "startup_answer_p99_us",
           "startup_generator_late_pct", "first_100ms_timely_offered_pct")


def workers(d):
    a, b = d["cpu"]
    # The supervisor samples counters on both sides of the same interval.
    # Ignore workers that appeared/disappeared between samples, but flag
    # the trial so the reader can see when this could undercount work.
    def extract(snap):
        return {tid: (time, cpu) for tid, name, time, cpu in snap[4] if name.startswith("iou-wrk-")}
    before, after = map(extract, (a, b))
    seen = before.keys() & after.keys()
    ns = sum(after[i][0] - before[i][0] for i in seen)
    cpus = sorted({cpu for s in (before, after) for _, cpu in s.values()})
    return dict(workers_matched=len(seen), workers_changed=int(before.keys() != after.keys()),
                worker_cpus=" ".join(map(str, cpus)), cpu_wq_pct=100 * ns / (b[0] - a[0]),
                minor_faults=b[5][0] - a[5][0], major_faults=b[5][1] - a[5][1])


def record_counters(d):
    name = d["config"]["name"].removeprefix("trace-").removeprefix("buffered-")
    h, s = d["hello"]["index"], d["server"]["stats"]
    mapped = name not in ("read", "forced", "whole")
    bounds = mapped or name == "whole"
    assert h["records"] == ("read" if name == "forced" else name)
    assert h["record_mapping_bytes"] == (270569472 if bounds else 0)
    assert h["record_end_bytes"] == (2112 if bounds else 0)
    assert h["record_bitmap_bytes"] == (8192 if name in ("reuse", "hybrid") else 0)
    hits = d["rows"][0]["verified_hits"]
    # Unique numeric prefixes. The single absent key is outside all ranges.
    assert s["key_reads"] == hits > 0 and not s["record_population_errors"]
    if name == "hybrid":
        assert s["mapped_values"] == s["record_reuses"] > 0
        assert 0 < s["file_reads"] == hits - s["record_reuses"]
    else:
        assert s["mapped_values"] == (hits if mapped else 0)
        assert s["file_reads"] == (0 if mapped else hits)
    whole = name in ("whole", "hybrid")
    n_reads, n_bytes = (1, 4112) if whole else (2, 264 + 4096)
    assert s.get("whole_values", 0) == (s["file_reads"] if whole else 0)
    index_reads = s["index_pages"] - s["mapped_pages"]
    assert s["file_sqes"] == s["file_cqes"] == n_reads * s["file_reads"] + index_reads
    assert s["file_bytes"] == n_bytes * s["file_reads"] + 4096 * index_reads
    assert s.get("forced_key_sqes", 0) == (hits if name == "forced" else 0)
    assert s.get("direct_candidates", 0) == (hits if name in ("inline", "direct") else 0)
    pop = s["record_populates"]
    assert s["advice_sqes"] == s["advice_cqes"] == pop
    # Records are 4,112 bytes long, aligned to 16 bytes and span two pages.
    assert s["record_pages"] == 2 * pop
    if name == "hybrid":
        assert pop == 0
    elif name == "reuse":
        assert pop + s["record_reuses"] == hits
        assert 0 < pop < hits
    else:
        assert pop == (hits if name == "populate" else 0)
        assert s["record_reuses"] == 0
    result = dict(run_hits=hits, run_populates=pop, run_reused=s["record_reuses"],
                  run_file_sqes=s["file_sqes"], run_ring_enters=s["file_enters"],
                  run_advice_per_hit=pop / hits, run_reads_per_hit=s["file_sqes"] / hits,
                  run_enter_per_hit=s["file_enters"] / hits, run_reuse_pct=100 * s["record_reuses"] / hits)
    result["run_forced"] = s.get("forced_key_sqes", 0)
    result["run_buffered_payloads_per_get"] = s["file_reads"] / s["completed"]
    result["run_mapped_payloads_per_get"] = s["mapped_values"] / s["completed"]
    result["run_payloads_per_get"] = hits / s["completed"]
    return result


def traced(d, counters):
    hist = d["async_work"]
    def count(key):
        return int(re.search(rf"{key}:\s*(\d+)", hist)[1])
    counts = {int(op): int(n) for op, n in re.findall(r"opcode:\s*(\d+)\s*}\s*hitcount:\s*(\d+)", hist)}
    assert count("Dropped") == 0 and count("Hits") == sum(counts.values())
    assert counts.get(25, 0) == counters["run_populates"]
    assert counts.get(22, 0) >= counters["run_forced"]
    return dict(queued_read=counts.get(22, 0), queued_madvise=counts.get(25, 0),
                queued_other=sum(n for op, n in counts.items() if op not in (22, 25)))


def previous():
    old = {}
    for directory in (HERE, HERE / "high"):
        with (directory / "trials.csv").open() as f:
            for r in csv.DictReader(f):
                if r["backend"] == "mmap":
                    key = (int(r["arrival_seed"]), int(r["load"]))
                    value = (r["schedule_id"], int(r["offered"]))
                    assert old.setdefault(key, value) == value
    return old


def validate(src, trace, modes, regenerate):
    source = analyze.raw(src)
    meta = next(source)
    assert meta["args"][:2] == ["-accel", "kvm"] and meta["fs"] == "UKV_FS type=0xef53"
    assert meta["guest_checks"][-1] == "UKV_PERF PASS"
    orders = cases(trace, modes)
    old = previous()
    out = []
    for idx, (cfg, d) in enumerate(zip(orders, source, strict=True)):
        assert cfg == d["config"]
        client, warm, p, bins = d["rows"]
        if idx % len(modes) == 0:
            if regenerate:
                schedule = replay(cfg, BIN)
            else:
                schedule = client, {key: bins[key] for key in DEMAND}
        if not trace:
            assert old[cfg["seed"], cfg["rate"]] == (client["schedule_id"], p["offered"])
        cpu = verify(d, schedule)
        record = record_counters(d)
        if trace:
            record.update(traced(d, record))
        row = analyze.trial(idx, d, cpu, [])
        row["backend"] = cfg["name"].removeprefix("trace-").removeprefix("buffered-")
        row.update(workers(d))
        row["cpu_query_with_wq_pct"] = row["cpu_query_or_main_pct"] + row["cpu_wq_pct"]
        row["cpu_server_with_wq_pct"] = row["cpu_server_pct"] + row["cpu_wq_pct"]
        row.update(record)
        if modes in (HYBRID, BUFFERED):
            for k in ("goodput", "timely_offered_pct", "answer_p99_us"):
                row["startup_" + k] = warm[k]
            row["startup_generator_late_pct"] = 100 * warm["generator_late"] / warm["offered"]
            timely = sum(bins["hits"][:100]) + sum(bins["misses"][:100])
            row["first_100ms_timely_offered_pct"] = 100 * timely / sum(bins["offered"][:100])
        out.append(row)
    print(f"Verified {len(out)} trials from {src}, {sum(r['run_hits'] for r in out):,} hits including warmup")
    return meta, out


def aggregate(rows, modes):
    summaries, pairs = [], []
    for load in sorted({r["load"] for r in rows}):
        g = {(r["backend"], r["arrival_seed"]): r for r in rows if r["load"] == load}
        seeds = sorted({s for _, s in g})
        for name in modes:
            arm = name.removeprefix("buffered-")
            runs = [g[arm, s] for s in seeds]
            summary = dict(load=load, backend=arm, runs=len(runs))
            for k in METRICS + (STARTUP if modes in (HYBRID, BUFFERED) else ()):
                summary[k] = median(r[k] for r in runs)
            summaries.append(summary)
        comparisons = {
            MODES: [("populate", "read"), ("reuse", "read"), ("reuse", "populate")],
            WHOLE: [("populate", "read"), ("whole", "read"), ("whole", "populate")],
            DIAGNOSTICS: [("populate", "read"), ("forced", "read"), ("populate", "inline"),
                          ("inline", "direct"), ("direct", "read")],
            HYBRID: [("hybrid", "reuse"), ("hybrid", "whole"), ("reuse", "whole")],
            BUFFERED: [("hybrid", "reuse")],
        }[modes]
        for a, b in comparisons:
            ratios = [g[a, s]["goodput"] / g[b, s]["goodput"] for s in seeds]
            tails = [g[a, s]["answer_p99_us"] - g[b, s]["answer_p99_us"] for s in seeds]
            pairs.append(dict(load=load, first=a, second=b, pairs=len(seeds),
                              median_goodput_ratio=median(ratios), min_ratio=min(ratios),
                              max_ratio=max(ratios), first_higher_goodput=sum(r > 1 for r in ratios),
                              median_p99_delta_us=median(tails), first_lower_p99=sum(x < 0 for x in tails)))
            if modes in (HYBRID, BUFFERED):
                cur = pairs[-1]
                cur["median_startup_goodput_ratio"] = median(
                    g[a, s]["startup_goodput"] / g[b, s]["startup_goodput"] for s in seeds)
                for key in STARTUP:
                    diff = [g[a, s][key] - g[b, s][key] for s in seeds]
                    cur["delta_" + key] = median(diff)
                    cur["first_higher_" + key] = sum(v > 0 for v in diff)
    return summaries, pairs


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("source", type=Path)
    p.add_argument("trace", type=Path)
    p.add_argument("out", type=Path)
    suite_option(p)
    p.add_argument("--replay", action="store_true")
    p.add_argument("--archive", action="store_true")
    args = p.parse_args()
    if not __debug__:
        p.error("Python assertions are required")
    main_meta, trials = validate(args.source, False, args.modes, args.replay)
    trace_meta, traces = validate(args.trace, True, args.modes, args.replay)
    for k in ("cpu", "siblings", "args", "boot", "fs", "host", "kernel_sha256", "qemu"):
        assert main_meta[k] == trace_meta[k]
    for key, digest in main_meta["files"].items():
        if key not in ("/ukv-plan.json", "/empty.ext4"):
            assert trace_meta["files"][key] == digest
    summaries, pairs = aggregate(trials, args.modes)
    args.out.mkdir(parents=True)
    for filename, rows in (("trials", trials), ("trace", traces), ("summary", summaries), ("pairs", pairs)):
        analyze.write(args.out / (filename + ".csv"), rows)
    (args.out / "machine.json").write_text(json.dumps(main_meta, indent=2) + "\n")
    if args.archive:
        analyze.archive(args.source, args.out / "measurements.jsonl.xz")
        analyze.archive(args.trace, args.out / "trace.jsonl.xz")


if __name__ == "__main__":
    main()
