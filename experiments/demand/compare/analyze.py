#!/usr/bin/env python3
"""Validate paired KVM trials, compute medians and publish a self-contained comparison."""
import argparse
from collections import Counter, defaultdict
import csv
import gzip
from itertools import chain
import json
import lzma
from pathlib import Path
from statistics import median
import sys

from check import DEMAND, replay, verify
from run import HERE, HIGH_RATES, RATES, READERS, controls, matrix

sys.path.insert(0, str(HERE.parent))
from bench import summary

BACKENDS = dict(rust="mmap", ebpf="eBPF", redis="Redis")
ARMS = tuple(BACKENDS.values())
METRICS = ("offered_rate", "send_rate", "goodput", "timely_offered_pct", "timely_sent_pct",
           "generator_late_pct", "client_gated_pct", "timeout_offered_pct",
           "window_full_pct", "backoff_pct", "local_rejected_pct", "unanswered_pct", "late_pct",
           "answer_p50_us", "answer_p99_us", "answer_p999_us", "wire_answer_p99_us",
           "dispatch_lag_p99_us", "on_timely_pct", "off_timely_pct", "on_generator_late_pct",
           "on_client_gated_pct", "off_generator_late_pct", "off_client_gated_pct",
           "cpu_query_or_main_pct", "cpu_receive_pct", "cpu_writers_or_io_pct", "cpu_server_pct",
           "cpu_generators_pct", "run_pages_per_get", "run_read_entries_per_get",
           "run_tables_per_get", "run_key_reads_per_get", "run_payloads_per_get")


def raw(source):
    if source.is_dir():
        with (source / "console.log").open() as f:
            tests = [s.strip() for s in f if s.startswith(("UKV_TEST", "UKV_PERF"))]
        assert tests == ["UKV_TEST PASS /uring-kv-test", "UKV_TEST PASS /uring-ebpf-test", "UKV_PERF PASS"]
        meta = json.loads((source / "meta.json").read_text())
        meta["guest_checks"] = tests
        yield {k: v for k, v in meta.items() if k not in ("uid", "vcpus")}
        for path in sorted(source.glob("trial-*.json.gz")):
            with gzip.open(path) as f:
                yield json.load(f)
    else:
        with lzma.open(source, "rt") as f:
            yield from map(json.loads, f)


def archive(source, dest):
    # The first line identifies the machine, guest and binary hashes. Each
    # following line is one full result in execution order, with both phases.
    with lzma.open(dest, "wt", preset=4) as f:
        for r in raw(source):
            print(json.dumps(r, separators=(",", ":"), allow_nan=False), file=f)


def write(path, rows):
    with path.open("w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=rows[0], lineterminator="\n")
        w.writeheader()
        for row in rows:
            w.writerow({k: round(v, 6) if isinstance(v, float) else v for k, v in row.items()})


def state_outcomes(bins, ms):
    # Attribute outcomes to arrival time. Count full OFF bins since the
    # last bin containing any ON time, carrying state through warmup.
    groups = defaultdict(list)
    last_on = None
    for i, ns in enumerate(bins["on_ns"]):
        if ns > 0:
            last_on = i
        if i < ms:
            continue
        if ns == 1_000_000:
            groups["on"].append(i)
        elif ns == 0:
            groups["off"].append(i)
            if last_on is not None:
                age = i - last_on
                bucket = "1-2" if age <= 2 else "3-10" if age <= 10 else "11-20" if age <= 20 else "21+"
                groups["off_" + bucket].append(i)
    for state, indices in groups.items():
        def total(key):
            return sum(bins[key][i] for i in indices)
        offered = total("offered")
        assert offered > 0
        counts = {k: total(k) for k in ("generator_late", "window_full", "backoff", "timeouts")}
        counts["client_gated"] = total("local_rejected") + total("suppressed")
        counts["timely"] = total("hits") + total("misses")
        yield dict(state=state, bins=len(indices), offered=offered,
                   **{k + "_pct": 100 * v / offered for k, v in counts.items()})


def trial(idx, d, cpu, bursts):
    client, warm, p, bins = d["rows"]
    cfg = d["config"]
    backend = cfg["name"] if cfg["name"] in READERS else BACKENDS[cfg["mode"]]
    row = dict(order=idx + 1, backend=backend, **summary(
        dict(client=client, phases=[warm, p])))
    row["client_gated_pct"] = 100 * (p["suppressed"] + p["local_rejected"]) / p["offered"]
    row["timeout_offered_pct"] = 100 * p["timeouts"] / p["offered"]
    for key in ("generator_late", "window_full", "backoff", "local_rejected", "unanswered", "late"):
        row[key + "_pct"] = 100 * p[key] / p["offered"]
    for stats in state_outcomes(bins, p["ms"]):
        bursts.append(dict(load=p["load"], backend=backend, arrival_seed=cfg["seed"], **stats))
        if stats["state"] in ("on", "off"):
            for key in ("bins", "offered", "timely_pct", "generator_late_pct", "client_gated_pct"):
                row[stats["state"] + "_" + key] = stats[key]
    row.update(cpu)
    s = d["server"]["stats"]
    row["run_received"] = s["received"]
    row["run_rejected_full"] = s.get("rejected_full")
    for name, key in [("pages", "index_pages"), ("tables", "tables_visited"),
                      ("key_reads", "key_reads"), ("payloads", "file_reads")]:
        row[f"run_{name}_per_get"] = s[key] / s["completed"] if "completed" in s else None
    row["run_read_entries_per_get"] = ((s["file_enters"] + s.get("bpf_enters", 0)) /
                                      s["completed"]) if "completed" in s else None
    return row


def medians(rows, by_reader=False, *, arms=ARMS, metrics=METRICS):
    out = []
    for load in sorted({r["load"] for r in rows}):
        for arm in (READERS if by_reader else arms):
            group = [r for r in rows if r["load"] == load and r["backend"] == arm]
            result = dict(load=load, backend=arm, schedules=len(group))
            for k in metrics:
                result[k] = median(r[k] for r in group) if group[0][k] is not None else None
            for k in ("goodput", "timely_offered_pct", "answer_p99_us"):
                result[k + "_min"] = min(r[k] for r in group)
                result[k + "_max"] = max(r[k] for r in group)
            out.append(result)
    return out


def differences(rows, by_reader=False, *, comparisons=None):
    out = []
    if comparisons is None:
        comparisons = (("mmap", "Redis"), ("mmap", "eBPF"), ("eBPF", "Redis"))
    if by_reader:
        comparisons = (("locked", "buffered"), ("locked-directory", "buffered-directory"),
                       ("locked-directory", "locked"), ("buffered-directory", "buffered"),
                       ("ebpf", "buffered"), ("locked", "ebpf"), ("locked-directory", "ebpf"))
    for rate in sorted({r["load"] for r in rows}):
        group = {(r["arrival_seed"], r["backend"]): r for r in rows if r["load"] == rate}
        seeds = sorted({seed for seed, _ in group})
        for a, b in comparisons:
            def delta(k):
                return [group[s, a][k] - group[s, b][k] for s in seeds]
            cover = delta("timely_offered_pct")
            tail = delta("answer_p99_us")
            ratios = [group[s, a]["goodput"] / group[s, b]["goodput"] for s in seeds]
            out.append(dict(load=rate, first=a, second=b, pairs=len(seeds),
                            first_higher_goodput=sum(v > 0 for v in cover),
                            first_lower_p99=sum(v < 0 for v in tail),
                            median_goodput_delta=median(delta("goodput")),
                            median_goodput_ratio=median(ratios),
                            min_goodput_ratio=min(ratios), max_goodput_ratio=max(ratios),
                            median_coverage_delta_pp=median(cover),
                            min_coverage_delta_pp=min(cover), max_coverage_delta_pp=max(cover),
                            median_p99_delta_us=median(tail)))
    return out


def collect_periods(bins, row, periods):
    # Attribute a reply to its arrival bin, including when it comes back
    # after the burst. Keep transition bins separate so the totals add up.
    start = row["ms"]
    states = {0: "between", 1_000_000: "burst"}
    for i in range(start, 2 * start):
        state = states.get(bins["on_ns"][i], "transition")
        counts = periods[row["load"], row["backend"], state]
        counts["ms"] += 1
        counts["offered"] += bins["offered"][i]
        counts["generator_late"] += bins["generator_late"][i]
        counts["held_back"] += bins["local_rejected"][i] + bins["suppressed"][i]
        counts["sent"] += bins["sent"][i]
        counts["timely"] += bins["hits"][i] + bins["misses"][i]
        counts["timeouts"] += bins["timeouts"][i]


def period_summary(periods, rows, *, arms=ARMS):
    # Pool equal-length phases, so the three contributions sum to the
    # arithmetic mean goodput. The main summary reports medians instead.
    results = []
    for load in sorted({r["load"] for r in rows}):
        for arm in arms:
            cases = [r for r in rows if r["load"] == load and r["backend"] == arm]
            duration = sum(r["ms"] for r in cases)
            total = Counter()
            for state in ("between", "burst", "transition"):
                c = periods[load, arm, state]
                base = periods[200000, arm, state]
                assert c["ms"] == base["ms"] > 0
                assert c["offered"] == c["sent"] + c["generator_late"] + c["held_back"]
                assert c["sent"] == c["timely"] + c["timeouts"]
                total.update(c)
                results.append(dict(load=load, backend=arm, state=state, **c,
                                    offered_rate=1000 * c["offered"] / c["ms"],
                                    send_rate=1000 * c["sent"] / c["ms"],
                                    goodput=1000 * c["timely"] / c["ms"],
                                    contribution=1000 * c["timely"] / duration,
                                    gain_over_200k=1000 * (c["timely"] - base["timely"]) / duration,
                                    generator_late_pct=100 * c["generator_late"] / c["offered"],
                                    client_gated_pct=100 * c["held_back"] / c["offered"]))
            for key in ("offered", "sent", "generator_late", "timeouts", "ms"):
                assert total[key] == sum(r[key] for r in cases)
            assert total["timely"] == sum(r["hits"] + r["misses"] for r in cases)
    return results


def check(source, with_replay, by_reader=False, high=False, million=None):
    stream = raw(source)
    meta = next(stream)
    assert meta["args"][:2] == ["-accel", "kvm"] and meta["fs"] == "UKV_FS type=0xef53"
    plan = controls() if by_reader else matrix(rates=HIGH_RATES if high else RATES)
    if million:
        extra = raw(million)
        second = next(extra)
        for key in ("args", "cpu", "host", "kernel_sha256", "boot", "qemu", "siblings", "fs"):
            assert meta[key] == second[key], key
        for path, digest in meta["files"].items():
            if path not in ("/ukv-plan.json", "/empty.ext4"):
                assert second["files"][path] == digest, path
        meta["million_boot"] = second
        stream = chain(stream, extra)
        plan.extend(matrix(rates=(1000000,)))
    arms = READERS if by_reader else ARMS
    prev = {}
    # The higher sweep repeats all 12 arrival schedules at 200k in a fresh boot.
    reference = HERE / "trials.csv" if high else HERE.parent / "summary.csv"
    with reference.open() as f:
        for r in csv.DictReader(f):
            if high and r["backend"] != "mmap":
                continue
            if r["demand"] == "combined" and (not (by_reader or high) or r["load"] == "200000"):
                prev[int(r["load"]), int(r["arrival_seed"])] = r
    assert len(prev) == (12 if high else 5 if by_reader else 20)
    trials, traces, totals, bursts = [], {}, Counter(), []
    periods, states_by_seed = defaultdict(Counter), {}
    for idx, (cfg, d) in enumerate(zip(plan, stream, strict=True)):
        assert cfg == d["config"]
        load, seed = cfg["rate"], cfg["seed"]
        client, warm, p, bins = d["rows"]
        if idx % len(arms) == 0:
            if with_replay:
                schedule = replay(cfg)
            else:
                schedule = client, {key: bins[key] for key in DEMAND}
            if old := prev.pop((load, seed), None):
                assert old["schedule_id"] == client["schedule_id"] and int(old["offered"]) == p["offered"]
            trace = traces.setdefault(load, {}).setdefault(seed, {})
            trace["offered"] = bins["offered"][p["ms"]:]
        try:
            cpu = verify(d, schedule)
        except AssertionError as e:
            raise ValueError(f"Trial {idx} failed verification for {cfg}") from e
        row = trial(idx, d, cpu, bursts)
        if high:
            # At a fixed seed the shared ON/OFF clock must be independent
            # of both the offered rate and the server's feedback.
            assert states_by_seed.setdefault(seed, bins["on_ns"]) == bins["on_ns"]
            collect_periods(bins, row, periods)
        trials.append(row)
        trace[row["backend"]] = [h + m for h, m in zip(bins["hits"][p["ms"]:], bins["misses"][p["ms"]:])]
        for phase in (warm, p):
            totals.update({k: phase[k] for k in ("offered", "generator_late", "suppressed",
                                                  "local_rejected", "sent", "hits", "misses",
                                                  "late", "unanswered")})
    assert not prev and len(trials) == len(plan)
    assert all(set(t) == {"offered", *arms} for group in traces.values() for t in group.values())
    print(f"{len(trials)} trials matched, {sum(map(len, traces.values()))} unique schedules")
    print(f"Both phases combined {dict(totals)}")
    return trials, traces, meta, bursts, periods


def report(template, out, rows, stats, traces, periods=None):
    fields = ("goodput", "timely_offered_pct", "timely_sent_pct", "answer_p99_us",
              "client_gated_pct", "generator_late_pct", "timeout_offered_pct", "offered_rate")
    for r in rows:
        g = traces[r["load"]][r["arrival_seed"]]
        g.setdefault("values", {})[r["backend"]] = {k: round(r[k], 5) for k in fields}
    data = dict(summary=stats, traces=traces)
    if periods:
        data["periods"] = periods
    payload = json.dumps(data, allow_nan=False, separators=(",", ":"))
    marker = '<script type="application/json" id="data">'
    head, tail = template.read_text().split(marker)
    out.write_text(head + marker + payload.replace("<", r"\u003c") + tail[tail.index("</script>"):])


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("source", type=Path, help="Run directory or archived measurements.jsonl.xz")
    parser.add_argument("out", type=Path, help="New output directory")
    parser.add_argument("--replay", action="store_true", help="Regenerate all schedules with the release binary")
    parser.add_argument("--archive", action="store_true", help="Also preserve the raw data")
    suite = parser.add_mutually_exclusive_group()
    suite.add_argument("--controls", action="store_true", help="Read the five-way lookup controls")
    suite.add_argument("--high", action="store_true", help="Read the 200k–700k/s sweep")
    parser.add_argument("--million", type=Path, help="Include the matching 1M/s sweep with --high")
    args = parser.parse_args()
    if not __debug__:
        parser.error("Python assertions are required")
    if args.million and not args.high:
        parser.error("--million requires --high")
    rows, traces, meta, bursts, periods = check(args.source, args.replay, args.controls,
                                               args.high, args.million)
    args.out.mkdir(parents=True)
    stats = medians(rows, args.controls)
    write(args.out / "trials.csv", rows)
    write(args.out / "bursts.csv", bursts)
    pooled = period_summary(periods, rows) if args.high else None
    if pooled:
        write(args.out / "periods.csv", pooled)
    write(args.out / "summary.csv", stats)
    write(args.out / "pairs.csv", differences(rows, args.controls))
    (args.out / "machine.json").write_text(json.dumps(meta, indent=2) + "\n")
    if not args.controls:
        report(HERE / "report.html", args.out / "report.html", rows, stats, traces, pooled)
    if args.archive:
        archive(args.source, args.out / "measurements.jsonl.xz")
        if args.million:
            archive(args.million, args.out / "million.jsonl.xz")


if __name__ == "__main__":
    main()
