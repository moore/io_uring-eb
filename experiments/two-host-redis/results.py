#!/usr/bin/env python3
"""Verify all trial records, pair by workload and schedule, and summarize."""
from argparse import ArgumentParser
from collections import defaultdict
import csv
import gzip
import json
from pathlib import Path
from statistics import median

from compare import ARMS, CASES, SWEEP_ARMS, N, add_sweep_options, check, validate, workload_grid


def extract(d, sweep=False):
    c, p = validate(d)
    size, demand, rate, ports = d["case"]
    arm = d["arm"]
    stats = d["server"]["stats"]
    devices = c["devices"]
    cpu = d["cpu_pct"]
    link = d["network"]
    cmd = d["bench"]
    check(int(cmd[cmd.index("--bytes")+1]) == size and cmd[cmd.index("--miss-every")+1] == "0",
          "not an all-hit fixture")
    check(len(c["sent_per_generator"]) == 3 and d["generator_cpus"] == "1-3", "generator placement")
    check(len(cpu) == 5 and c["request_writes"] == stats["received"], "workers or GET counts")
    check(c["partial_writes"] == 0 and c["blocked_writes"] == 0, "unexpected short/blocked GET")
    check(p["timeouts"] == p["unanswered"] + p["late"], "timeouts")
    tx_mbps = 8000 * link["tx_bytes"] / link["duration_ns"]
    share = devices[0]["rx_bytes"] * 100 / sum(n["rx_bytes"] for n in devices)
    info = d.get("hello", {}).get("index", {})
    if arm == "redis":
        check(stats["io_threads_active"] == 1, "Redis threaded I/O inactive")
    else:
        # Linux charges a whole page for the last partial record page.
        rounded = (d["snapshot_bytes"] + 4095) // 4096 * 4096
        check(info["locked_bytes"] == (rounded if arm == "mlock" else info["index_locked_bytes"]),
              "lock coverage differs from policy")
        check(d["server"]["admission"]["target_us"] == 700, "admission budget changed")
    extra = {}
    if sweep:
        check(p["suppressed"] == p["backoff"] + p["window_full"] + p["socket_blocked"]
              + p["shared_full"] and p["local_rejected"] == p["rtt_rejected"], "gate accounting")
        check(p["sent"] and p["hits"] and c["peak_live_per_stream"] > 0, "no timely replies")
        extra = dict(connections=d["connections"], run_peak_per_stream=c["peak_live_per_stream"],
                     run_peak_live=c["peak_live_total"], run_window_increases=c["window_increases"],
                     run_gets_per_read=stats["received"]/stats["socket_reads"] if arm == "warm" else None,
                     run_replies_per_send=stats["sent_frames"]/stats["output_calls"] if arm == "warm" else None,
                     backoff_pct=100*p["backoff"]/p["offered"],
                     rtt_rejected_pct=100*p["rtt_rejected"]/p["offered"],
                     late_pct=100*p["late"]/p["sent"], unanswered_pct=100*p["unanswered"]/p["sent"],
                     dispatch_p99_us=p["dispatch_lag_p99_us"],
                     busiest_io_pct=max(cpu[1:] if arm == "redis" else cpu[2:]))
    return dict(case=CASES.index(tuple(d["case"])), **extra, value_bytes=size, keys=N[size], demand=demand,
                target=rate, ports=ports, engine=arm, seed=d["seed"], schedule_id=c["schedule_id"],
                offered=p["offered"], sent=p["sent"], timely=p["hits"],
                coverage_pct=100*p["hits"]/p["offered"], missed_pct=100*p["timeouts"]/p["sent"],
                p50_us=p["answer_p50_us"], p99_us=p["answer_p99_us"],
                wire_p99_us=p["wire_answer_p99_us"], late=p["late"], unanswered=p["unanswered"],
                generator_late_pct=100*p["generator_late"]/p["offered"],
                gated_pct=100*(p["local_rejected"]+p["suppressed"])/p["offered"],
                window_full_pct=100*p["window_full"]/p["offered"],
                tx_mbps=tx_mbps, rx_mbps=8000*link["rx_bytes"]/link["duration_ns"],
                server_cores=sum(cpu)/100, first_cpu_pct=cpu[0], second_cpu_pct=cpu[1],
                run_client_cores=c["run_cpu_us"]/c["elapsed_us"], run_primary_rx_pct=share,
                run_verified_hits=c["verified_hits"], run_file_reads=stats.get("file_reads", ""),
                locked_bytes=info.get("locked_bytes", ""))


def read_trials(path, grid, sweep):
    groups = defaultdict(dict)
    schedules = {}
    binaries = defaultdict(set)
    versions = set()
    interfaces = set()
    links = set()
    arms = SWEEP_ARMS if sweep else ARMS
    arrivals = {}
    for f in sorted(path.glob("*.json.gz")):
        with gzip.open(f, "rt") as stream:
            data = json.load(stream)
        r = extract(data, sweep)
        i, arm, seed = r["case"], r["engine"], r["seed"]
        n = data.get("connections", 128)
        check((tuple(data["case"]), n) in grid and arm in arms,
              f"unexpected trial {f.name}")
        c = data["rows"][0]
        token = (c["schedule_id"], c["offered_per_stream"], r["offered"])
        key = (r["demand"], r["target"], seed)
        check(arrivals.setdefault(key, r["offered"]) == r["offered"], "aggregate demand changed")
        check(schedules.setdefault((key, n), token) == token, f"mismatched schedules for {f.name}")
        interfaces.add(tuple(dev["device"] for dev in c["devices"]))
        links.add(data["network"]["interface"])
        binaries["redis" if arm == "redis" else "kv"].add((data["binary_sha256"], data["generator_sha256"]))
        if arm == "redis":
            versions.add(data["server"]["stats"]["version"])
        check(seed not in groups[n, i, arm], "duplicate trial")
        groups[n, i, arm][seed] = r
    check(len(versions) == 1 and len(binaries) == 2 and all(len(b) == 1 for b in binaries.values()),
          "mixed or missing binaries")
    check(len(links) == 1 and len(interfaces) == (1 if sweep else 2)
          and len({names[0] for names in interfaces}) == 1, "interface mismatch")
    seeds = sorted(groups[grid[0][1], 0, arms[0]])
    check(len(seeds) >= len(arms) and len(seeds) % len(arms) == 0
          and seeds == list(range(60600, 60600 + len(seeds))), "use full, balanced sets of seeds")
    for case, n in grid:
        i = CASES.index(case)
        for arm in arms:
            check(sorted(groups[n, i, arm]) == seeds, f"missing matched trial at {n}, {i}, {arm}")
    print(f"Redis {versions.pop()}, {len(seeds)} matched runs per condition")
    return groups


def summarize(groups, sweep=False):
    for n, i, arm in sorted(groups, key=lambda key: (key[0], key[1], ARMS.index(key[2]))):
        trials = groups[n, i, arm]
        base = groups[n, i, "redis"]
        values = list(trials.values())
        summary = {k: values[0][k] for k in ("case", "engine", "value_bytes", "keys", "demand", "target", "ports")}
        if sweep:
            summary["connections"] = n
            for key in ("run_peak_per_stream", "run_peak_live", "run_window_increases", "backoff_pct",
                        "rtt_rejected_pct", "late_pct", "unanswered_pct", "dispatch_p99_us", "busiest_io_pct",
                        "run_gets_per_read", "run_replies_per_send"):
                summary[key] = median(t[key] for t in values) if values[0][key] is not None else None
        for key in ("offered", "sent", "timely", "p50_us", "p99_us", "wire_p99_us", "coverage_pct",
                    "missed_pct", "generator_late_pct", "gated_pct", "window_full_pct", "tx_mbps",
                    "server_cores", "first_cpu_pct", "second_cpu_pct", "run_primary_rx_pct"):
            summary[key] = median(t[key] for t in values)
        summary.update(runs=len(values), low=min(t["timely"] for t in values),
                       high=max(t["timely"] for t in values))
        if arm != "redis":
            changes = [100*(t["timely"]/base[seed]["timely"]-1) for seed, t in trials.items()]
            gains = [base[seed]["p99_us"]-t["p99_us"] for seed, t in trials.items()]
            summary.update(paired_gain_pct=median(changes), faster_runs=sum(x > 0 for x in changes),
                           paired_p99_saving_us=median(gains), lower_p99_runs=sum(x > 0 for x in gains))
        yield summary


def write_csv(path, rows):
    with path.open("w") as f:
        out = csv.DictWriter(f, fieldnames=list(rows[0]), lineterminator="\n")
        out.writeheader()
        for row in rows:
            out.writerow({k: round(v, 5) if isinstance(v, float) else v for k, v in row.items()})


def write_report(path, rows, sweep=False):
    # The HTML doubles as its own template. Regenerate the embedded data
    # without requiring a web server, JavaScript packages or a file fetch.
    template = (Path(__file__).parent / ("connections" if sweep else "") / "report.html").read_text()
    marker = '<script type="application/json" id="samples">'
    prefix, data = template.split(marker)
    suffix = data[data.index("</script>"):]
    payload = json.dumps(rows, allow_nan=False, separators=(",", ":")).replace("<", r"\u003c")
    path.write_text(prefix + marker + payload + suffix)


def main():
    p = ArgumentParser(description=__doc__)
    p.add_argument("input", type=Path)
    p.add_argument("out", type=Path)
    add_sweep_options(p)
    args = p.parse_args()
    sweep = bool(args.connection_sweep)
    groups = read_trials(args.input, workload_grid(p, args), sweep)
    trials = [r for key in sorted(groups) for _, r in sorted(groups[key].items())]
    rows = list(summarize(groups, sweep))
    args.out.mkdir(exist_ok=True, parents=True)
    write_csv(args.out / "trials.csv", trials)
    write_csv(args.out / "summary.csv", rows)
    write_report(args.out / "report.html", rows, sweep)
    print(f"{len(trials)} trials, {sum(r['run_verified_hits'] for r in trials):,} verified answers")
    for row in rows:
        print(row.get("connections", 128), row["case"], row["engine"], round(row["timely"]), round(row["p99_us"]),
              round(row["missed_pct"], 2), round(row["tx_mbps"]), row.get("faster_runs", ""))


if __name__ == "__main__":
    main()
