#!/usr/bin/env python3
"""Reconcile a native worker sweep, then compare layouts within each schedule.

Client metrics cover the second phase. CPU and run-queue samples cover the
middle of that phase. run_ fields count both phases through shutdown.
"""
import argparse
from collections import Counter, defaultdict
import json
import math
from pathlib import Path
from statistics import median
import sys

# Select the demand analyzer before its dependencies add the older KVM tools.
sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "demand/compare"))
import analyze
import bench
from measure import ARMS, BIN, CORES, HERE, check, names, native, plan


def verify_client(d, schedule):
    cfg = d["config"]
    c, warm, measured, bins = d["rows"]
    meta, arrivals = schedule
    assert [r["kind"] for r in d["rows"]] == ["client", "phase", "phase", "bins"]
    assert c["timing"] == "scheduled_arrival_to_reply" and c["deadline_us"] == 2000
    assert (c["seed"], c["arrival_seed"], c["traffic_profile"]) == (42, cfg["seed"], "uniform")
    assert (c["demand"], c["burst_share"], c["burst_on_us"], c["burst_off_us"]) == (
        "combined", 0.5, 5000, 15000)
    assert c["sample_ms"] == 1 and c["max_lag_us"] == 50
    assert c["virtual_clients"] == len(c["offered_per_stream"]) == len(c["sent_per_stream"]) == 128
    assert c["largest_write_gets"] == 1 and c["peak_live_per_stream"] <= 16
    assert c["max_live_total"] is None
    assert all(c[k] == meta[k] for k in ("schedule_id", "offered_per_stream"))
    assert all(bins[k] == arrivals[k] for k in check.DEMAND)
    ms = cfg["ms"]
    assert bins["start_ms"] == list(range(2 * ms))
    assert all(len(bins[k]) == 2 * ms for k in check.COUNTS)
    assert sum(bins["offered"]) == sum(c["offered_per_stream"])
    assert sum(bins["generator_late"]) == sum(c["generator_late_per_generator"])
    n = len(cfg["client_cpus"])
    assert len(c["sent_per_generator"]) == len(c["generator_late_per_generator"]) == n
    assert c["sent_per_generator"] == [sum(c["sent_per_stream"][i::n]) for i in range(n)]
    sent = sum(bins["sent"])
    assert sent == sum(c["sent_per_generator"]) == d["server"]["stats"]["received"]
    assert sent == c["verified_hits"] + c["verified_misses"] + c["unanswered"]
    assert sum(bins["unanswered"]) == c["unanswered"]
    if cfg["miss"] == 1:
        assert c["verified_hits"] == sum(bins["hits"]) == 0 and c["verified_misses"] > 0
    else:
        assert cfg["miss"] == 20 and c["verified_hits"] > 0
    for i in range(2 * ms):
        assert bins["suppressed"][i] == sum(bins[k][i] for k in check.DECISIONS)
        assert bins["offered"][i] == sum(bins[k][i] for k in (
            "sent", "local_rejected", "suppressed", "generator_late"))
        assert bins["sent"][i] == bins["hits"][i] + bins["misses"][i] + bins["timeouts"][i]
        assert bins["timeouts"][i] == bins["late"][i] + bins["unanswered"][i]
        if bins["sent"][i]:
            assert bins["dispatch_lag_p99_us"][i] <= c["max_lag_us"]
    for j, p in enumerate((warm, measured)):
        part = slice(j * ms, (j + 1) * ms)
        assert p["load"] == cfg["rate"] and p["ms"] == ms and p["phase"] == j
        assert p["off_rate"] == cfg["rate"] * 0.5 and p["on_rate"] == cfg["rate"] * 2.5
        assert all(p[k] == sum(bins[k][part]) for k in check.COUNTS)
        assert p["wire_starts"] == p["sent"] and p["useful_bytes"] == 4096 * p["hits"]
        good = p["hits"] + p["misses"]
        assert math.isclose(p["goodput"], good * 1000 / ms)
        assert math.isclose(p["timely_offered_pct"], 100 * good / p["offered"])
        assert math.isclose(p["timely_sent_pct"], 100 * good / p["sent"])
        assert p["answer_p99_us"] >= max(p["wire_answer_p99_us"], p["p99_us"])
        for key, fano in (("offered", "offered_fano"), ("wire_starts", "wire_fano")):
            assert math.isclose(p[fano], bench.fano(bins[key][part]), abs_tol=1e-9)


def verify_server(d):
    cfg, h, server = d["config"], d["hello"], d["server"]
    c, s = d["rows"][0], server["stats"]
    t, index = h["tuning"], h["index"]
    m, k, cpus = cfg["queries"], cfg["writers"], cfg["server_cpus"]
    assert d["initial_pages"] == native.PAGES and d["read_bytes"] == 0
    assert h["lookup"] == "rust" and h["fixed_file"] and h["table_policy"] == "warm"
    assert t["lsm_tables"] == 8 and server["threads"] == len(cpus)
    assert t["queries"] == len(server["queries"]) == m
    assert t["writers"] == len(server["writers"]) == len(server["writer_idle"]) == k
    mapping = dict(receiver=0, query=2, automatic_writers=False, writers=cpus[1+m:])
    if m > 1:
        mapping["queries"] = cpus[1:1+m]
    assert t["cpu_map"] == mapping
    if cfg["parked"]:
        assert t["receive_polls"] == 0
        if cfg["suite"] == "polling":
            assert t["query_spins"] == t["writer_spins"] == 0
    assert index["mode"] == cfg["index"] and index["records"] == "hybrid"
    assert index["fence_bytes"] == 6976 and index["record_bitmap_bytes"] == 8192
    locked = cfg["index"] == "locked"
    assert index["locked_bytes"] == index["mapped_bytes"] == (1056*1024 if locked else 0)
    assert s["framing_errors"] == s["io_errors"] == s["canceled"] == s["canceled_frames"] == 0
    assert s["rejected_full"] == sum(s["rejected_" + tag] for tag in ("blocked", "stream", "global"))
    assert s["rejected_full"] + s["expired_on_arrival"] == c["unanswered"]
    assert s["received"] - c["unanswered"] == s["admitted"] == s["completed"] == s["sent_frames"]
    a = server["admission"]
    assert a["retired"] == s["completed"] and a["outstanding"] == 0 and a["target_us"] == 700
    assert s["sent_bytes"] == 13 * s["completed"] + 4096 * c["verified_hits"]
    assert s["key_reads"] == c["verified_hits"] and s["allocated_buffers"] <= t["buffers"]
    if cfg["miss"] == 1:
        assert s["record_reads"] == s["record_reuses"] == s["file_sqes"] == 0
    for i, worker in enumerate(server["queries"]):
        q, resources = worker["query"], worker["resources"]
        assert worker["index"] == index and resources["id"] == i
        for key in ("buffers", "preallocate", "depth", "ring_depth"):
            assert resources[key] == t[key] // m + (i < t[key] % m)
        assert worker["admitted"] == q["searches"] == q["published"]
        assert q["allocated_buffers"] <= resources["buffers"]
        # The numeric fixture has unique 8-byte keys and no prefix collisions.
        assert q["key_reads"] == q["record_reads"] + q["record_reuses"]
        assert q["file_reads"] == q["record_reads"] == q["whole_values"]
        assert q["record_reuses"] == q["mapped_values"]
        assert q["mapped_pages"] == (q["index_pages"] if locked else 0)
        pages = q["index_pages"] - q["mapped_pages"]
        assert q["file_sqes"] == q["file_cqes"] == pages + q["record_reads"]
        assert q["file_bytes"] == 4096 * pages + 4112 * q["record_reads"]
    for parts in ([w["query"] for w in server["queries"]], server["writers"]):
        for key in parts[0]:
            aggregate = max if key.startswith("max_") else sum
            assert s[key] == aggregate(part[key] for part in parts), key
    assert s["searches"] == s["published"] == s["admitted"]


def cpu_rows(d, identity):
    cfg, srv, c = d["config"], d["server"], d["rows"][0]
    start, end = d["cpu"]
    elapsed = end["elapsed_ns"] - start["elapsed_ns"]
    assert cfg["ms"] * 1e6 < start["elapsed_ns"] < end["elapsed_ns"] < 2 * cfg["ms"] * 1e6
    assert start["read_bytes"] == end["read_bytes"]
    cpus = cfg["server_cpus"] + cfg["client_cpus"]
    assert len({t[0] for t in start["tasks"]}) == len(cpus)
    generators = len(cfg["client_cpus"])
    expected = [None, *names(cfg), *([None] * generators)]
    tasks = [("receiver", srv["stats"]["received"], srv["receiver_idle"])]
    tasks += [("query", w["admitted"], w["query_idle"]) for w in srv["queries"]]
    tasks += [("writer", w["sent_frames"], idle)
              for w, idle in zip(srv["writers"], srv["writer_idle"], strict=True)]
    tasks += [("generator", sent, {}) for sent in c["sent_per_generator"]]
    ids = Counter()
    for x, y, cpu, name, (role, gets, idle) in zip(
            start["tasks"], end["tasks"], cpus, expected, tasks, strict=True):
        assert x[:3] == y[:3] and y[2] == cpu and (name is None or name == y[1])
        runtime, wait, slices, minor, major = [b - a for a, b in zip(x[3:], y[3:], strict=True)]
        assert min(runtime, wait, slices, minor, major) >= 0
        if role == "query":
            assert major == 0
        if cfg["parked"] and (cfg["suite"] == "polling" or role == "receiver"):
            assert idle.get("polls", 0) == 0
        i = ids[role]
        ids[role] += 1
        gen = role == "generator"
        yield dict(identity, role=role, id=i, cpu=cpu, sample_seconds=elapsed/1e9,
                   cpu_pct=100*runtime/elapsed, runq_ms_s=1000*wait/elapsed,
                   slices_s=slices*1e9/elapsed, minor_faults=minor, major_faults=major,
                   run_gets=gets, run_polls=idle.get("polls"), run_poll_hits=idle.get("hits"),
                   run_parks=idle.get("parks"),
                   run_offered=sum(c["offered_per_stream"][i::generators]) if gen else None,
                   run_generator_late=c["generator_late_per_generator"][i] if gen else None)


def trial(i, d, roles):
    cfg, srv = d["config"], d["server"]
    c, warm, p, bins = d["rows"]
    identity = dict(suite=cfg["suite"], index=cfg["index"], miss_every=cfg["miss"],
                    workload="all_miss" if cfg["miss"] == 1 else "mixed_4k",
                    load=cfg["rate"], backend=cfg["name"],
                    arrival_seed=cfg["seed"], schedule_id=c["schedule_id"], order=i+1)
    row = dict(identity, **bench.summary(dict(client=c, phases=[warm, p])))
    row.update(warm_goodput=warm["goodput"], warm_answer_p99_us=warm["answer_p99_us"],
               warm_generator_late_pct=100*warm["generator_late"]/warm["offered"],
               client_gated_pct=100*(p["suppressed"]+p["local_rejected"])/p["offered"])
    for key in ("generator_late", "late", "unanswered", "timeouts"):
        row[key + "_pct"] = 100 * p[key] / p["offered"]
    for state in analyze.state_outcomes(bins, p["ms"]):
        if state["state"] in ("on", "off"):
            for metric in ("timely_pct", "generator_late_pct", "client_gated_pct"):
                row[state["state"] + "_" + metric] = state[metric]

    tasks = list(cpu_rows(d, identity))
    roles.extend(tasks)
    row["sample_seconds"] = tasks[0]["sample_seconds"]
    row["cpu_server_pct"] = sum(r["cpu_pct"] for r in tasks if r["role"] != "generator")
    for role in ("receiver", "query", "writer", "generator"):
        selected = [r for r in tasks if r["role"] == role]
        cpu = [r["cpu_pct"] for r in selected]
        row["cpu_" + role + "_pct"] = sum(cpu)
        row["cpu_busiest_" + role + "_pct"] = max(cpu)
        row["runq_" + role + "_ms_s"] = sum(r["runq_ms_s"] for r in selected)
        if role == "generator":
            continue
        gets = [r["run_gets"] for r in selected]
        if role != "receiver":
            row["run_" + role + "_max_over_mean"] = max(gets) * len(gets) / sum(gets)
        for key in ("polls", "poll_hits", "parks"):
            count = sum(r["run_" + key] for r in selected)
            row[f"run_{role}_{key}_per_get"] = count / sum(gets)
    s = srv["stats"]
    for key in ("received", "completed", "socket_reads", "ready_groups", "sent_bytes",
                "rejected_full", "rejected_stream", "rejected_global",
                "rejected_blocked", "max_outstanding", "record_reads", "mapped_values",
                "buffer_stalls", "depth_stalls", "allocated_buffers"):
        row["run_" + key] = s[key]
    for key in ("index_pages", "file_sqes", "file_enters", "ring_enters", "output_calls"):
        row["run_" + key + "_per_get"] = s[key] / s["completed"]
    row["run_gets_per_socket_read"] = s["received"] / s["socket_reads"]
    row["run_reuse_pct"] = 100 * s["mapped_values"] / c["verified_hits"] if c["verified_hits"] else None
    for key in ("initial", "limit", "highest"):
        row["run_admission_" + key] = srv["admission"][key]
    return row


def compare(rows):
    # Never mix machine placements, server builds, generator counts or index modes.
    groups = defaultdict(list)
    for r in rows:
        groups[r["suite"], r["index"], r["workload"], r["load"]].append(r)
    medians, pairs = [], []
    for (suite, index, workload, load), group in sorted(groups.items()):
        arms = ARMS[suite]
        base = dict(suite=suite, index=index, miss_every=group[0]["miss_every"], workload=workload)
        metrics = [k for k, v in group[0].items() if (v is None or isinstance(v, (int, float)))
                   and k not in ("load", "arrival_seed", "order", "miss_every")]
        for r in analyze.medians(group, arms=arms, metrics=metrics):
            medians.append(dict(base, **r))
        if suite in ("polling", "receiver"):
            contrasts = [(arms[i], arms[j]) for i, j in [(1, 0), (3, 2), (2, 0), (3, 1)]]
        else:
            contrasts = [(arms[1], arms[0]), (arms[2], arms[0]), (arms[2], arms[1])]
        values = {(r["backend"], r["arrival_seed"]): r for r in group}
        seeds = sorted({r["arrival_seed"] for r in group})
        assert len(group) == len(values) == len(arms) * len(seeds)
        for r in analyze.differences(group, comparisons=contrasts):
            matched = [(values[r["first"], seed], values[r["second"], seed]) for seed in seeds]
            assert all(a["schedule_id"] == b["schedule_id"] for a, b in matched)
            r["first_wins_both"] = sum(a["goodput"] > b["goodput"] and
                                        a["answer_p99_us"] < b["answer_p99_us"] for a, b in matched)
            for key in ("generator_late", "client_gated", "cpu_receiver", "cpu_busiest_query",
                        "cpu_busiest_writer", "cpu_server"):
                r[f"median_{key}_delta_pp"] = median(a[key+"_pct"]-b[key+"_pct"] for a, b in matched)
            pairs.append(dict(base, **r))
    return medians, pairs


def summarize_roles(roles):
    groups = defaultdict(list)
    fields = ("suite", "index", "miss_every", "workload", "load", "backend", "role", "id", "cpu")
    for r in roles:
        groups[tuple(r[k] for k in fields)].append(r)
    rows = []
    for key, group in sorted(groups.items()):
        row = dict(zip(fields, key), schedules=len(group))
        for k in ("cpu_pct", "runq_ms_s", "slices_s", "minor_faults", "major_faults",
                  "run_gets", "run_polls", "run_poll_hits", "run_parks", "run_offered",
                  "run_generator_late"):
            row[k] = median(r[k] for r in group) if group[0][k] is not None else None
        rows.append(row)
    return rows


def validate(source, replay=False, binaries=BIN, receiver=False):
    stream = native.read(source)
    meta = next(stream)
    machine = meta["machine"]
    assert machine["execution"] == "native" and machine["cpu_groups"] == CORES
    assert machine["fixture_pages"] == native.PAGES and machine["page_bytes"] == 4096
    reference = HERE.parent / "demand/compare/warm-redis/machine.json"
    assert machine["fixture"] == json.loads(reference.read_text())["fixture"]
    tests = plan(meta["smoke"], receiver)
    assert tests == meta["plan"], "Unexpected plan. Use --receiver for the separate diagnostic."
    schedules, epochs = {}, {}
    trials, roles, counts = [], [], Counter()
    for i, (cfg, d) in enumerate(zip(tests, stream, strict=True)):
        try:
            assert cfg == d["config"]
            key = cfg["seed"], cfg["rate"]
            if key not in schedules:
                # Demand-only replay covers arrival times and stream selection.
                # Miss frequency affects key selection after scheduling, so both
                # workloads must match the very same schedule.
                schedules[key] = check.replay(cfg, binaries) if replay else native.schedule_of(d)
            assert epochs.setdefault(cfg["seed"], d["rows"][3]["on_ns"]) == d["rows"][3]["on_ns"]
            verify_client(d, schedules[key])
            verify_server(d)
            row = trial(i, d, roles)
            trials.append(row)
            counts["trials"] += 1
            counts["verified_across_both_phases"] += d["server"]["stats"]["completed"]
            for k in ("offered", "generator_late", "sent", "unanswered", "late", "hits", "misses"):
                counts["measured_" + k] += row[k]
        except (AssertionError, ValueError, KeyError) as error:
            raise ValueError(f"Invalid trial {i} for {cfg}") from error
    counts["unique_schedules"] = len(schedules)
    summary, pairs = compare(trials)
    return machine, counts, dict(trials=trials, summary=summary, pairs=pairs, roles=roles,
                                 role_summary=summarize_roles(roles))


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("source", type=Path, help="Trial directory or measurements.jsonl.xz")
    p.add_argument("out", type=Path, help="Fresh output directory")
    p.add_argument("--receiver", action="store_true", help="Check the separate receiver diagnostic")
    p.add_argument("--archive", action="store_true", help="Include the complete measurements")
    p.add_argument("--replay", action="store_true", help="Regenerate the schedules without sockets")
    p.add_argument("--bin-dir", type=Path, default=BIN, help="Directory with uring-kv for --replay")
    args = p.parse_args()
    if not __debug__:
        p.error("Enable Python assertions")
    machine, counts, data = validate(args.source, args.replay, args.bin_dir, args.receiver)
    print(json.dumps(counts, indent=2))
    args.out.mkdir(parents=True)
    (args.out / "machine.json").write_text(json.dumps(machine, indent=2) + "\n")
    (args.out / "verified.json").write_text(json.dumps(counts, indent=2) + "\n")
    for key, rows in data.items():
        analyze.write(args.out / (key + ".csv"), rows)
    if args.archive:
        native.archive(args.source, args.out)


if __name__ == "__main__":
    main()
