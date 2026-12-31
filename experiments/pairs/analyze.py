#!/usr/bin/env python3
"""Verify the archived paired-worker trials and rebuild their tables.

Unprefixed client metrics describe phase 1. warm_ covers phase 0, run_ covers
both phases through shutdown. CPU and PMU snapshots cover the interior of
phase 1, excluding approximately 100 ms at each end. Role IDs are zero based.
"""
import argparse
from collections import defaultdict
import csv
import hashlib
import json
import lzma
import math
from pathlib import Path
from statistics import mean, median, variance
import subprocess

# The retired launcher serialized its plan in this order. The guest sorted
# JSON keys, so restore the original order before checking the plan digest.
PLAN_KEYS = ("name", "mode", "variant", "profile", "build", "policy", "parked",
             "map", "pmu", "connections", "records", "bytes", "tables", "rate",
             "miss", "ms", "seed")
SUITES = {"uniform-reuse": 180, "uniform-read": 180, "rotating-reuse": 180,
          "rotating-read": 180, "controls": 72, "placement": 36,
          "routing": 54, "polling": 32, "pmu": 18}
RESULTS = Path(__file__).resolve().parent / "results"


CHECKS = ["UKV_TEST PASS /uring-kv-test", "UKV_PERF PASS"]
CLIENT_CPUS = [10, 12, 14, 11, 13, 15]
DEMAND = ("start_ms", "offered", "on_ns", "offered_on")
GATES = ("socket_blocked", "window_full", "backoff", "shared_full")
COUNTS = (*DEMAND[1:], "sent", "wire_starts", "generator_late", "suppressed",
          *GATES, "local_rejected", "rtt_rejected", "hits", "misses", "late",
          "unanswered", "timeouts")
RESOURCES = ("buffers", "preallocate", "ring_depth", "depth")
EVENTS = ("instructions", "cycles", "l2_data", "l2_inst")


def machine(meta, plan):
    assert meta["guest_checks"] == CHECKS and meta["fs"] == "UKV_FS type=0xef53"
    assert meta["args"][:2] == ["-accel", "kvm"] and "16,sockets=1,cores=8,threads=2" in meta["args"]
    assert meta["siblings"] == [f"{i & ~1}-{i | 1}" for i in range(16)]
    assert meta["boot"].endswith("online=0-15 ticks=100 clock=kvm-clock")
    files = meta["files"]
    assert {"/init", "/uring-kv", "/uring-kv-test", "/empty.ext4"} <= files.keys()
    assert ("/uring-lab" in files) == any(c["build"] == "lab" for c in plan)
    payload = (json.dumps(plan, indent=2) + "\n").encode()
    assert files["/ukv-plan.json"] == hashlib.sha256(payload).hexdigest()


def schedule(client, bins):
    return (client["schedule_id"], client["offered_per_stream"], *(bins[k] for k in DEMAND))


def replay(cfg, binary):
    """One generator reproduces the six-generator input without opening any sockets."""
    rate = cfg["rate"]
    args = [binary, "bench", "--demand-only", "--generators", "1",
            "--demand", "combined", "--traffic-profile", cfg["profile"],
            "--arrival-seed", str(cfg["seed"]), "--seed", "42", "--connections", "128",
            "--rates", f"{rate},{rate}", "--records", "65536", "--bytes", "4096",
            "--miss-every", "20", "--deadline-us", "2000", "--phase-ms", str(cfg["ms"]),
            "--sample-ms", "1"]
    meta, *rows = map(json.loads, subprocess.check_output(args).splitlines())
    assert meta["kind"] == "demand" and meta["traffic_profile"] == cfg["profile"]
    samples = [r for r in rows if r["kind"] == "sample"]
    return schedule(meta, {k: [r[k] for r in samples] for k in DEMAND})


def prefix(name, values):
    return {name + k: v for k, v in values.items() if isinstance(v, (int, float))}


def phases(d, row):
    cfg = d["config"]
    client, warm, p, bins = d["rows"]
    assert [r["kind"] for r in d["rows"]] == ["client", "phase", "phase", "bins"]
    assert client["timing"] == "scheduled_arrival_to_reply" and client["deadline_us"] == 2000
    assert client["seed"] == 42 and client["arrival_seed"] == cfg["seed"]
    assert client["traffic_profile"] == cfg["profile"] and client["demand"] == "combined"
    assert (client["burst_share"], client["burst_on_us"], client["burst_off_us"]) == (0.5, 5000, 15000)
    assert client["sample_ms"] == 1 and client["max_lag_us"] == 50
    assert client["virtual_clients"] == len(client["offered_per_stream"]) == len(client["sent_per_stream"]) == 128
    assert client["max_live_total"] is None and client["peak_live_per_stream"] <= 16
    assert client["largest_write_gets"] == 1 and client["target_gets_per_write"] == [1, 1]
    assert len(client["sent_per_generator"]) == len(client["generator_late_per_generator"]) == 6
    ms = cfg["ms"]
    assert bins["start_ms"] == list(range(2 * ms))
    assert all(len(bins[k]) == 2 * ms for k in COUNTS)
    assert sum(bins["offered"]) == sum(client["offered_per_stream"])
    assert sum(bins["generator_late"]) == sum(client["generator_late_per_generator"])
    sent = sum(bins["sent"])
    assert sent == sum(client["sent_per_generator"]) == sum(client["sent_per_stream"])
    assert sent == client["verified_hits"] + client["verified_misses"] + client["unanswered"]
    assert sum(bins["unanswered"]) == client["unanswered"]
    for i in range(2 * ms):
        assert bins["suppressed"][i] == sum(bins[k][i] for k in GATES)
        assert bins["offered"][i] == sum(bins[k][i] for k in (
            "sent", "local_rejected", "suppressed", "generator_late"))
        assert bins["sent"][i] == bins["hits"][i] + bins["misses"][i] + bins["timeouts"][i]
        assert bins["timeouts"][i] == bins["late"][i] + bins["unanswered"][i]
        if bins["sent"][i]:
            assert bins["dispatch_lag_p99_us"][i] <= client["max_lag_us"]
    for j, phase in enumerate((warm, p)):
        assert phase["load"] == cfg["rate"] and phase["ms"] == ms and phase["phase"] == j
        assert phase["off_rate"] == 0.5 * cfg["rate"] and phase["on_rate"] == 2.5 * cfg["rate"]
        part = slice(j * ms, (j + 1) * ms)
        assert all(phase[k] == sum(bins[k][part]) for k in COUNTS)
        assert phase["wire_starts"] == phase["sent"] and phase["useful_bytes"] == 4096 * phase["hits"]
        good = phase["hits"] + phase["misses"]
        assert math.isclose(phase["goodput"], good * 1000 / ms)
        assert math.isclose(phase["timely_offered_pct"], 100 * good / phase["offered"])
        assert math.isclose(phase["timely_sent_pct"], 100 * good / phase["sent"])
        for key, fano in (("offered", "offered_fano"), ("wire_starts", "wire_fano")):
            counts = bins[key][part]
            assert math.isclose(phase[fano], variance(counts) / mean(counts), abs_tol=1e-9)
        assert phase["answer_p99_us"] >= phase["wire_answer_p99_us"]
        metrics = prefix("", phase)
        metrics["client_gated"] = phase["local_rejected"] + phase["suppressed"]
        for k in ("generator_late", "client_gated", "backoff", "window_full",
                  "local_rejected", "timeouts", "late", "unanswered"):
            metrics[k + "_pct"] = 100 * metrics[k] / phase["offered"]
        row.update(prefix("" if j else "warm_", metrics))
    # Describe tails during fully ON or OFF milliseconds separately.
    # Partial transitions and bins without a verified answer have no vote.
    for state, nsec in (("on", 1_000_000), ("off", 0)):
        latencies = [bins["answer_p99_us"][i] for i in range(ms, 2 * ms)
                     if bins["on_ns"][i] == nsec and bins["sent"][i] > bins["unanswered"][i]]
        row[state + "_answer_bins"] = len(latencies)
        if latencies:
            row[state + "_bins_p99_over_500us_pct"] = 100 * mean(t > 500 for t in latencies)
    if cfg["profile"] == "hot":
        row["run_hot_sent_pct"] = 100 * client["sent_per_stream"][0] / sent
        late = sum(client["generator_late_per_generator"])
        if late:
            row["run_hot_generator_share_late_pct"] = 100 * client["generator_late_per_generator"][0] / late
    for k in ("timeout_cuts", "window_increases", "peak_live_per_stream", "elapsed_us"):
        row["run_" + k] = client[k]


def check_merge(total, parts):
    for key in parts[0]:
        combine = max if key.startswith(("max_", "local_peak_")) else sum
        assert total[key] == combine(p[key] for p in parts), key


def check_bytes(query, writer):
    # Every frame has a 13-byte header. Hash misses bypass the LSM search
    # counters, but the payload count still reconciles on every layout.
    hits = query["file_reads"] + query["mapped_values"]
    assert writer["sent_bytes"] == 13 * writer["sent_frames"] + 4096 * hits


def layout(cfg, tuning):
    receiver, *workers = cfg["map"].split(",")
    assert receiver == "0"
    if ":" in workers[0]:
        queries, writers = map(list, zip(*(map(int, w.split(":")) for w in workers)))
        assert tuning["cpu_map"] is None
        assert tuning["cpu_pairs"] == dict(receiver=0, queries=queries, writers=writers)
        policy = cfg["policy"]
        assert tuning["pair_routing"] == ("drain" if policy == "default" else policy)
    else:
        queries, writers = [int(workers[0])], list(map(int, workers[1:]))
        assert not tuning.get("cpu_pairs") and not tuning.get("pair_routing")
        assert tuning["cpu_map"] == dict(automatic_writers=False, receiver=0,
                                         query=queries[0], writers=writers)
    assert tuning["writers"] == len(writers)
    if cfg["parked"]:
        assert tuning["query_spins"] == tuning["writer_spins"] == tuning["receive_polls"] == 0
    return dict(receiver=[0], query=queries, writer=writers, generator=CLIENT_CPUS)


def verify_pairs(srv, tuning, index, row):
    pairs = srv["pairs"]
    n = len(pairs)
    stats = srv["stats"]
    check_merge(stats, [p["query"] for p in pairs])
    for i, pair in enumerate(pairs):
        assert pair["writer"] == srv["writers"][i]
        assert pair["writer_idle"] == srv["writer_idle"][i]
        check_bytes(pair["query"], pair["writer"])
        for key in RESOURCES:
            share = tuning[key] // n + (i < tuning[key] % n)
            assert pair["resources"][key] == max(int(key == "depth"), share), key
        assert pair["resources"]["id"] == i
        expected = index
        if index and index["mode"] == "advisory":
            expected = dict(index, eligible_limit=96 // n)
            assert pair["query"]["peak_eligible"] <= expected["eligible_limit"]
        assert pair["index"] == expected
        load = pair["load"]
        assert load["active"] == load["outstanding"] == load["canceled"] == 0
        assert load["admitted"] == load["completed"] == pair["writer"]["sent_frames"]
        if index:
            assert load["admitted"] == pair["query"]["searches"]
        assert load["peak_active"] <= load["peak"] <= stats["max_outstanding"]
    totals = {k: sum(p["load"][k] for p in pairs) for k in pairs[0]["load"]}
    assert totals["completed"] == stats["completed"]
    assert totals["migrations_in"] == totals["migrations_out"]
    assert 0 < totals["assignments"] <= stats["max_connections"]
    if tuning["pair_routing"] != "drain":
        assert totals["migrations_in"] == 0
    row.update(run_assignments=totals["assignments"], run_migrations=totals["migrations_in"],
               run_migrations_per_1k=1000 * totals["migrations_in"] / totals["completed"])


def server(d, row, cpus):
    cfg, h, srv = d["config"], d["hello"], d["server"]
    client, warm, p, _ = d["rows"]
    tuning, index, s, admission = h["tuning"], h["index"], srv["stats"], srv["admission"]
    nq, nw = len(cpus["query"]), len(cpus["writer"])
    assert srv["kind"] == "final" and srv["threads"] == 1 + nq + nw
    assert len(srv["writers"]) == len(srv["writer_idle"]) == nw
    assert len(srv["pairs"]) == (nq if tuning.get("cpu_pairs") else 0)
    assert h["lookup"] == cfg["mode"] and h["fixed_file"] and tuning["lsm_tables"] == cfg["tables"]
    assert s["received"] == warm["sent"] + p["sent"]
    assert s["framing_errors"] == s["io_errors"] == s["canceled"] == s["canceled_frames"] == 0
    assert s["rejected_full"] == s["rejected_blocked"] + s["rejected_stream"] + s["rejected_global"]
    assert s["rejected_full"] + s["expired_on_arrival"] == client["unanswered"]
    completed = s["received"] - client["unanswered"]
    assert s["admitted"] == s["completed"] == s["sent_frames"] == admission["retired"] == completed
    assert admission["target_us"] == 700 and admission["outstanding"] == 0
    assert s["file_reads"] + s["mapped_values"] == client["verified_hits"]
    check_bytes(s, s)
    assert s["file_sqes"] == s["file_cqes"] and s["advice_sqes"] == s["advice_cqes"]
    assert s["record_population_errors"] == s["population_errors"] == s["discard_errors"] == 0
    if cfg["mode"] == "hash":
        assert index is None and s["index_pages"] == s["searches"] == 0
    else:
        advisory = cfg["variant"] == "advisory"
        assert index["mode"] == ("advisory" if advisory else "locked")
        assert index["eligible_limit"] == (96 if advisory else None)
        assert index["records"] == ("reuse" if advisory else cfg["variant"])
        assert index["locked_bytes"] == (0 if advisory else 1056 * 1024)
        assert index["mapped_bytes"] == 1056 * 1024 and index["fence_bytes"] == 6976
        assert s["searches"] == completed and s["index_pages"] > 0
        assert advisory or s["mapped_pages"] == s["index_pages"]
        row.update(prefix("index_", index))
    check_merge(s, srv["writers"])
    if srv["pairs"]:
        verify_pairs(srv, tuning, index, row)
    row.update(queries=nq, writers=nw, routing=tuning.get("pair_routing"),
               **prefix("run_", s), **prefix("run_admission_", admission))
    for key in (*RESOURCES, "channel_capacity", "initial_limit", "per_connection", "write_batch",
                "query_spins", "writer_spins", "receive_polls"):
        row["plan_" + key] = tuning[key]
    assert s["allocated_buffers"] <= tuning["buffers"]
    assert admission["ceiling"] == tuning["channel_capacity"]
    row["run_rejection_pct"] = 100 * s["rejected_full"] / s["received"]
    for key in ("file_enters", "advice_sqes", "file_sqes", "index_pages", "record_populates",
                "record_reuses", "buffer_stalls", "depth_stalls", "output_calls", "ring_enters"):
        row["run_" + key + "_per_get"] = s[key] / completed
    counts = [w["sent_frames"] for w in srv["writers"]]
    row.update(run_writer_max_over_mean=max(counts) / mean(counts),
               run_writer_min_over_mean=min(counts) / mean(counts),
               run_query_max_over_mean=max(counts) / mean(counts) if srv["pairs"] else 1)


def counters(a, b):
    assert a.keys() == b.keys() == set(EVENTS)
    for event in EVENTS:
        start, end = a[event], b[event]
        assert start["enabled"] == start["running"] < end["running"] == end["enabled"]
        assert end["count"] >= start["count"]
    return {k: b[k]["count"] - a[k]["count"] for k in EVENTS}


def check_control(c):
    loop = counters(c["loop_before"], c["loop_after"])
    assert math.isclose(loop["instructions"], c["expected"], rel_tol=0.015)
    small, large = [counters(c[k]["before"], c[k]["after"]) for k in ("small", "large")]
    assert c["small"]["loads"] == c["large"]["loads"]
    assert large["cycles"] > small["cycles"]
    assert small["l2_data"] / c["small"]["loads"] < 0.05
    assert 0.8 < large["l2_data"] / c["large"]["loads"] < 1.3


def pmu(counts):
    return dict(**prefix("pmu_", counts), pmu_ipc=counts["instructions"] / counts["cycles"],
                pmu_l2_data_mpki=1000 * counts["l2_data"] / counts["instructions"])


def role_stats(d, role, i, row, task):
    srv, c = d["server"], d["rows"][0]
    if role == "generator":
        offered = sum(c["offered_per_stream"][i::6])
        sent = c["sent_per_generator"][i]
        late = c["generator_late_per_generator"][i]
        assert sent == sum(c["sent_per_stream"][i::6]) and sent + late <= offered
        task.update(run_offered=offered, run_sent=sent, run_generator_late=late,
                    run_generator_late_pct=100 * late / offered)
        row["run_generator_late_max_pct"] = max(row.get("run_generator_late_max_pct", 0),
                                                task["run_generator_late_pct"])
        return
    if role == "receiver":
        idle = srv["receiver_idle"]
    else:
        pair = srv["pairs"][i] if srv["pairs"] else None
        if pair:
            task.update(run_cpu_pct=pair[role + "_cpu_pct"], run_elapsed_s=pair["elapsed_s"])
        if role == "writer":
            idle = srv["writer_idle"][i]
            task.update(prefix("run_", srv["writers"][i]))
        else:
            # Classic exposes the one query's counters at the top level.
            q = pair or srv
            idle = q["query_idle"]
            stats = q["query"] if pair else q["stats"]
            resources = pair["resources"] if pair else d["hello"]["tuning"]
            task.update(prefix("run_depth_", q["read_depth"]))
            task.update(prefix("run_turn_", q["query_turn"]))
            task.update({"plan_" + k: resources[k] for k in RESOURCES})
            qindex = pair["index"] if pair else d["hello"]["index"]
            if qindex:
                task["plan_eligible_pages"] = qindex["eligible_limit"]
            if pair:
                task.update(prefix("run_load_", pair["load"]))
            else:
                task.update(run_load_completed=stats["completed"], run_load_peak=stats["max_outstanding"])
            for k in ("searches", "tables_visited", "index_pages", "mapped_pages", "file_reads",
                      "mapped_values", "file_enters", "file_sqes", "advice_sqes", "record_reuses",
                      "record_populates", "max_searches", "max_reads", "max_buffers", "max_queued",
                      "allocated_buffers", "buffer_stalls", "depth_stalls", "peak_eligible"):
                task["run_" + k] = stats[k]
    assert idle["hits"] <= idle["polls"]
    if d["config"]["parked"]:
        assert idle["polls"] == 0
    task.update(prefix("run_idle_", idle))
    for key in ("polls", "hits", "parks"):
        column = f"run_{role}_{key}"
        row[column] = row.get(column, 0) + idle[key]


def cpu(d, cpus, ident, row, roles):
    a, b = d["cpu"]
    elapsed = b[0] - a[0]
    ms = d["config"]["ms"]
    assert ms * 1e6 < a[0] < b[0] < 2 * ms * 1e6 and b[3] == a[3]
    assert len(a[2]) == len(b[2]) == 16
    row.update(sample_seconds=elapsed / 1e9, sample_start_ms=a[0] / 1e6, sample_end_ms=b[0] / 1e6,
               sample_minor_faults=b[5][0] - a[5][0], sample_major_faults=b[5][1] - a[5][1])
    # Only helper TIDs visible at *both* endpoints have an interval delta.
    # Keep this partial estimate separate from the named service roles.
    old, new = [{(w[0], w[1]): w[2] for w in snapshot[4]} for snapshot in (a, b)]
    both = old.keys() & new.keys()
    row.update(io_wq_before=len(old), io_wq_after=len(new), io_wq_matched=len(both),
               cpu_io_wq_pct=100 * sum(new[k] - old[k] for k in both) / elapsed)
    usage, events = defaultdict(list), {}
    expected = [(role, i, cpu) for role, ids in cpus.items() for i, cpu in enumerate(ids)]
    assert len({x[0] for x in a[1]}) == len(expected)
    for x, y, (role, i, pinned) in zip(a[1], b[1], expected, strict=True):
        name = {"receiver": "uring-lab" if d["config"]["build"] == "lab" else "uring-kv",
                "generator": "uring-kv", "query": "kv-query", "writer": "kv-write"}[role]
        if i and role in ("query", "writer"):
            name += str(i + 1)
        assert x[:3] == y[:3] and x[1:3] == [name, pinned] and y[3] >= x[3]
        pct = 100 * (y[3] - x[3]) / elapsed
        usage[role].append(pct)
        task = dict(ident, role=role, id=i, cpu=pinned, cpu_pct=pct,
                    runtime_ns=y[3] - x[3], user_ticks=y[4] - x[4], system_ticks=y[5] - x[5])
        role_stats(d, role, i, row, task)
        if "pmu" in d and role == "query":
            events[name] = counters(*(snapshot[name] for snapshot in d["pmu"]))
            task.update(pmu(events[name]))
        roles.append(task)
    row.update(cpu_receive_pct=usage["receiver"][0], cpu_queries_pct=sum(usage["query"]),
               cpu_writers_pct=sum(usage["writer"]), cpu_generators_pct=sum(usage["generator"]))
    row["cpu_server_pct"] = row["cpu_receive_pct"] + row["cpu_queries_pct"] + row["cpu_writers_pct"]
    for role in ("receiver", "query", "writer"):
        for stat in ("polls", "hits", "parks"):
            k = f"run_{role}_{stat}"
            row[k + "_per_get"] = row[k] / row["run_completed"]
    for role in ("query", "writer", "generator"):
        values = usage[role]
        row[f"cpu_{role}_max_pct"] = max(values)
        row[f"cpu_{role}_min_pct"] = min(values)
        row[f"cpu_{role}_spread_pp"] = max(values) - min(values)
    if events:
        assert all(snapshot.keys() == events.keys() for snapshot in d["pmu"])
        totals = {k: sum(e[k] for e in events.values()) for k in EVENTS}
        row.update(pmu(totals))
        # Bins use scheduled arrival time. Some boundary requests actually
        # run outside the PMU window and vice versa, so label this estimate.
        bins = d["rows"][-1]
        sample = slice(ms + 100, 2 * ms - 100)
        answers = sum(sum(bins[k][sample]) for k in ("hits", "misses", "late"))
        row["pmu_answers_est"] = answers
        for k in EVENTS:
            row[f"pmu_{k}_per_answer_est"] = totals[k] / answers


def check(stream, binary):
    meta = next(stream)
    plan, trials, roles = [], [], []
    schedules, arrivals, states = {}, {}, {}
    for i, d in enumerate(stream):
        cfg = d["config"]
        try:
            assert set(cfg) == set(PLAN_KEYS)
            plan.append({k: cfg[k] for k in PLAN_KEYS})
            assert cfg["pmu"] == ("pmu" in d)
            assert ("pmu_control" in d) == (cfg["pmu"] and i == 0)
            if "pmu_control" in d:
                check_control(d["pmu_control"])
            client, _, _, bins = d["rows"]
            seed, rate, profile = cfg["seed"], cfg["rate"], cfg["profile"]
            key = (seed, rate, profile)
            observed = schedule(client, bins)
            if key not in schedules:
                schedules[key] = replay(cfg, binary) if binary else observed
            assert schedules[key] == observed
            # Stream selection has a separate RNG. Changing only the profile
            # preserves arrival counts and changing rate preserves ON epochs.
            assert arrivals.setdefault((seed, rate), observed[2:]) == observed[2:]
            assert states.setdefault(seed, bins["on_ns"]) == bins["on_ns"]
            ident = dict(order=i + 1, variant=cfg["variant"], profile=profile, load=rate,
                         arm=cfg["name"], arrival_seed=seed, schedule_id=client["schedule_id"])
            row = dict(ident, build=cfg["build"], cpu_map=cfg["map"])
            phases(d, row)
            cpus = layout(cfg, d["hello"]["tuning"])
            server(d, row, cpus)
            cpu(d, cpus, ident, row, roles)
            trials.append(row)
        except (AssertionError, KeyError, ValueError) as error:
            raise ValueError(f"Trial {i} failed validation for {cfg}") from error
    machine(meta, plan)
    print(f"Verified {len(trials)} trials on {len(schedules)} matched schedules")
    for prefix_ in ("warm_", ""):
        missed, offered = [sum(r[prefix_ + k] for r in trials) for k in ("generator_late", "offered")]
        print(f"{prefix_}generator_late={missed}/{offered} ({100 * missed / offered:.3f}%)")
    return meta, trials, roles


COMPARISONS = {
    "placement": [("paired", "rotated"), ("paired", "split"), ("rotated", "split")],
    "routing": [("drain", "static"), ("drain", "initial"), ("initial", "static")],
    "polling": [("paired", "classic"), ("paired-parked", "classic-parked"),
                ("classic-parked", "classic"), ("paired-parked", "paired")],
}
DEFAULT = [("two", "classic"), ("paired", "classic"), ("paired", "two")]


def summaries(trials, suite):
    workloads = defaultdict(lambda: defaultdict(dict))
    for r in trials:
        arm = workloads[r["variant"], r["profile"], r["load"]][r["arm"]]
        assert r["arrival_seed"] not in arm
        arm[r["arrival_seed"]] = r
    summary, pairs, matched = [], [], []
    for (variant, profile, load), arms in sorted(workloads.items()):
        group = dict(variant=variant, profile=profile, load=load)
        for name, entries in sorted(arms.items()):
            rows = list(entries.values())
            result = dict(group, arm=name, schedules=len(rows))
            for k in rows[0]:
                if k not in ("order", "load", "arrival_seed") and isinstance(rows[0][k], (int, float)):
                    result[k] = median(r[k] for r in rows)
            for k in ("goodput", "answer_p99_us", "timely_offered_pct", "generator_late_pct"):
                result[k + "_min"] = min(r[k] for r in rows)
                result[k + "_max"] = max(r[k] for r in rows)
            summary.append(result)
        # Divide (or subtract) within a schedule before taking medians.
        for first, second in COMPARISONS.get(suite, DEFAULT):
            assert arms[first].keys() == arms[second].keys()
            comparison = dict(group, first=first, second=second)
            changes = []
            for seed in sorted(arms[first]):
                a, b = arms[first][seed], arms[second][seed]
                assert a["schedule_id"] == b["schedule_id"]
                change = dict(goodput_ratio=a["goodput"] / b["goodput"],
                              goodput_delta=a["goodput"] - b["goodput"],
                              p99_ratio=a["answer_p99_us"] / b["answer_p99_us"],
                              p99_delta_us=a["answer_p99_us"] - b["answer_p99_us"],
                              coverage_delta_pp=a["timely_offered_pct"] - b["timely_offered_pct"],
                              generator_late_delta_pp=a["generator_late_pct"] - b["generator_late_pct"],
                              server_cpu_delta_pp=a["cpu_server_pct"] - b["cpu_server_pct"])
                changes.append(change)
                matched.append(dict(comparison, arrival_seed=seed, schedule_id=a["schedule_id"], **change))
            result = dict(comparison, pairs=len(changes),
                          first_higher_goodput=sum(c["goodput_delta"] > 0 for c in changes),
                          first_lower_p99=sum(c["p99_delta_us"] < 0 for c in changes))
            for key in changes[0]:
                result["median_" + key] = median(c[key] for c in changes)
            for key in ("goodput_ratio", "p99_delta_us", "coverage_delta_pp"):
                result["min_" + key] = min(c[key] for c in changes)
                result["max_" + key] = max(c[key] for c in changes)
            pairs.append(result)
    return summary, pairs, matched


def write(path, rows):
    # Mixed layouts share one schema. Fields absent on a given arm stay blank.
    fields = dict.fromkeys(k for row in rows for k in row)
    with path.open("w", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=fields, lineterminator="\n")
        writer.writeheader()
        for row in rows:
            writer.writerow({k: round(v, 6) if isinstance(v, float) else v for k, v in row.items()})


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("out", type=Path, help="Fresh directory for verified tables")
    parser.add_argument("--client", type=Path, help="Also replay arrivals offline with this uring-kv binary")
    args = parser.parse_args()
    if not __debug__:
        parser.error("Validation requires Python assertions")
    if args.out.exists():
        parser.error("Choose a fresh output directory")
    args.out.mkdir(parents=True)
    for suite, count in SUITES.items():
        source, dest = RESULTS / suite, args.out / suite
        print(suite)
        with lzma.open(source / "measurements.jsonl.xz", "rt") as f:
            meta, trials, roles = check(map(json.loads, f), args.client)
        assert len(trials) == count
        summary, pairs, matched = summaries(trials, suite)
        dest.mkdir()
        (dest / "machine.json").write_text(json.dumps(meta, indent=2) + "\n")
        for name, rows in (("trials", trials), ("roles", roles), ("summary", summary),
                           ("pairs", pairs), ("matched", matched)):
            write(dest / (name + ".csv"), rows)
        for path in dest.iterdir():
            if path.read_bytes() != (source / path.name).read_bytes():
                raise ValueError(f"Rebuilt table differs from the archive: {path}")
    print(f"All {sum(SUITES.values())} trials verified. Rebuilt tables match the archive.")


if __name__ == "__main__":
    main()
