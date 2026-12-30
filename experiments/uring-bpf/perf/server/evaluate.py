#!/usr/bin/env python3
"""Verify every GET and match each observation to the same workload and seed."""
import argparse
from collections import defaultdict
from contextlib import nullcontext
import gzip
import json
from pathlib import Path
from statistics import median
from zipfile import ZipFile, ZipInfo, ZIP_DEFLATED, ZIP_STORED

import run
from analyze import require, summarize, write

HERE = Path(__file__).resolve().parent
REPEATS = run.REPEATS
SIBLING = {"rx": 1, "query": 3, "tx": 5, "spare": 9}
FIELDS = ("suite", "connections", "requested_s", "miss_every", "mode", "tables", "variant")
EXTRA = ("rx_user_pct", "rx_kernel_pct", "writer_sum_pct", "writer_max_pct",
         "writer_kernel_sum_pct", "query_polls_get", "rx_polls_get", "writer_polls_get",
         "query_parks_get", "admission_initial", "admission_final", "admission_peak",
         "outstanding_peak", "max_queued", "max_queued_replies", "buffer_stalls",
         "depth_stalls", "blocked_writes", "rejected_global_pct", "rejected_stream_pct",
         "rejected_blocked_pct", "expired_pct", "frames_write", "gets_read",
         "callbacks_get", "idle_callbacks_get", "tables_get", "writer_count", "bpf_idle_callbacks",
         "redis_main_pct", "redis_io_sum_pct", "redis_io_max_pct",
         "admission_mean_us", "admission_clock_reads", "admission_drains", "admission_windows")


def reconcile(suite, i, d):
    c, serv = d["config"], d["server"]
    mode, v, s = c["mode"], c["variant"], serv["stats"]
    w = 1 if v == "one" else 2 if v == "two" or v in SIBLING else 3
    if c["name"].startswith("single-"):
        w = 1
    elif c["name"].startswith("triple-"):
        w = 3
    if v in SIBLING:
        require(d["pressure"]["cpu"] == SIBLING[v] and d["pressure"]["iterations"] > 0,
                "sibling control missing")
    else:
        require("pressure" not in d, "unexpected competing thread")
    if mode == "redis":
        require(s["version"] == "8.0.5", "different Redis version")
    elif mode.startswith("old-"):
        require("lookup" not in d["hello"], "expected pre-integration binary")
    else:
        require(d["hello"]["lookup"] == mode and d["hello"]["fixed_file"] is True,
                "wrong compile-time backend or snapshot registration")
        if mode == "ebpf":
            require(s["bpf_callbacks"] >= s["bpf_enters"] and
                    s["bpf_idle_callbacks"] <= s["bpf_callbacks"], "bad callback counts")
        else:
            require("bpf_enters" not in s, "unexpected BPF build")
    # The existing TCP analyzer checks every phase and sample, sent/late/missing,
    # per-stream use, placement, storage activity, search I/O and server receipts.
    legacy = {"ebpf": "group", "old-ebpf": "group", "old-rust": "rust"}.get(mode, mode)
    normalized = dict(bpf_enters=0, bpf_submits=0, bpf_jit_bytes=0)
    normalized.update(s)
    view = dict(d, config=dict(c, mode=legacy), server=dict(serv, stats=normalized))
    r = summarize(suite, i, view, writer_count=w)
    start, end = d["cpu"]
    a, b = start[1], end[1]
    require([x[:3] for x in a] == [x[:3] for x in b], "sampled thread identity changed")
    require(end[0]-start[0] > (c["ms"]-300)*1e6, "short CPU sample")
    require(start[3] == end[3] == 0, "server read from backing storage")
    dt = end[0]-start[0]
    runtime = [(y[3]-x[3])*100/dt for x,y in zip(a,b,strict=True)]
    system = [(y[5]-x[5])*1e9/dt for x,y in zip(a,b,strict=True)]
    require(all(0 <= x <= 102 for x in runtime), "implausible thread CPU")
    p = [e for e in d["rows"] if e["kind"] == "phase"][1]
    bins = [v for v in d["rows"] if v["kind"] == "sample" and v["phase"] == 1]
    require(all(v["ms"] == 100 and v["start_ms"] == c["ms"] + j*100
                for j,v in enumerate(bins)), "unexpected sample interval")
    require(sum(v["rtt_rejected"] for v in bins) == p["rtt_rejected"] <= p["local_rejected"],
            "client rejection accounting")
    low = min(bins, key=lambda v: v["goodput"])
    require(p["sent"] > 0 and p["sent"] >= p["hits"] + p["misses"] > 0,
            "no sends or useful answers")
    require(p["wire_answer_p99_us"] <= p["answer_p99_us"], "pacing reduced latency")
    require(p["useful_bytes"] == c["bytes"]*p["hits"], "useful byte count")
    require(sum(e["sent"]-e["unanswered"] for e in d["rows"] if e["kind"] == "phase")
            == r["full_completed"], "verified reply mismatch")
    r.update({k: None for k in EXTRA})
    r.update(variant=v if c["bytes"] else "empty", mode=mode, value_bytes=c["bytes"],
             sent=p["sent"], answered=p["sent"]-p["unanswered"],
             lowest_bin_start_ms=low["start_ms"]-c["ms"], lowest_bin_timely_s=low["goodput"],
             lowest_bin_sent_s=low["send_rate"], lowest_bin_local_rejected_s=low["local_rejected"]*10,
             local_rtt_rejected_s=p["rtt_rejected"]*1000/c["ms"],
             timeout_pct=p["timeouts"]*100/p["sent"], ontime_p99_us=p["p99_us"],
             paced_pct=p["paced_gets"]*100/p["sent"], local_rejected_s=p["local_rejected"]*1000/c["ms"],
             window_wait_pct=p["window_wait_pct"], generator_max_pct=max(runtime[len(a)-min(6,c["connections"]):]),
             server_cores=sum(runtime[:2+w])/100, sample_ms=dt/1e6,
             useful_mib_s=p["useful_bytes"]*1000/c["ms"]/(1024**2))
    window = c.get("live", 16)
    client = d["rows"][0]
    require(client["peak_live_per_stream"] <= window and
            client["largest_write_gets"] <= min(16, window), "send window exceeded")
    r.update(max_live=window, max_live_seen=client["peak_live_per_stream"],
             largest_write_gets=client["largest_write_gets"])
    if "live" in c:
        r["variant"] = f"window{window}"
    if mode == "redis":
        r.update(redis_main_pct=runtime[0], redis_io_sum_pct=sum(runtime[1:5]),
                 redis_io_max_pct=max(runtime[1:5]))
        return r
    expected = ["kv-query", "kv-write", "kv-write2", "kv-write3"][:1+w]
    require([x[1] for x in a[1:2+w]] == expected and serv["threads"] == 2+w and
            len(serv["writers"]) == w, "wrong roles")
    done, offered, adm = r["full_completed"], r["full_received"], serv["admission"]
    require(s["rejected_global"] + s["rejected_stream"] + s["rejected_blocked"] ==
            s["rejected_full"], "rejection totals")
    require(adm["retire_every"] == 10_000 and
            adm["clock_reads"] == 2*adm["drains"] + adm["count_windows"],
            "unexpected admission sampling")
    polls = [serv["receiver_idle"]["polls"], serv["query_idle"]["polls"],
             sum(idle["polls"] for idle in serv["writer_idle"])]
    if v == "park":
        require(not any(polls), "polling enabled")
    if v == "wide":
        require(adm["limit"] == adm["initial"] == adm["highest"] == adm["lowest"] == 256,
                "fixed limit not applied")
    r.update(rx_user_pct=(b[0][4]-a[0][4])*1e9/dt, rx_kernel_pct=system[0],
             writer_sum_pct=sum(runtime[2:2+w]), writer_max_pct=max(runtime[2:2+w]),
             writer_kernel_sum_pct=sum(system[2:2+w]), writer_count=w,
             query_polls_get=polls[1]/done, rx_polls_get=polls[0]/done, writer_polls_get=polls[2]/done,
             query_parks_get=serv["query_idle"]["parks"]/done, admission_initial=adm["initial"],
             admission_final=adm["limit"], admission_peak=adm["highest"], outstanding_peak=s["max_outstanding"],
             admission_mean_us=adm["estimated_total_us"]/done, admission_clock_reads=adm["clock_reads"],
             admission_drains=adm["drains"], admission_windows=adm["count_windows"],
             rejected_global_pct=s["rejected_global"]*100/offered, rejected_stream_pct=s["rejected_stream"]*100/offered,
             rejected_blocked_pct=s["rejected_blocked"]*100/offered, expired_pct=s["expired_on_arrival"]*100/offered,
             frames_write=done/s["output_calls"], gets_read=offered/s["socket_reads"],
             tables_get=s["tables_visited"]/done)
    for k in ("max_queued", "max_queued_replies", "buffer_stalls", "depth_stalls", "blocked_writes"):
        r[k] = s[k]
    if mode == "ebpf":
        events = done + s["index_pages"] + s["key_reads"]
        active = s["bpf_callbacks"] - s["bpf_idle_callbacks"]
        require(active <= events <= 16*active, "callbacks inconsistent with starts and completions")
        r.update(callbacks_get=s["bpf_callbacks"]/done, idle_callbacks_get=s["bpf_idle_callbacks"]/done,
                 bpf_idle_callbacks=s["bpf_idle_callbacks"])
    return r


def observation(folder, i, expected, get):
    name = f"trial-{i:03d}.json.gz"
    d = json.loads(gzip.decompress(get(name)))
    require(d["config"] == expected, f"plan mismatch at {folder}/{name}")
    try:
        return reconcile(folder, i, d)
    except Exception as exc:
        raise ValueError(f"{folder}/{name}: {exc}") from exc


def load(suites, src=None, partial=False):
    rows, manifests = [], {}
    for folder in suites:
        base = run.OUT / folder

        def get(name):
            return src.read(f"{folder}/{name}") if src else (base/name).read_bytes()

        meta = json.loads(get("meta.json"))
        plan = json.loads(get("plan.json"))
        require(set(meta["vcpus"]) == set(map(str, range(16))) and "ticks=100" in meta["boot"]
                and "kvm" in meta["args"] and meta["fs"] == "UKV_FS type=0xef53", "wrong VM")
        log = get("console.log").decode(errors="replace")
        for binary in ("uring-ebpf", "uring-kv"):
            require(f"UKV_TEST PASS /{binary}-test" in log, "TCP correctness check missing")
        if not partial:
            require("UKV_PERF PASS" in log and log.count("UKV_END") == len(plan), "incomplete run")
            require(plan == run.matrix(folder, REPEATS[folder], run.duration(folder)), f"unexpected plan {folder}")
            names = ([name for name in src.namelist() if name.startswith(folder+"/trial-")]
                     if src else list(base.glob("trial-*.json.gz")))
            require(len(names) == len(plan), "missing or extra trial")
        for name, sha in meta["files"].items():
            if name in ("/empty.ext4", "/ukv-plan.json"):
                continue
            key = name
            if name == "/init" and folder in ("single", "triple"):
                key = "/layout-init"
            elif name == "/init" and folder == "window":
                key = "/window-init"
            require(manifests.setdefault(key, sha) == sha, f"changed binary {name}")
        require(manifests.setdefault("kernel", meta["kernel_sha256"]) == meta["kernel_sha256"],
                "different kernel")
        for i, expected in enumerate(plan):
            if partial and not (base/f"trial-{i:03d}.json.gz").exists():
                break
            rows.append(observation(folder, i, expected, get))
    return rows


def grouped(rows, fields):
    groups = defaultdict(list)
    for r in rows:
        groups[tuple(r[k] for k in fields)].append(r)
    for group, matching in sorted(groups.items()):
        yield dict(zip(fields, group, strict=True)), matching


def summary(rows):
    result = []
    for attrs, trials in grouped(rows, FIELDS):
        seeds = [x["seed"] for x in trials]
        require(len(seeds) == len(set(seeds)), "duplicate seed")
        cell = dict(attrs, repeats=len(seeds))
        for name in trials[0]:
            if name in FIELDS or name in ("trial", "case", "seed"):
                continue
            values = [r[name] for r in trials if r[name] is not None]
            require(len(values) in (0, len(seeds)), f"inconsistent metric {name}")
            cell[name] = median(values) if values else None
            if name in ("timely_s", "answer_p99_us", "query_pct", "writer_max_pct", "rx_pct"):
                cell[name+"_min"] = min(values, default=None)
                cell[name+"_max"] = max(values, default=None)
        result.append(cell)
    return result


def controls(row):
    """All matches keep the same seed, workload, nominal rate and connection count."""
    suite, t, v, mode = (row[k] for k in ("suite", "tables", "variant", "mode"))
    if suite in ("main", "long", "miss"):
        if mode == "ebpf":
            return [("rust", t, "auto"), ("redis", 0, "auto"), ("hash", 0, "auto")]
        if mode in ("rust", "hash"):
            return [("redis", 0, "auto")]
    elif suite == "window":
        refs = [] if v == "window16" else [(mode, t, "window16")]
        if mode == "ebpf":
            refs.extend([("rust", t, v), ("redis", 0, v)])
        return refs
    elif suite == "payload" and v == "empty":
        return [(mode, t, "auto")]
    elif suite == "before" and mode in ("rust", "ebpf"):
        return [("old-" + mode, t, v)]
    elif suite in ("single", "triple") and v != "auto":
        return [(mode, t, "auto")]
    elif suite == "smt" and v != "spare":
        return [(mode, t, "spare")]
    elif suite in ("idle", "stage"):
        if suite == "stage" and v in ("one", "two", "lab"):
            return [(mode, t, "auto")]
        if v in ("park", "wide"):
            return [(mode, t, "lab")]
    return []


def compare(rows):
    changes = []
    metrics = ("timely_s", "answered_s", "sent_s", "answer_p99_us", "wire_p99_us")
    names = ("suite", "connections", "requested_s", "miss_every", "seed")
    for keys, block in grouped(rows, names):
        by_arm = {(r["mode"],r["tables"],r["variant"]):r for r in block}
        require(len(block) == len(by_arm), "duplicate comparison arm")
        for (mode, t, v), row in by_arm.items():
            for ref in controls(row):
                base = by_arm[ref]
                delta = dict(keys, mode=mode, tables=t, variant=v, ref_mode=ref[0],
                             ref_tables=ref[1], ref_variant=ref[2])
                for metric in metrics:
                    delta[metric+"_pct"] = 100*(row[metric]/base[metric]-1)
                for metric in ("silent_pct", "late_pct", "timeout_pct"):
                    delta[metric+"_points"] = row[metric]-base[metric]
                changes.append(delta)
    output = []
    for keys, pairs in grouped(changes, (*FIELDS, "ref_mode", "ref_tables", "ref_variant")):
        row = dict(keys, repeats=len(pairs))
        for key in pairs[0]:
            if key not in keys and key != "seed":
                values = [p[key] for p in pairs]
                row[key] = median(values)
                if key in ("timely_s_pct", "answer_p99_us_pct"):
                    row[key+"_min"] = min(values)
                    row[key+"_max"] = max(values)
                    row[key+"_higher"] = sum(x > 0 for x in values)
                    row[key+"_lower"] = sum(x < 0 for x in values)
        output.append(row)
    return output, changes


def save_evidence(path, suites):
    with ZipFile(path, "w") as z:
        for folder in suites:
            base = run.OUT/folder
            paths = [base/name for name in ("meta.json", "plan.json", "console.log")]
            for file in paths + sorted(base.glob("trial-*.json.gz")):
                data = file.read_bytes()
                if file.name == "console.log":
                    # Each UKV_DATA hex payload is already in the numbered JSON.
                    data = b"".join(line for line in data.splitlines(keepends=True)
                                    if not line.startswith(b"UKV_DATA "))
                z.writestr(ZipInfo(f"{folder}/{file.name}"), data,
                           ZIP_STORED if file.suffix == ".gz" else ZIP_DEFLATED)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--from-archive", type=Path, help="Replay the evidence without KVM")
    parser.add_argument("--out", type=Path, default=HERE/"results")
    parser.add_argument("--check", nargs="+", help="Check raw trials during a run, writing nothing")
    args = parser.parse_args()
    suites = args.check or list(REPEATS)
    with (ZipFile(args.from_archive) if args.from_archive else nullcontext()) as src:
        rows = load(suites, src, partial=bool(args.check))
    cells = summary(rows)
    print(f"{len(rows):,} verified trials in {len(cells)} cells. "
          f"{sum(r['full_completed'] for r in rows):,} verified replies across both phases.")
    if args.check:
        return
    paired, changes = compare(rows)
    out = args.out
    out.mkdir(exist_ok=True, parents=True)
    if not args.from_archive:
        save_evidence(out/"measurements.zip", suites)
    write(out/"trials.csv", rows)
    write(out/"summary.csv", cells)
    write(out/"paired.csv", paired)
    write(out/"differences.csv", changes)
    from dashboard import render
    render(out, cells, paired, rows)


if __name__ == "__main__":
    main()
