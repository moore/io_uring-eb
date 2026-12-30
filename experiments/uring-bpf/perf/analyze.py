#!/usr/bin/env python3
"""Check every full run, then summarize only the second phase of each trial."""
import argparse
from collections import defaultdict
import csv
import gzip
import json
import re
from zipfile import ZipFile, ZIP_DEFLATED
from pathlib import Path
from statistics import median


def require(ok, what):
    if not ok:
        raise ValueError(what)


def load(run):
    meta = json.loads((run/"meta.json").read_text())
    plan = json.loads((run/"plan.json").read_text())
    native = meta.get("environment") == "native"
    if native:
        require(meta["uid"] > 0 and meta["ticks"] == 100 and meta["capabilities_dropped"] is True
                and meta["server"] == [0, 2, 4, 6, 8] and meta["clients"] == list(range(10, 16))
                and meta["filesystem"] == "ext4" and meta["kernel"]
                and re.fullmatch("[0-9a-f]{64}", meta["binary"]), "unverified native run")
    else:
        require(len(meta["vcpus"]) == 16 and "ticks=100" in meta["boot"], "unverified VM")
    require(len(list(run.glob("trial-*.json.gz"))) == len(plan), "incomplete run")
    for i, expected in enumerate(plan):
        path = run/f"trial-{i:03d}.json.gz"
        with gzip.open(path) as f:
            d = json.load(f)
        require(d["config"] == expected, f"plan mismatch {path}")
        if native:
            mode = expected["mode"]
            require(mode in ("rust", "hash", "fixture", "16", "group")
                    and d["hello"]["lookup"] == (None if mode in ("rust", "hash") else mode),
                    f"wrong native backend {path}")
        if "async_work" in d:
            hist = d["async_work"]
            require("Dropped: 0" in hist, "lost trace events")
            by_op = {int(op): int(n) for op, n in
                     re.findall(r"opcode:\s+(\d+)\s*\}\s+hitcount:\s+(\d+)", hist)}
            stats = d["server"]["stats"]
            reads = stats["index_pages"] + stats["key_reads"] + stats["file_reads"]
            expected_count = {"UKV_FS type=0xef53": 0, "UKV_FS type=0x1021994": reads}[meta["fs"]]
            require(by_op.get(22, 0) == expected_count, "unexpected async READ count")
            require(int(re.search(r"Hits:\s+(\d+)", hist)[1]) == sum(by_op.values()),
                    "incomplete trace histogram")
        try:
            yield summarize(run.name, i, d)
        except Exception as err:
            raise ValueError(f"{path}: {err}") from err


def summarize(suite, i, d, *, writer_count=3):
    c, events, server, plan = d["config"], d["rows"], d["server"], d.get("hello", {}).get("tuning")
    s = server["stats"]
    client = events[0]
    phases = [v for v in events if v["kind"] == "phase"]
    require([v["phase"] for v in phases] == [0, 1], "missing phase")
    for phase in phases:
        bins = [v for v in events if v["kind"] == "sample" and v["phase"] == phase["phase"]]
        require(phase["load"] == c["rate"] and phase["ms"] == c["ms"], "wrong load")
        for k in ("sent", "ms", "hits", "misses", "unanswered", "late", "timeouts", "local_rejected"):
            require(sum(v[k] for v in bins) == phase[k], f"sample mismatch {k}")
        require(phase["timeouts"] == phase["late"] + phase["unanswered"] and
                phase["sent"] == phase["hits"] + phase["misses"] + phase["timeouts"], "unreconciled sends")
        require(abs(phase["goodput"] - (phase["hits"] + phase["misses"]) * 1000 / c["ms"]) < 1e-6, "goodput")
        require(phase["answer_p50_us"] <= phase["answer_p99_us"] <= phase["answer_p999_us"],
                "bad percentiles")
    hits, misses = client["verified_hits"], client["verified_misses"]
    done = hits + misses
    require(client["deadline_us"] == 2000 and client["max_live_total"] is None and
            client["virtual_clients"] == c["connections"], "client count or deadline")
    require(all(v > 0 for v in client["sent_per_stream"]), "unused client")
    require(sum(v["sent"] for v in phases) == sum(client["sent_per_stream"]) == s["received"],
            "unreconciled incoming GETs")
    t, mode = c["tables"], c["mode"]
    scaled = c["name"].startswith("scale-")
    require(1 <= writer_count <= 3, "unexpected writer count")
    queries, writers = [2], [4, 6, 8][:writer_count]
    if scaled:
        shape = c["name"].split("-")[1]
        queries = {"solo": [2], "swap": [4], "dual": [2, 4], "smt": [2, 3], "park": [2]}[shape]
        writers = [6, 8]
        per_query = server["queries"]
        require(d["hello"]["query_cpus"] == queries and len(per_query) == len(queries)
                and server["threads"] == 1 + len(queries) + len(writers), "wrong CPU experiment")
        for q in per_query:
            qs = q["stats"]
            require(qs["searches"] > 0 and qs["file_sqes"] == qs["file_cqes"]
                    and not qs["buffer_stalls"], "idle worker, missing CQE or buffer shortage")
            require((qs["bpf_jit_bytes"] > 0) == (mode == "group")
                    and (qs["bpf_enters"] > 0) == (mode == "group"), "wrong worker backend")
            if shape == "park":
                require(q["idle"]["polls"] == 0, "query polling enabled")
        for key in ("searches", "file_enters", "file_sqes", "index_pages", "file_reads",
                    "key_reads", "bpf_submits", "bpf_enters"):
            require(s[key] == sum(q["stats"][key] for q in per_query), f"query total {key}")
    if mode == "redis":
        require(not t and s["io_threads"] == 5 and s["hits"] == hits and s["misses"] == misses and
                s["received"] == done and not client["unanswered"], "Redis GET accounting")
    else:
        a = server["admission"]
        require(s["max_connections"] == c["connections"] and s["completed"] == done, "server totals")
        require(done == s["admitted"] == a["retired"] and not a["outstanding"], "lost reply")
        require(s["received"] - done == client["unanswered"] ==
                s["rejected_full"] + s["expired_on_arrival"] == sum(v["unanswered"] for v in phases),
                "unexplained drops")
        require(not any(s[k] for k in ["io_errors", "framing_errors", "canceled", "tombstones"]),
                "unexpected errors or tombstones")
        require(a["target_us"] == 700 and plan["cpu_map"] == {
            "receiver": 0, "query": queries[0], "writers": writers, "automatic_writers": scaled},
                "placement or target")
        bpf = mode not in ("rust", "hash")
        require(plan["lsm_tables"] == t and (t == 0) == (mode == "hash"), "wrong snapshot type")
        require(s["searches"] == (done if t else 0) and s["key_reads"] == (hits if t else 0),
                "search or key count")
        payloads = hits if c["bytes"] else 0
        require(s["file_reads"] == payloads and s["file_cqes"] == s["file_sqes"], "value reads or missing CQEs")
        search_reads = s["index_pages"] + s["key_reads"]
        require(s["file_sqes"] == payloads + (0 if bpf else search_reads), "wrong ring count")
        if mode != "fixture":
            require(s["searches"] <= s["tables_visited"] <= t * done and
                    s["tables_visited"] <= s["index_pages"] <= 14*s["tables_visited"], "index visits")
        if c["miss"] == 1:
            pages = sum((((c["records"]//t + (j < c["records"]%t))*16 + 32 + 4095)//4096).bit_length()
                        for j in range(t))
            require(not hits and s["index_pages"] == done * pages, "exhaustive misses")
        if bpf:
            limit = 2 if mode == "fixture" else 16 if mode in ("group", "checkpoint") else int(mode)
            require(s["bpf_jit_bytes"] > 0 and 0 < s["max_searches"] <= limit and
                    s["bpf_enters"] <= done <= limit*s["bpf_enters"], "no active BPF or bad batch")
        else:
            require(not s["bpf_jit_bytes"] and not s["bpf_enters"], "unexpected BPF")
        if mode in ("group", "checkpoint"):
            require(s["bpf_enters"] <= s["bpf_submits"] <= search_reads, "bad submit count")
        elif "bpf_submits" in s:
            require(s["bpf_submits"] == (search_reads if bpf else 0), "unexpected helper count")
    start, end = d["cpu"]
    require(start[0] > c["ms"]*1e6 and end[0] < 2*c["ms"]*1e6, "CPU sample outside phase")
    require(start[3] == end[3], "storage reads during CPU sample")
    generators = min(6, c["connections"])
    placement = [0, *queries, *writers, *range(10, 10 + generators)]
    if mode == "redis":
        placement[0], placement[1] = 2, 0
    for snap in (start, end):
        require([x[2] for x in snap[1]] == placement and (mode == "redis" or snap[1][1][1] == "kv-query"), "CPU placement")
    dt = end[0]-start[0]
    cpu = [(v[3]-u[3])*100/dt for u, v in zip(start[1], end[1], strict=True)]
    w = 1 + len(queries)
    if scaled:
        expected = ["kv-query", "kv-query2"][:len(queries)] + ["kv-write", "kv-write2"]
        for snap in (start, end):
            require([v[1] for v in snap[1][1:w+2]] == expected, "unexpected thread order")
    busy = sum(cpu[1:w])
    kernel = sum(end[1][j][5]-start[1][j][5] for j in range(1,w))*1e9/dt
    user = sum(end[1][j][4]-start[1][j][4] for j in range(1,w))*1e9/dt
    p = phases[1]
    timely = p["goodput"]
    answered = (p["sent"]-p["unanswered"])*1000/p["ms"]
    row = dict(suite=suite, trial=i, case=c["name"], mode=mode, tables=t,
                connections=c["connections"], seed=c["seed"], requested_s=c["rate"],
                miss_every=c["miss"], ms=c["ms"], sent_s=p["send_rate"], answered_s=answered,
                timely_s=timely, answer_p50_us=p["answer_p50_us"], answer_p99_us=p["answer_p99_us"],
                answer_p999_us=p["answer_p999_us"], wire_p99_us=p["wire_answer_p99_us"],
                silent_pct=100*p["unanswered"]/p["sent"], late_pct=100*p["late"]/p["sent"],
                timely_pct=100*(p["misses"]+p["hits"])/p["sent"], hits=p["hits"],
                misses=p["misses"], late=p["late"], unanswered=p["unanswered"],
                local_rejected=p["local_rejected"], rx_pct=cpu[0], query_pct=busy,
                query_kernel_pct=kernel, writer1_pct=cpu[w], writer2_pct=cpu[w+1] if len(writers) >= 2 else None,
                writer3_pct=cpu[w+2] if len(writers) == 3 else None,
                generator_cores=sum(cpu[w+len(writers):])/100, query_cpu_us=busy*10000/answered,
                query_user_us=user*10000/answered, query_kernel_us=kernel*10000/answered,
                full_completed=done, full_received=s["received"])
    if mode == "redis":
        for k in ("rx_pct","query_pct","query_kernel_pct","writer1_pct","writer2_pct","writer3_pct",
                  "query_cpu_us","query_user_us","query_kernel_us","pages_get","keys_get","payload_get","entries_get","payload_ring_entries_get",
                  "bpf_entries_get","helper_calls_get","batch","max_searches","jit_bytes"):
            row[k] = None
        return row
    row.update(pages_get=s["index_pages"]/done, keys_get=s["key_reads"]/done, payload_get=payloads/done,
                entries_get=(s["file_enters"]+s["bpf_enters"])/done,
                payload_ring_entries_get=s["file_enters"]/done, bpf_entries_get=s["bpf_enters"]/done,
                helper_calls_get=s.get("bpf_submits", search_reads if bpf else 0)/done,
                batch=done/s["bpf_enters"] if bpf else 0, max_searches=s["max_searches"],
                jit_bytes=s["bpf_jit_bytes"])
    return row


def write(path, rows):
    with path.open("w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=list(rows[0]), lineterminator="\n")
        w.writeheader()
        for row in rows:
            w.writerow({k: round(v, 6) if isinstance(v, float) else v for k, v in row.items()})


def report(out, rows):
    out.mkdir(exist_ok=True, parents=True)
    write(out/"trials.csv", rows)
    groups = defaultdict(list)
    baseline = {}
    for r in rows:
        groups[(r["suite"], r["case"], r["mode"])].append(r)
        if r["mode"] == "rust":
            baseline[(r["suite"], r["case"], r["seed"])] = r
    summary = []
    for (suite, case, mode), group in groups.items():
        require(len({r["seed"] for r in group}) == len(group), "duplicate seed")
        rates = [r["timely_s"] for r in group]
        cols = ["timely_s", "sent_s", "answered_s", "answer_p50_us", "answer_p99_us",
                "wire_p99_us", "answer_p999_us", "silent_pct", "late_pct", "timely_pct",
                "rx_pct", "query_pct", "query_kernel_pct", "generator_cores", "query_cpu_us", "query_user_us", "query_kernel_us",
                "pages_get", "keys_get", "payload_get", "entries_get", "bpf_entries_get",
                "helper_calls_get", "batch"]
        data = {k: median(r[k] for r in group) if group[0][k] is not None else None for k in cols}
        changes = [100*(r["timely_s"]/baseline[(suite, case, r["seed"])]["timely_s"]-1)
                   for r in group if mode not in ("hash", "redis", "rust")]
        summary.append(dict(suite=suite, case=case, mode=mode, n=len(group), **data,
                            min_s=min(rates), max_s=max(rates),
                            paired_pct=median(changes) if changes else None,
                            faster=sum(d>0 for d in changes) if changes else None))
    write(out/"summary.csv", summary)
    print(f"{len(rows)} trials, {sum(r['full_received'] for r in rows):,} received, "
          f"{sum(r['full_completed'] for r in rows):,} verified answers across both phases")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--archive", action="store_true", help="retain only observations and metadata")
    parser.add_argument("out", type=Path)
    parser.add_argument("runs", nargs="+", type=Path)
    args = parser.parse_args()
    require(len(set(r.name for r in args.runs)) == len(args.runs), "duplicate suite name")
    report(args.out, [r for run in args.runs for r in load(run)])
    if args.archive:
        with ZipFile(args.out/"measurements.zip", "w", compression=ZIP_DEFLATED) as z:
            for run in args.runs:
                for p in [run/"meta.json", run/"plan.json", *sorted(run.glob("trial-*.json.gz"))]:
                    z.write(p, f"{run.name}/{p.name}")
