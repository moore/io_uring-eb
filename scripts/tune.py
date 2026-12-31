"""Matched loopback trials. Use the SAME release client for all server variants."""
import argparse
import csv
import gzip
import hashlib
import json
import os
import random
import re
import statistics
import subprocess
import time
from contextlib import contextmanager
from functools import cache
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
NOW = time.monotonic_ns
# Streams, server physical cores, generator threads, value bytes, miss every,
# mean server target in us, offered rates. Keep validation cases out of training.
CASES = {
    "bulk": (8, 4, 4, 4096, 20, 700, [700000]),
    "fan": (128, 4, 4, 4096, 20, 700, [700000]),
    "busy": (4000, 5, 6, 4096, 20, 700, [700000]),
    "light": (128, 4, 4, 4096, 20, 700, [20000]),
    "tight": (128, 4, 4, 4096, 20, 125, [700000]),
    "miss": (128, 4, 4, 0, 1, 700, [1000000]),
    "share": (128, 2, 4, 64, 2, 350, [500000]),
    "three": (128, 3, 4, 4096, 20, 700, [700000]),
    "six": (128, 6, 4, 4096, 20, 700, [700000]),
    "spike": (128, 4, 4, 4096, 20, 700, [20000, 700000, 20000]),
    "pulse": (128, 4, 4, 4096, 20, 125, [20000, 180000, 20000]),
    "wide": (128, 5, 6, 65536, 0, 700, [100000]),
    "single": (1, 3, 1, 4096, 0, 700, [300000]),
    "idle": (8, 4, 4, 4096, 20, 700, [1000]),
    "storage": (128, 4, 4, 4096, 0, 1400, [250000]),
    # Validation only.
    "peak": (8, 4, 4, 4096, 20, 700, [1500000]),
    "mixed": (32, 3, 4, 64, 2, 350, [850000]),
    "many": (1024, 5, 6, 4096, 0, 1400, [800000]),
    "empty": (128, 4, 4, 0, 0, 350, [900000]),
    "heavy": (32, 4, 4, 1048576, 20, 1400, [5000]),
    "overload": (4000, 4, 8, 4096, 20, 700, [100000, 1000000, 100000]),
    "smt": (1024, 8, 4, 4096, 20, 700, [700000]),
    # Run this alongside smt with --server-cores 4. Only the generators'
    # CPU set differs, so the normal release makes its own writer choice.
    "apart": (1024, 4, 4, 4096, 20, 700, [700000]),
    # Match the 1,024-stream CPU placement study at 300k/s offered.
    "placement": (1024, 5, 6, 4096, 20, 700, [300000]),
    "cold": (32, 5, 6, 65536, 2, 1400, [60000]),
    "disk": (128, 4, 4, 4096, 0, 1400, [250000]),
    # Fresh validation workloads after examining the initial results.
    "short": (48, 4, 4, 64, 0, 350, [900000]),
    "medium": (24, 3, 4, 4096, 20, 700, [800000]),
    "header": (16, 3, 3, 0, 0, 700, [1200000]),
    "neighbors": (512, 8, 6, 4096, 0, 350, [500000]),
    "shared": (256, 6, 4, 4096, 0, 1400, [1000000]),
}
SMT_CASES = {"smt", "neighbors", "shared"}

# MiB of generated value data. The larger fixture changes only the
# working set relative to "storage". Never evict an operator's snapshot.
EVICT_MIB = {"storage": 256, "cold": 256, "disk": 1024}


def topology():
    groups = {}
    for i in sorted(os.sched_getaffinity(0)):
        path = Path(f"/sys/devices/system/cpu/cpu{i}/topology")
        for key in ("core_cpus_list", "thread_siblings_list"):
            if (path / key).exists():
                groups.setdefault((path / key).read_text().strip(), []).append(i)
                break
        else:
            groups[str(i)] = [i]
    return list(groups.values())


def machine(cores):
    def setting(path):
        try:
            return Path("/sys/devices/system", path).read_text().strip()
        except OSError:
            return None

    fields = Path("/proc/cpuinfo").read_text().splitlines()
    model = next((s.split(":", 1)[1].strip() for s in fields if s.startswith("model name")), None)
    first = f"cpu/cpu{cores[0][0]}/cpufreq"
    timing = dict(clocksource=setting("clocksource/clocksource0/current_clocksource"),
                  governor=setting(f"{first}/scaling_governor"),
                  driver=setting(f"{first}/scaling_driver"))
    return dict(kernel=os.uname().release, arch=os.uname().machine, processor=model,
                cpu_groups=cores, page_bytes=os.sysconf("SC_PAGE_SIZE"), timing=timing)


def placement(cores, case, rep, *, share=False, smt=False, inherit=False):
    _, n, threads, *_ = case
    if inherit:
        mask = sorted(cpu for group in cores for cpu in group)
        return [mask, mask]
    if not 1 <= n <= len(cores):
        raise ValueError(f"need {n} server cores")
    order = cores[rep % n:n] + cores[:rep % n]
    if smt or share:
        if smt and not all(len(g) > 1 for g in cores[:n]):
            raise ValueError("the SMT case requires two allowed siblings per server core")
        client = [g[1] if len(g) > 1 else g[0] for g in cores[:n]]
    else:
        available = cores[n:]
        if not available:
            raise ValueError("no CPUs left for clients")
        client = [g[j] for j in range(max(map(len, available))) for g in available if j < len(g)]
    return [[g[0] for g in order], client[:threads]]


def cpu_arguments(parser):
    parser.add_argument("--receiver-cpu", metavar="ID", help="receiver CPU for a fixed server layout")
    parser.add_argument("--query-cpus", metavar="ID,...", help="one CPU per query worker in order")
    parser.add_argument("--writer-cpus", metavar="[auto:]ID,...",
                        help="one CPU per writer, or auto: to let the server choose a prefix")
    parser.add_argument("--cpu-map", help=argparse.SUPPRESS)  # Older command lines.


def manual_map(parser, args, *, required=False):
    """Keep the flat map in saved trials. Record the split as a query count."""
    roles = (args.receiver_cpu, args.query_cpus, args.writer_cpus)
    spec, queries = args.cpu_map, 1
    if any(v is not None for v in roles):
        if spec is not None:
            parser.error("--cpu-map conflicts with role CPU options")
        if not all(roles):
            parser.error("isolated placement requires --receiver-cpu, --query-cpus and --writer-cpus")
        if not re.fullmatch("[0-9]+", args.receiver_cpu):
            parser.error("--receiver-cpu expects one Linux CPU ID")
        queries = len(args.query_cpus.split(","))
        auto = "auto:" if args.writer_cpus.startswith("auto:") else ""
        spec = auto + ",".join((*roles[:2], args.writer_cpus.removeprefix("auto:")))
    if spec is None and required:
        parser.error("specify --receiver-cpu, --query-cpus and --writer-cpus")
    if spec is not None:
        try:
            map_ids(spec, queries)
        except ValueError as error:
            parser.error(str(error))
    return spec, queries


def query_count(options):
    return int(options[options.index("--queries") + 1]) if "--queries" in options else 1


def map_ids(spec, queries=1):
    """Ordered role assignments. Repetitions explicitly share a logical CPU."""
    ids = spec.removeprefix("auto:").split(",")
    check(1 <= queries <= 8 and queries + 2 <= len(ids) <= queries + 9
          and all(re.fullmatch("[0-9]+", cpu) for cpu in ids),
          "expected one receiver CPU, 1 to 8 query CPUs and 1 to 8 writer CPUs")
    return list(map(int, ids))


def mapped_placement(cores, case, spec, *, queries=1, share=False, smt=False):
    """Keep all siblings of mapped CPUs off the generator by default."""
    cpus = list(dict.fromkeys(map_ids(spec, queries)))
    wanted = set(cpus)
    outside = wanted.difference(cpu for group in cores for cpu in group)
    check(not outside, f"CPU IDs outside the inherited affinity: {sorted(outside)}")
    used, unused = [], []
    # Prefer a genuinely free sibling even when the server uses the
    # second hardware thread or a noncontiguous set of physical cores.
    for group in cores:
        if not wanted.intersection(group):
            unused.append(group)
            continue
        sibling = next((cpu for cpu in group if cpu not in wanted), None)
        check(not smt or sibling is not None, "no free SMT sibling for the generator")
        first = next(cpu for cpu in group if cpu in wanted)
        used.append([first, sibling] if sibling is not None else [first])
    case[1] = len(used)
    _, client = placement(used + unused, case, 0, share=share, smt=smt)
    return [cpus, client]


def server_map(cpus, options):
    """Preserve automatic writer selection and the per-seed CPU rotation."""
    writers = int(options[options.index("--writers") + 1]) if "--writers" in options else 1
    first_writer = 1 + query_count(options)
    if len(cpus) < first_writer + writers:
        return None  # Do not invent a sharing policy for undersized CPU sets.
    return "auto:" + ",".join(map(str, cpus[:first_writer + 8]))


def mapped_options(binary, spec, options):
    """Use the server's current role flags or an older binary's flat map."""
    flags = serve_help(binary).split()
    if "--query-cpus" not in flags:
        check("--cpu-map" in flags, f"{binary} does not support CPU placement")
        return [*options, "--cpu-map", spec]
    queries = query_count(options)
    ids = list(map(str, map_ids(spec, queries)))
    if "--queries" in options:
        # The list implies the count. Leave the saved options intact for replay.
        i = options.index("--queries")
        options = options[:i] + options[i+2:]
    auto = "auto:" if spec.startswith("auto:") else ""
    return [*options, "--receiver-cpu", ids[0], "--query-cpus", ",".join(ids[1:1+queries]),
            "--writer-cpus", auto + ",".join(ids[1+queries:])]


def check_placement(config, plan, count, observed):
    """Compare the requested layout, startup report and actual kernel masks."""
    spec = config.get("cpu_map")
    cpus = config["cpus"][0]
    mapped = plan.get("cpu_map")
    if spec is not None:
        queries = query_count(config.get("options", []))
        ids = map_ids(spec, queries)
        check(plan.get("queries", 1) == queries, "query count differs from requested placement")
        auto = spec.startswith("auto:")
        check(config.get("pin_server", True) and set(ids).issubset(cpus), "invalid CPU map")
        check(queries+2 <= count <= len(ids) and (auto or count == len(ids)), "mapped thread count")
        roles = dict(receiver=ids[0], query=ids[1], writers=ids[1+queries:count], automatic_writers=auto)
        if queries > 1:
            roles["queries"] = ids[1:1+queries]
        check(mapped == roles, "reported CPU map")
        expected = [[cpu] for cpu in ids[:count]]
    else:
        check(mapped is None, "unexpected CPU map")
        if observed is None and "cpu_map" not in plan:
            return  # Records from before kernel affinity verification.
        if config.get("pin_server", True) and count <= len(cpus):
            expected = [[cpu] for cpu in cpus[:count]]
        else:
            expected = [sorted(cpus)] * count
    check(observed == expected, "service thread affinity does not match the requested placement")


@contextmanager
def run(cpus, args):
    prefix = [] if cpus is None else ["taskset", "-c", ",".join(map(str, cpus))]
    with subprocess.Popen([*prefix, *args], stdout=subprocess.PIPE, text=True) as child:
        try:
            yield child
        finally:
            if child.poll() is None:
                child.kill()


def tasks(p):
    return sorted(Path(f"/proc/{p.pid}/task").iterdir(), key=lambda t: int(t.name))


def service_threads(pid, ts):
    # Linux can create iou-wrk helpers in the task group. Do not pin
    # those as the receiver, query worker or first socket writer.
    roles = {}
    for t in ts:
        try:
            comm = (t / "comm").read_text().strip()
        except FileNotFoundError:
            continue
        if t.name == str(pid):
            roles[0, 0] = t
        elif m := re.fullmatch(r"kv-(query|write)([2-8]?)", comm):
            roles[1 if m[1] == "query" else 2, int(m[2] or 1)] = t
    return [roles[i] for i in sorted(roles)]


def ready(p, count, server=False):
    end = NOW() + 10_000_000_000
    while p.poll() is None and NOW() < end:
        ts = tasks(p)
        if server:
            ts = service_threads(p.pid, ts)
        if len(ts) == count:
            return ts
        time.sleep(.001)
    raise RuntimeError(f"failed to start {count} threads")


def schedstat(task):
    return list(map(int, (task / "schedstat").read_text().split()[:3]))


def read_bytes(pid):
    io = Path(f"/proc/{pid}/io").read_text().splitlines()
    return next(int(v.split()[1]) for v in io if v.startswith("read_bytes:"))


def sample(ts, at, generators):
    time.sleep(max(0, (at - NOW()) / 1e9))
    stamp = NOW()
    server = [schedstat(d) for d in ts]
    client = [schedstat(d) for d in generators]
    app_ns = [row[0] for row in server]
    stat = (ts[0].parents[1] / "stat").read_text().rsplit(")", 1)[1].split()
    process_ns = sum(map(int, stat[11:13])) * 1_000_000_000 // os.sysconf("SC_CLK_TCK")
    return [stamp, app_ns, process_ns, dict(server=server, client=client)]


def scheduling(start, end, queries=1):
    """Time runnable but awaiting a CPU, excluding time blocked asleep in epoll."""
    keys = ("rx", "query", "tx", "client")
    out = {f"{role}_{metric}": None for role in keys
           for metric in ("runq_ms_s", "slices_s", "runq_us_slice")}
    if min(len(start), len(end)) < 4:
        return out
    dt = end[0] - start[0]
    first_writer = 1 + queries
    for role, group, slots in (("rx", "server", slice(0, 1)),
                               ("query", "server", slice(1, first_writer)),
                               ("tx", "server", slice(first_writer, None)),
                               ("client", "client", slice(None))):
        a, b = start[3][group][slots], end[3][group][slots]
        check(len(a) == len(b) > 0 and dt > 0, "scheduler sample")
        wait = sum(y[1] - x[1] for x, y in zip(a, b))
        runs = sum(y[2] - x[2] for x, y in zip(a, b))
        out[role + "_runq_ms_s"] = wait * 1_000 / dt
        out[role + "_slices_s"] = runs * 1e9 / dt
        out[role + "_runq_us_slice"] = wait / runs / 1_000 if runs else None
    return out


def check(ok, why):
    if not ok:
        raise ValueError(why)


def send_paths(stats):
    """One operation per socket. Multiple frames can share either kind of send."""
    calls, ring = stats["output_calls"], stats["ring_sends"]
    groups = stats["ring_groups"]
    check(0 <= ring <= calls and 0 <= stats["grouped_calls"] <= calls, "socket sends")
    check(0 <= groups <= stats["ring_enters"] and
          2 * groups <= ring <= groups * stats["max_send_batch"], "socket ring groups")
    return dict(direct_sends=calls-ring, ring_sends=ring,
                ring_send_pct=100 * ring / calls if calls else None,
                ring_enters=stats["ring_enters"])


def stream_counts(sent):
    """Measure what independent generators sent, including warmup and refusals."""
    check(sent and min(sent) >= 0, "per-stream counts")
    squares = sum(n * n for n in sent)
    return dict(min_sent=min(sent), median_sent=statistics.median(sent),
                sent_fairness=sum(sent)**2 / (len(sent)*squares) if squares else None)


def check_limits(plan, srv):
    """Check each controller against the resources advertised at startup."""
    stats = srv["stats"]
    writers = srv["writers"]
    if "gather" in plan:
        check(len(writers) == plan["writers"], "writer count")
        for key, bound in [("max_frames_per_write", plan["gather"]["frames"]),
                           ("max_send_batch", plan["write_batch"])]:
            check(max(w[key] for w in writers) == stats[key] <= bound, key)
    if "receiver_idle" in srv:
        check_idle(srv["receiver_idle"], plan["receive_polls"])
    if "query_idle" in srv:
        for worker in srv.get("queries", [srv]):
            check_idle(worker["query_idle"], plan["query_spins"])
        check(len(srv["writer_idle"]) == len(writers), "writer idle records")
        for row in srv["writer_idle"]:
            check_idle(row, plan["writer_spins"])
    if "event_turn" in srv:
        check(stats["max_ready_events"] <= srv["event_turn"]["bound"], "epoll capacity")
        check(stats["max_read_bytes"] <= srv["read_bytes"]["bound"], "receive scratch")
    for key in ("query_turn", "event_turn", "read_bytes", "receipt_turn", "accept_turn"):
        if key in srv:
            check(1 <= srv[key]["limit"] <= srv[key]["bound"], key)
    if "receipt_turn" in srv:
        check(stats["max_receipts_per_turn"] <= srv["receipt_turn"]["bound"], "retirement turn")
        check(stats["max_ready_streams"] <= stats["max_connections"], "ready streams")
        check(stats["max_queued_replies"] <= plan["channel_capacity"], "reply channel")
    for key in ("send_widths", "collect_turns", "output_turns"):
        if key in srv:
            check(len(srv[key]) == len(writers), key)
            for row in srv[key]:
                check(1 <= row["limit"] <= row["bound"], key)


def check_idle(row, cap):
    check(0 <= row["budget"] <= row["cap"] == cap, "idle budget")
    check(row["hits"] <= row["polls"], "idle hits")
    check(cap or not row["polls"], "polling disabled")


def check_history(a):
    check(1 <= a["lowest"] <= a["limit"] <= a["highest"] <= a["ceiling"],
          "admission bounds")
    if "recent" not in a:
        return
    trace = a["recent"]
    changes = a["increases"] + a["decreases"]
    check(len(trace) == min(32, changes), "missing decisions")
    at = 0
    limit = trace[0]["from"] if changes > len(trace) else a["initial"]
    for event in trace:
        check(at < event["retired"] <= a["retired"] and event["from"] == limit,
              "broken admission history")
        check(a["lowest"] <= event["to"] <= a["highest"] and event["to"] != limit,
              "invalid admission decision")
        limit, at = event["to"], event["retired"]
    check(limit == a["limit"], "last admission decision")


def check_writer_plan(options, plan, cpu_map=None):
    """Recompute the startup estimate and check CPU and stream constraints."""
    if "writer_hint" not in plan:
        return  # Older revisions did not publish this estimate.
    cost = plan["calibration"]
    queries = plan.get("queries", 1)
    send, receive = cost["send_ns"], cost["receive_ns"]
    hint = None
    if send is not None and receive is not None:
        send *= queries
        upstream = max(receive * queries, cost["query_ns"] or 0)
        hint = 1 if send <= upstream else 2
        while 1 < hint < 8 and send > upstream * hint * (hint - 1):
            hint += 1
    check(hint == plan["writer_hint"], "writer cost estimate")
    if "--writers" not in options:
        flags = dict(zip(options[::2], options[1::2]))
        connections = int(flags.get("--max-connections", 4096))
        cores = min(cost["allowed_cores"] or 1, cost["parallelism"])
        expected = min(hint or 1, max(1, cores - 1 - queries), connections)
        if cpu_map:
            slots = len(map_ids(cpu_map, queries)) - 1 - queries
            expected = min(expected, slots) if cpu_map.startswith("auto:") else slots
            check(expected <= connections, "mapped writer count exceeds connection limit")
        check(plan["writers"] == expected, "automatic writer count or CPU map")


def check_overrides(options, plan, srv):
    """Verify experimental controls on replay, including the last live widths."""
    a = srv["admission"]
    expected = {"initial_limit": a["initial"], "max_outstanding": a["ceiling"],
                "writers": len(srv["writers"])}
    if "retire_every" in a:
        expected["retire_every"] = a["retire_every"]
    if "gather" in plan:
        expected["frames_per_write"] = plan["gather"]["frames"]
    widths = {"depth": "read_depth", "event_burst": "event_turn",
              "read_bytes": "read_bytes", "query_burst": "query_turn",
              "receipt_burst": "receipt_turn", "accept_burst": "accept_turn",
              "collect_burst": "collect_turns", "output_burst": "output_turns",
              "write_batch": "send_widths"}
    check(len(options) % 2 == 0, "missing override value")
    for flag, value in zip(options[::2], options[1::2]):
        key, exact = flag.removeprefix("--").replace("-", "_"), int(value)
        if key == "fixed_limit":
            check(a.get("fixed") and a["lowest"] == a["highest"] == exact, flag)
            continue
        reported = expected.get(key, plan.get(key))
        if isinstance(reported, dict):
            reported = reported["limit"]
        # Early builds did not export all starting settings.
        if reported is not None:
            check(reported == exact, f"startup override {flag}")
        if key == "depth" and "queries" in srv:
            depths = [q["read_depth"] for q in srv["queries"]]
            check(sum(w["limit"] for w in depths) == exact and
                  all(not w["increases"] and not w["decreases"] for w in depths), flag)
            continue
        if key in widths and widths[key] in srv:
            result = srv[widths[key]]
            for width in result if isinstance(result, list) else [result]:
                check(width["limit"] == exact and not width["increases"] and
                      not width["decreases"], f"changed override {flag}")


def check_samples(phases, samples, ms, size):
    """A missing 100 ms interval can give a false convergence or recovery time."""
    check([s["start_ms"] for s in samples] == list(range(0, ms * len(phases), 100)),
          "missing or out-of-order samples")
    for i, p in enumerate(phases):
        check(p["ms"] == ms and p["phase"] == i and p["start_ms"] == i * ms, "phase timing")
        bins = samples[i * ms // 100:(i + 1) * ms // 100]
        check(all(b["ms"] == 100 and b["phase"] == i and b["load"] == p["load"] for b in bins),
              "sample phase")
        for field in ("sent", "hits", "misses", "late", "unanswered"):
            check(sum(b[field] for b in bins) == p[field], f"sample total {field}")
        for row in [p, *bins]:
            good = row["hits"] + row["misses"]
            check(row["goodput"] == good * 1000 / row["ms"] and
                  row["useful_bytes"] == size * row["hits"], "useful work")
            answer, wire = row["answer_p99_us"], row["wire_answer_p99_us"]
            if good + row["late"]:
                check(wire is not None and answer is not None and 0 <= wire <= answer,
                      "accepted p99")
            else:
                check(wire is None and answer is None, "latency without a reply")
            if "answer_p50_us" in row:
                lo, hi = row["answer_p50_us"], row["answer_p999_us"]
                check((lo is None and hi is None) if answer is None else
                      (lo is not None and hi is not None and 0 <= lo <= answer <= hi),
                      "verified latency percentiles")


def check_file_reads(config, plan, s, hits):
    """Numeric fixtures have distinct eight-byte keys and no tombstones."""
    tables = config.get("lsm_tables", 0)
    check(0 <= tables <= 8 and tables == plan.get("lsm_tables", 0), "wrong index backend")
    if not tables and "file_sqes" not in s:
        return  # Archives from before separate file ring counters.
    check(s["searches"] == (s["completed"] if tables else 0), "search count")
    check(s["key_reads"] == (hits if tables else 0) and s["tombstones"] == 0,
          "numeric key comparisons")
    check(s["searches"] <= s["tables_visited"] <= tables * s["searches"], "table visits")
    policy = config.get("table_policy")
    # Older trials omitted both labels for buffered indexes without a directory.
    fences = config.get("lsm_fences", False)
    if fences:
        check(s["index_pages"] + s["range_skips"] == s["tables_visited"] and
              s["index_pages"] >= hits, "page selection")
    else:
        check(s["tables_visited"] <= s["index_pages"] <= 14 * s["tables_visited"], "page visits")
    mapped = s.get("mapped_pages", 0)
    mode = config.get("lsm_index", "buffered")
    expected = {"buffered": 0, "first": s["tables_visited"], "locked": s["index_pages"]}
    selective = mode in ("advisory", "forget")
    if selective:
        check(0 <= mapped <= s["index_pages"], "direct index access count")
        fills = s["promotions"] + s["population_errors"]
        discards = s["replacements"] if mode == "advisory" else 0
        check(s["advice_sqes"] == s["advice_cqes"] == fills + discards and
              s["discard_errors"] <= discards and s["replacements"] <= fills and
              s["promotions"] <= mapped + s["canceled"], "advice accounting")
    else:
        if mode == "first" and fences:
            check(0 <= mapped <= s["index_pages"], "first page mappings")
        else:
            check(mode in expected and mapped == expected[mode], "direct index access count")
        check(s.get("advice_sqes", 0) == s.get("advice_cqes", 0) == 0, "unexpected advice")
    check(int(bool(s["searches"])) <= s["max_searches"] <= s["searches"] and
          (policy == "cold" or selective or mapped or fences or s["max_searches"] <= s["max_reads"]),
          "active searches")
    if tables and config["case"][4] == 1:
        # The generator always misses just above the largest key. After
        # page zero the right-hand search range halves on every step.
        rows, extra = divmod(config["records"], tables)
        page_counts = [((rows + (i < extra)) * 16 + 32 + 4095) // 4096 for i in range(tables)]
        visits = 0 if fences else sum(pages.bit_length() for pages in page_counts)
        check(not hits and s["tables_visited"] == s["completed"] * tables and
              s["index_pages"] == s["completed"] * visits, "all-miss traversal")
    if policy:
        check(tables and policy in ("mlock", "warm", "cold"), "invalid LSM table policy")
        size = config["case"][3]
        if policy == "cold":
            check(s["bpf_jit_bytes"] > 0
                  and s["bpf_enters"] <= s["searches"] <= s["max_searches"] * s["bpf_enters"]
                  and not (s["record_reads"] or s["record_reuses"] or s["direct_candidates"]
                           or s["whole_values"] or s["mapped_values"])
                  and s["file_bytes"] == size * hits and s["file_reads"] == (hits if size else 0),
                  "cold lookup accounting")
            logical = s["file_reads"]
        else:
            reads = s["record_reads"]
            check(not (s.get("bpf_enters") or s.get("bpf_jit_bytes"))
                  and s["whole_values"] == (reads if size else 0)
                  and s["file_reads"] == s["whole_values"], "whole record payload accounting")
            if policy == "mlock":
                check(s["direct_candidates"] == hits and not (reads or s["record_reuses"])
                      and mapped == s["index_pages"], "mlock lookup accounting")
            else:
                check(reads + s["record_reuses"] == hits and not s["direct_candidates"],
                      "warm lookup accounting")
            logical = s["index_pages"] - mapped + reads
            check(s["file_bytes"] == reads * (16 + size) + (s["index_pages"] - mapped) * 4096,
                  "whole record bytes")
        check(logical <= s["file_sqes"] == s["file_cqes"] and
              bool(logical + s["advice_sqes"]) == bool(s["file_enters"]), "table ring accounting")
        return
    logical = s["file_reads"] + s["index_pages"] - mapped + s["key_reads"]
    check(logical <= s["file_sqes"] == s["file_cqes"] and
          bool(logical + s.get("advice_sqes", 0)) == bool(s["file_enters"]), "file ring accounting")
    minimum = s["file_reads"] * config["case"][3] + (s["index_pages"] - mapped) * 4096
    check(minimum + s["key_reads"] * 16 <= s["file_bytes"] <= minimum + s["key_reads"] * 264,
          "file bytes")


def validate(d):
    c, srv = d["client"], d["server"]
    a, s, phases = srv["admission"], srv["stats"], d["phases"]
    n, _, _, size, _, target, rates = d["config"]["case"]
    plan = d["hello"].get("tuning", {})
    flags = d["config"].get("common", []) + d["config"]["options"]
    check_limits(plan, srv)
    check_placement(d["config"], plan, 1 + plan.get("queries", 1) + len(srv["writers"]),
                    d.get("server_affinity"))
    check_writer_plan(flags, plan, d["config"].get("cpu_map"))
    check_history(a)
    check_overrides(d["config"]["options"], plan, srv)
    check([x["load"] for x in phases] == rates, "phase mismatch")
    check_samples(phases, d["samples"], d["config"]["ms"], size)
    check(c["max_live_total"] is None and c["virtual_clients"] == n == s["max_connections"],
          "independent client or connection count changed")
    check(not any(s[k] for k in ("io_errors", "framing_errors", "canceled")), "failed I/O")
    check(a["clock_reads"] == 2 * a["drains"] + a["count_windows"], "clock count")
    check(a["target_us"] == target and a["outstanding"] == 0, "admission not drained")
    check(sum(p["sent"] for p in phases) == s["received"] == sum(c["sent_per_stream"]), "sent")
    check(s["completed"] == s["admitted"] == a["retired"] ==
          c["verified_hits"] + c["verified_misses"], "lost reply")
    check(d["hello"].get("table_policy") == d["config"].get("table_policy"), "wrong table policy")
    if d["config"].get("table_policy") in ("warm", "mlock"):
        index = d["hello"]["index"]
        check(index["mode"] == d["config"].get("lsm_index", "buffered") and
              bool(index["fence_bytes"]) == d["config"].get("lsm_fences", False),
              "wrong index mode or page directory")
    check(s["file_reads"] + s.get("mapped_values", 0) == (c["verified_hits"] if size else 0), "read count")
    check_file_reads(d["config"], plan, s, c["verified_hits"])
    check(s["rejected_full"] + s["expired_on_arrival"] == c["unanswered"] ==
          sum(p["unanswered"] for p in phases), "unanswered")
    check(s["received"] == s["completed"] + c["unanswered"], "credits")
    if "rejected_global" in s:
        check(s["rejected_full"] == s["rejected_global"] + s["rejected_stream"] +
              s["rejected_blocked"], "refusal classification")
    if "allocated_buffers" in s:
        budget = int(flags[flags.index("--outbound") + 1]) if "--outbound" in flags else 64 * 1024**2
        check(plan["frame_bytes"] == size + 13 and 2 <= plan["buffers"] <= 2048 and
              plan["frame_bytes"] * plan["buffers"] <= budget, "response memory")
        check(1 <= plan["per_connection"] <= plan["buffers"] // 2, "stream bound")
        check(s["max_buffers"] <= s["allocated_buffers"] <= plan["buffers"] and
              (plan.get("lsm_tables", 0) or s["max_reads"] <= s["max_buffers"]),
              "response pool accounting")
        check(plan["preallocate"] <= s["allocated_buffers"], "lost payload buffers")
        check(s["max_outstanding"] <= a["ceiling"] == plan["channel_capacity"],
              "GET capacity")
    if "socket_reads" in s:
        # All benchmark queries carry one eight-byte key.
        check(s["socket_reads"] <= 26 * s["received"] <= s["socket_reads"] * s["max_read_bytes"],
              "receive byte accounting")
    if "read_depth" in srv:
        workers = srv.get("queries", [srv])
        check(len(workers) == plan.get("queries", 1), "query worker count")
        for worker in workers:
            depth = worker["read_depth"]
            check(1 <= depth["limit"] <= depth["bound"] <= plan["buffers"] and
                  worker.get("query", s)["max_reads"] <= depth["bound"], "read depth")
    if "max_active_streams" in s:
        check(s["max_active_streams"] <= n, "active stream count")
        check(s["max_stream_outstanding"] <= d["hello"]["tuning"]["per_connection"],
              "per-stream hard bound")
    for p in phases:
        check(p["sent"] == p["hits"] + p["misses"] + p["timeouts"] and
              p["timeouts"] == p["late"] + p["unanswered"], "client totals")
    for writer in srv["writers"]:
        send_paths(writer)
    for key in ("output_calls", "grouped_calls", "ring_sends", "ring_groups", "ring_enters",
                "blocked_writes"):
        check(s[key] == sum(w[key] for w in srv["writers"]), key)


def trial(config, client, binary, fixture):
    n, _, g, b, miss, target, rates = config["case"]
    ms = config["ms"]
    server_cpus, clients = config["cpus"]
    inherit = config.get("inherit_affinity", False)
    if inherit:
        check(not config["pin_server"] and server_cpus == clients == sorted(os.sched_getaffinity(0)),
              "changed inherited affinity")
    opts = config["options"]
    if "cpu_map" in config:
        opts = mapped_options(binary, config["cpu_map"], opts)
    cmd = [binary, "serve", fixture, "--addr", "127.0.0.1:0", "--clients", str(n),
           "--target-us", str(target), *config.get("common", []), *opts]
    if "table_policy" in config:
        cmd.extend(["--table-policy", config["table_policy"]])
    if config["name"] in EVICT_MIB:
        # Request eviction of just this generated data file, never drop system caches.
        with (fixture / "records.bin").open("rb") as f:
            os.posix_fadvise(f.fileno(), 0, 0, os.POSIX_FADV_DONTNEED)
    start = NOW()
    with run(None if inherit else server_cpus, cmd) as srv:
        answer = srv.stdout.readline()
        check(answer, "server failed to listen")
        hello = json.loads(answer)
        startup_us = (NOW() - start) // 1000
        writers = hello.get("tuning", {}).get("writers", 2)
        if "--writers" in opts:
            writers = int(opts[opts.index("--writers") + 1])
        queries = hello.get("tuning", {}).get("queries", 1)
        server_threads = ready(srv, 1 + queries + writers, server=True)
        if "placement_test" in config and config["pin_server"] and "cpu_map" not in config:
            check(len(server_threads) <= len(server_cpus),
                  "a placement comparison needs one available core per server thread")
        # Older reference executables predate the native --cpu-map option.
        if ("cpu_map" not in config and config.get("pin_server", True)
                and len(server_threads) <= len(server_cpus)):
            for task, cpu in zip(server_threads, server_cpus):
                os.sched_setaffinity(int(task.name), {cpu})
        affinity = [sorted(os.sched_getaffinity(int(task.name))) for task in server_threads]
        check_placement(config, hello.get("tuning", {}), len(server_threads), affinity)
        # The LSM validation pass reads every record header. Evict only the
        # private generated fixture after that pass for a storage-dependent start.
        if config.get("cache") == "evicted":
            with (fixture if fixture.is_file() else fixture / "records.bin").open("rb") as f:
                os.posix_fadvise(f.fileno(), 0, 0, os.POSIX_FADV_DONTNEED)
        ready_bytes = read_bytes(srv.pid)
        bench = [client, "bench", "--addr", hello["listen"], "--connections", str(n),
                 "--generators", str(g), "--bytes", str(b), "--records", str(config["records"]),
                 "--rates", ",".join(map(str, rates)), "--miss-every", str(miss),
                 "--phase-ms", str(ms), "--sample-ms", "100", "--seed", str(config["seed"]),
                 *config.get("client_args", [])]
        launch = NOW()
        with run(None if inherit else clients, bench) as user:
            generators = [Path(f"/proc/{user.pid}")]
            if g > 1:
                threads = ready(user, 1 + g)
                generators = threads[1:]
                if not inherit and len(clients) == g:
                    for task, cpu in zip(threads[1:], clients):
                        os.sched_setaffinity(int(task.name), {cpu})
            epoch = NOW()
            # The client connects all streams before spawning generators.
            # A single generator runs on the original thread, with no
            # observable thread creation to mark readiness.
            client_ready_ms = (epoch - launch) / 1e6 if g > 1 else None
            # Measure the middle of the test phase. The single-client case
            # includes its (one socket) setup in this epoch approximation.
            at = epoch + (len(rates) // 2) * ms * 1_000_000
            a = sample(server_threads, at + 100_000_000, generators)
            initial_bytes = read_bytes(srv.pid)
            z = sample(server_threads, at + (ms - 100) * 1_000_000, generators)
            disk = read_bytes(srv.pid)
            status = Path(f"/proc/{srv.pid}/status").read_text().splitlines()
            rss = next(int(v.split()[1]) for v in status if v.startswith("VmHWM:"))
            raw, _ = user.communicate(timeout=20 + ms * len(rates) / 1000)
            check(user.returncode == 0, "benchmark failed")
        final, _ = srv.communicate(timeout=15)
        check(srv.returncode == 0, "unreconciled server")
    row, *bins = map(json.loads, raw.splitlines())
    data = dict(config=config, startup_us=startup_us, client_ready_ms=client_ready_ms,
                hello=hello, disk_bytes=disk, sample_read_bytes=disk - initial_bytes,
                runtime_read_bytes=disk - ready_bytes,
                rss_kib=rss, server=json.loads(final),
                client=row, cpu=[a, z], server_affinity=affinity, epoch=epoch,
                phases=[v for v in bins if v["kind"] == "phase"],
                samples=[v for v in bins if v["kind"] == "sample"])
    validate(data)
    return data


def reached(samples, goal):
    """Time to the start of two successive bins at 95% of the reference."""
    if goal <= 0:
        return None
    for a, b in zip(samples, samples[1:]):
        if min(a["goodput"], b["goodput"]) >= .95 * goal:
            return a["start_ms"] - samples[0]["start_ms"]
    return None


def transitions(d):
    # Estimate startup from the first phase when the load is repeated.
    # For an actual change in load, start timing at the transition.
    phases = d["phases"]
    main = len(phases) // 2
    first = main if len(phases) == 3 else 0
    inputs = [s for s in d["samples"] if first <= s["phase"] <= main]
    steady = [s["goodput"] for s in inputs if s["phase"] == main]
    target = statistics.median(steady[len(steady) // 2:])
    recovery = None
    if len(phases) == 3:
        recovery = reached([s for s in d["samples"] if s["phase"] == 2], phases[2]["load"])
    return reached(inputs, target), recovery


def summarize(d):
    cfg = d["config"]
    p = d["phases"][len(d["phases"]) // 2]
    srv = d["server"]
    a, s = srv["admission"], srv["stats"]
    (t0, v0, *p0), (t1, v1, *p1) = d["cpu"]
    cpu = [(y - x) / (t1 - t0) for x, y in zip(v0, v1)]
    cores = sum(cpu)
    process_cores = (p1[0] - p0[0]) / (t1 - t0) if p1 and p0 else None
    completion_rate = (p["sent"] - p["unanswered"]) * 1000 / p["ms"]
    convergence, recovery = transitions(d)
    start = d["hello"].get("tuning", {})
    queries = start.get("queries", 1)
    first_writer = 1 + queries
    pool = start.get("buffers")
    trace = a.get("recent", [])
    file_ops = ("tables_visited", "index_pages", "key_reads", "file_reads",
                "file_sqes", "file_cqes", "file_enters", "file_bytes")
    per_get = {k + "_per_get": s[k] / s["completed"] if k in s and s["completed"] else None
               for k in file_ops}
    return dict(case=cfg["name"], variant=cfg["variant"], seed=cfg["seed"],
                p50_us=p.get("answer_p50_us"), p999_us=p.get("answer_p999_us"),
                verified_s=completion_rate, hits=p["hits"], misses=p["misses"],
                timeouts=p["timeouts"], lsm_tables=start.get("lsm_tables", 0),
                peak_searches=s.get("max_searches"), **per_get,
                runtime_read_bytes=d.get("runtime_read_bytes"),
                **{f"cpu_writer_{i+1}": cpu[i+first_writer] if i+first_writer < len(cpu) else None
                   for i in range(8)},
                timely=p["goodput"], p99_us=p["answer_p99_us"], sent=p["send_rate"],
                wire_p99_us=p.get("wire_answer_p99_us"),
                timeout_pct=100 * p["timeouts"] / max(1, p["sent"]),
                late=p["late"], silent=p["unanswered"], local=p["local_rejected"],
                payload_s=p["useful_bytes"] * 1000 / p["ms"], cores=cores,
                cpu_us=cores * 1e6 / max(1, p["goodput"]), startup_ms=d["startup_us"] / 1e3,
                client_ready_ms=d.get("client_ready_ms"),
                writers=len(srv["writers"]), peak=s["max_outstanding"], limit=a["limit"],
                mean_us=a["estimated_total_us"] / max(1, a["retired"]),
                reads=s["max_reads"], send_group=s["ring_sends"] / max(1, s["ring_groups"]),
                replies_per_send=s["completed"] / max(1, s["output_calls"]),
                **send_paths(s), grouped_calls=s["grouped_calls"],
                peak_frames=s.get("max_frames_per_write"),
                peak_events=s.get("max_ready_events"), peak_read_bytes=s.get("max_read_bytes"),
                ready_groups=s.get("ready_groups"), socket_reads=s.get("socket_reads"),
                gets_per_read=s["received"] / s["socket_reads"] if s.get("socket_reads") else None,
                peak_receipts=s.get("max_receipts_per_turn"),
                peak_replies=s.get("max_queued_replies"), peak_ready=s.get("max_ready_streams"),
                inactive_streams=d["client"]["sent_per_stream"].count(0),
                **stream_counts(d["client"]["sent_per_stream"]),
                clocks=a["clock_reads"], completed=s["completed"], disk_bytes=d.get("disk_bytes"),
                sample_read_bytes=d.get("sample_read_bytes"),
                rss_kib=d.get("rss_kib"), cpu_rx=cpu[0], cpu_query=sum(cpu[1:first_writer]),
                cpu_tx=sum(cpu[first_writer:]),
                process_cores=process_cores,
                **scheduling(*d["cpu"], queries=queries),
                process_us_per_completion=(process_cores * 1e6 / max(1, completion_rate)
                                           if process_cores is not None else None),
                cpu_us_per_completion=cores * 1e6 / max(1, completion_rate),
                probe_us=start.get("calibration", {}).get("probe_us", 0),
                convergence_ms=convergence, recovery_ms=recovery,
                recovery_rate=d["phases"][-1]["goodput"] if len(d["phases"]) == 3 else None,
                initial=a["initial"], lowest=a["lowest"], highest=a["highest"],
                limit_changes=a["increases"] + a["decreases"],
                deferred_shrinks=a.get("deferred_shrinks"),
                limited_shrinks=a.get("limited_shrinks"),
                last_change_at=trace[-1]["retired"] if trace else None,
                refusals=s["rejected_full"], expired=s["expired_on_arrival"],
                stream_refusals=s.get("rejected_stream"), global_refusals=s.get("rejected_global"),
                blocked_refusals=s.get("rejected_blocked"), peak_queue=s["max_queued"],
                allocated=s.get("allocated_buffers"), peak_buffers=s.get("max_buffers"),
                buffer_capacity=pool, buffer_pct=100 * s["max_buffers"] / pool if pool else None,
                buffer_stalls=s.get("buffer_stalls"), depth_stalls=s.get("depth_stalls"),
                max_stream=s.get("max_stream_outstanding"), peak_active=s.get("max_active_streams"),
                max_vector=s.get("max_frames_per_write"), max_group=s["max_send_batch"],
                unsent_streams=d["client"]["sent_per_stream"].count(0))


def signature(file):
    return hashlib.sha256(file.read_bytes()).hexdigest()


@cache
def serve_help(binary):
    return subprocess.check_output([binary, "serve", "--help"], text=True)


def accepts_table_policy(binary):
    return "--table-policy" in serve_help(binary)


def buffered_record_args(binary):
    """Keep historical split-read controls from silently switching readers."""
    check(not accepts_table_policy(binary),
          "split reads require the archived executable. Run bash experiments/demand/compare/build.sh "
          "--baseline and use target/demand-comparison/bin/baseline")
    return ("--lsm-records", "read") if "--lsm-records" in serve_help(binary) else ()


def variants(values):
    out = {}
    for text in values:
        name, spec = text.split("=", 1)
        binary, *args = spec.split(",")
        check(re.fullmatch(r"[\w-]+", name) and name not in out, "variant name")
        options = []
        for opt in args:
            key, value = opt.split("=")
            check(re.fullmatch("[a-z-]+", key) and value.isdigit(), "expected name=number")
            options.extend(["--" + key, value])
        exe = Path(binary).resolve()
        out[name] = (exe, signature(exe), options)
    return out


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--client", type=Path, required=True)
    p.add_argument("--out", type=Path, required=True)
    p.add_argument("--cases", nargs="+", choices=CASES, required=True)
    p.add_argument("--pairs", type=int, default=8)
    p.add_argument("--ms", type=int, default=1000)
    p.add_argument("--seed", type=int, default=61001)
    p.add_argument("--warm", action="store_true", help="add an identical warmup phase")
    p.add_argument("--max-live", type=int, help="per-stream client maximum for all variants")
    p.add_argument("--batch-size", type=int, choices=range(1, 65), metavar="N",
                   help="per-stream GETs per client write for all variants")
    p.add_argument("--server-cores", type=int, help="override the cases' physical server CPU count")
    cpu_arguments(p)
    p.add_argument("--share-cpus", action="store_true",
                   help="place generators on server cores, preferring SMT siblings")
    pinning = p.add_mutually_exclusive_group()
    pinning.add_argument("--no-server-pinning", action="store_true",
                         help="let Linux place service threads within the server CPU set")
    pinning.add_argument("--unpin-variant", metavar="NAME",
                         help="test placement only, using two labels for identical server settings")
    pinning.add_argument("--inherit-affinity", action="store_true",
                         help="start both processes directly with the caller's full CPU set")
    p.add_argument("--variant", action="append", required=True, help="name=binary[,flag=number]")
    args = p.parse_args()
    args.cpu_map, queries = manual_map(p, args)
    if args.cpu_map is not None:
        if args.server_cores is not None or args.no_server_pinning or args.inherit_affinity:
            p.error("CPU assignments conflict with --server-cores, --no-server-pinning and --inherit-affinity")
    if args.inherit_affinity and (args.server_cores is not None or args.share_cpus):
        p.error("--inherit-affinity cannot change the CPU set with --server-cores or --share-cpus")
    check(args.ms >= 400 and args.ms % 100 == 0 and args.pairs > 0, "duration or pair count")
    args.out.mkdir(exist_ok=True, parents=True)
    client = args.client.resolve()
    sha = signature(client)
    cores = topology()
    host = args.out / "machine.json"
    info = machine(cores)
    if host.exists():
        previous = json.loads(host.read_text())
        if "timing" not in previous:
            del info["timing"]  # Resume directories created before timing metadata.
        check(previous == info, "changed machine or CPU set")
    else:
        host.write_text(json.dumps(info, indent=2) + "\n")
    servers = variants(args.variant)
    if args.cpu_map is not None:
        for _, _, opts in servers.values():
            if "--queries" in opts and query_count(opts) != queries:
                p.error("variant query count differs from the specified query CPUs")
            if queries > 1 and "--queries" not in opts:
                opts.extend(["--queries", str(queries)])
    native = set()
    if not (args.no_server_pinning or args.inherit_affinity):
        for binary in {entry[0] for entry in servers.values()}:
            flags = serve_help(binary).split()
            if "--query-cpus" in flags or "--cpu-map" in flags:
                native.add(binary)
            elif args.cpu_map is not None:
                p.error(f"{binary} does not support CPU placement")
    if args.unpin_variant:
        check(len(servers) == 2 and args.unpin_variant in servers,
              "--unpin-variant requires two labels including the unpinned label")
        a, b = servers.values()
        check(a[1:] == b[1:], "placement test requires identical server binaries and options")
    rows = []
    for rep in range(args.pairs):
        rng = random.Random(args.seed + rep // 2)
        jobs = []
        for name in args.cases:
            order = list(servers)
            rng.shuffle(order)
            jobs.append((name, order))
        rng.shuffle(jobs)
        if rep % 2:
            jobs = [(name, order[::-1]) for name, order in reversed(jobs)]
        for name, order in jobs:
            case = list(CASES[name])
            if args.inherit_affinity:
                case[1] = len(cores)
            if args.server_cores is not None:
                case[1] = args.server_cores
            if args.cpu_map is not None:
                try:
                    cpus = mapped_placement(cores, case, args.cpu_map, queries=queries, share=args.share_cpus,
                                            smt=name in SMT_CASES)
                except ValueError as error:
                    p.error(str(error))
            else:
                cpus = placement(cores, case, rep, share=args.share_cpus, smt=name in SMT_CASES,
                                 inherit=args.inherit_affinity)
            if args.warm and len(case[-1]) == 1:
                case[-1] = case[-1] * 2
            size = case[3]
            if name in EVICT_MIB:
                records = EVICT_MIB[name] * 1024**2 // size
            else:
                records = min(4096, 64 * 1024**2 // max(1, size))
            fixture = args.out / f"data-{records}-{size}"
            if not fixture.exists():
                subprocess.run([client, "build", fixture, "--records", str(records),
                                "--bytes", str(size)], check=True)
            for label in order:
                exe, digest, opts = servers[label]
                cfg = dict(variant=label, name=name, server_sha=digest, client_sha=sha,
                           seed=args.seed + rep, cpus=cpus, case=case,
                           options=opts, ms=args.ms, records=records, kernel=os.uname().release)
                if args.inherit_affinity:
                    cfg["inherit_affinity"] = True
                if args.no_server_pinning or args.inherit_affinity:
                    cfg["pin_server"] = False
                if args.unpin_variant:
                    cfg["placement_test"] = args.unpin_variant
                    cfg["pin_server"] = label != args.unpin_variant
                if exe in native and cfg.get("pin_server", True):
                    spec = args.cpu_map or server_map(cpus[0], opts)
                    if spec is not None:
                        cfg["cpu_map"] = spec
                if name == "heavy":
                    # Allow the old server's 64 full frames, including 13-byte headers.
                    cfg["common"] = ["--outbound", str(64 * (size + 13))]
                if args.max_live is not None:
                    cfg["client_args"] = ["--max-live", str(args.max_live)]
                if args.batch_size is not None:
                    cfg.setdefault("client_args", []).extend(["--batch-size", str(args.batch_size)])
                file = args.out / f"{name}-{rep:03d}-{label}.json.gz"
                if file.exists():
                    with gzip.open(file, "rt") as f:
                        d = json.load(f)
                    check(d["config"] == cfg, f"changed trial {file}")
                    validate(d)
                else:
                    d = trial(cfg, client, exe, fixture)
                    tmp = file.with_suffix(".tmp")
                    with gzip.open(tmp, "wt") as f:
                        json.dump(d, f, separators=(",", ":"))
                    tmp.replace(file)
                row = summarize(d)
                rows.append(row)
                masks = d.get("server_affinity", [])
                layout = "free"
                if masks and all(len(mask) == 1 for mask in masks):
                    layout = ",".join(str(mask[0]) for mask in masks)
                print(f"{file.stem}  {row['timely']:.0f}/s  p99 {row['p99_us']} us  "
                      f"timeouts {row['timeout_pct']:.3f}%  cores {row['cores']:.2f}  "
                      f"CPUs {layout if masks else 'unrecorded'}", flush=True)
    with (args.out / "trials.csv").open("w", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=list(rows[0]))
        writer.writeheader()
        writer.writerows(rows)
    for name in args.cases:
        for label in servers:
            sub = [r for r in rows if r["variant"] == label and r["case"] == name]
            print(name, label, *(round(statistics.median(r[k] for r in sub if r[k] is not None), 3)
                                 for k in ["timely", "p99_us", "timeout_pct", "cores", "startup_ms"]))


if __name__ == "__main__":
    main()
