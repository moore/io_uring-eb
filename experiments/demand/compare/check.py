"""Reconcile the scheduled arrivals, client decisions, replies and server counters."""
import json
import math
import statistics
import subprocess

from run import BIN

DECISIONS = ("socket_blocked", "window_full", "backoff", "shared_full")
COUNTS = ("offered", "offered_on", "on_ns", "sent", "wire_starts", "generator_late",
          "suppressed", *DECISIONS, "local_rejected", "rtt_rejected", "hits", "misses",
          "late", "unanswered", "timeouts")
DEMAND = ("start_ms", "offered", "on_ns", "offered_on")


def replay(cfg, binaries=BIN):
    """Regenerate the schedule using a single generator, without sockets."""
    rate = cfg["rate"]
    args = [binaries / "uring-kv", "bench", "--demand-only", "--generators", "1",
            "--demand", "combined", "--arrival-seed", str(cfg["seed"]), "--seed", "42",
            "--connections", "128", "--rates", f"{rate},{rate}", "--records", "65536",
            "--bytes", "4096", "--miss-every", "20", "--deadline-us", "2000",
            "--phase-ms", str(cfg["ms"]), "--sample-ms", "1"]
    meta, *rows = map(json.loads, subprocess.check_output(args).splitlines())
    samples = [r for r in rows if r["kind"] == "sample"]
    return meta, {k: [s[k] for s in samples] for k in DEMAND}


def check_server(d, client, sent):
    mode = d["config"]["mode"]
    s = d["server"]["stats"]
    assert s["received"] == sent
    if mode == "redis":
        assert s["version"] == "8.0.5" and s["io_threads"] == 5 and s["io_threads_active"] == 1
        assert s["evicted_keys"] == s["rejected_connections"] == s["total_error_replies"] == 0
        assert s["hits"] == client["verified_hits"] and s["misses"] == client["verified_misses"]
        assert sent == s["hits"] + s["misses"]
        return

    h = d["hello"]
    assert h["lookup"] == mode and h["fixed_file"] and h["tuning"]["lsm_tables"] == 8
    assert h["tuning"]["cpu_map"] == dict(automatic_writers=False, receiver=0, query=2,
                                         writers=[4, 6, 8])
    assert s["framing_errors"] == s["io_errors"] == s["canceled"] == 0
    assert s["rejected_full"] + s["expired_on_arrival"] == client["unanswered"]
    assert s["admitted"] == s["searches"] == s["completed"] == sent - client["unanswered"]
    assert s["file_reads"] + s.get("mapped_values", 0) == client["verified_hits"]
    assert d["server"]["admission"]["retired"] == s["completed"]
    if mode == "rust":
        name = d["config"]["name"].removeprefix("trace-")
        reader = name.removeprefix("buffered-").removesuffix("-no-fences")
        if reader not in ("populate", "reuse", "inline", "direct", "whole", "hybrid"):
            reader = "read"
        assert h["index"].get("records", "read") == reader
        locked = not name.startswith("buffered")
        directory = (name.startswith("combined-") or name.endswith("-directory")
                     or name in ("read", "populate", "reuse", "forced", "inline", "direct", "whole", "hybrid")
                     or name in ("original", "paced", "poisson", "combined"))
        assert h["index"]["mode"] == ("locked" if locked else "buffered")
        # The 65,536-key fixture has the same eight tables and page boundaries in every trial.
        assert h["index"]["fence_bytes"] == (6976 if directory else 0)
        assert h["index"]["locked_bytes"] == h["index"]["mapped_bytes"] == (1056 * 1024 if locked else 0)
        assert s["index_pages"] > 0 and not s.get("bpf_enters")
        assert s["mapped_pages"] == (s["index_pages"] if locked else 0)
    else:
        assert mode == "ebpf" and s["mapped_pages"] == 0
        assert h["index"]["mode"] == "buffered" and h["index"]["locked_bytes"] == 0
        assert s["index_pages"] > 0 and s["bpf_jit_bytes"] and s["bpf_enters"] and s["bpf_submits"]


def cpu_usage(d):
    """Two guest schedstat snapshots, including polling, inside the measurement phase."""
    a, b = d["cpu"]
    duration = b[0] - a[0]
    assert duration > 0 and len(a[1]) == len(b[1]) == 11
    redis = d["config"]["mode"] == "redis"
    cpus = ([2, 0] if redis else [0, 2]) + [4, 6, 8, 10, 12, 14, 11, 13, 15]
    usage = []
    for x, y, cpu in zip(a[1], b[1], cpus, strict=True):
        assert x[:3] == y[:3] and y[2] == cpu
        usage.append(100 * (y[3] - x[3]) / duration)
    assert b[3] - a[3] == 0
    return dict(sample_seconds=duration / 1e9, cpu_query_or_main_pct=usage[0 if redis else 1],
                cpu_receive_pct=None if redis else usage[0],
                cpu_writers_or_io_pct=sum(usage[1 if redis else 2:5]),
                cpu_server_pct=sum(usage[:5]), cpu_generators_pct=sum(usage[5:]))


def verify(d, schedule):
    meta, arrivals = schedule
    cfg = d["config"]
    client, warm, p, bins = d["rows"]
    assert [r["kind"] for r in d["rows"]] == ["client", "phase", "phase", "bins"]
    assert client["timing"] == "scheduled_arrival_to_reply" and client["deadline_us"] == 2000
    assert client["seed"] == 42 and client["arrival_seed"] == cfg["seed"]
    assert client["demand"] == "combined" and client["burst_share"] == 0.5
    assert client["burst_on_us"] == 5000 and client["burst_off_us"] == 15000
    assert client["sample_ms"] == 1 and client["max_lag_us"] == 50
    assert client["virtual_clients"] == len(client["offered_per_stream"]) == 128
    assert client["peak_live_per_stream"] <= 16 and client["largest_write_gets"] == 1
    if cfg["rate"] <= 50000:
        assert client["peak_live_per_stream"] == 1 and client["window_increases"] == 0
    assert client["max_live_total"] is None and len(client["sent_per_generator"]) == 6
    assert all(client[k] == meta[k] for k in ("schedule_id", "offered_per_stream"))
    assert all(bins[k] == arrivals[k] for k in DEMAND)
    ms = cfg["ms"]
    assert bins["start_ms"] == list(range(2 * ms))
    assert all(len(bins[k]) == 2 * ms for k in COUNTS)
    assert sum(bins["offered"]) == sum(client["offered_per_stream"])
    sent = sum(bins["sent"])
    assert sent == sum(client["sent_per_stream"]) == sum(client["sent_per_generator"])
    assert sent == client["verified_hits"] + client["verified_misses"] + client["unanswered"]
    assert sum(bins["unanswered"]) == client["unanswered"]
    check_server(d, client, sent)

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
            expected = statistics.variance(counts) / statistics.mean(counts)
            assert math.isclose(phase[fano], expected, abs_tol=1e-9)
        assert phase["answer_p99_us"] >= phase["wire_answer_p99_us"]
    for i in range(2 * ms):
        assert bins["suppressed"][i] == sum(bins[k][i] for k in DECISIONS)
        assert bins["offered"][i] == sum(bins[k][i] for k in (
            "sent", "local_rejected", "suppressed", "generator_late"))
        assert bins["sent"][i] == bins["hits"][i] + bins["misses"][i] + bins["timeouts"][i]
        assert bins["timeouts"][i] == bins["late"][i] + bins["unanswered"][i]
        if bins["sent"][i]:
            assert bins["dispatch_lag_p99_us"][i] <= client["max_lag_us"]
    return cpu_usage(d)
