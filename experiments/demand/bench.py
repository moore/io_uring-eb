"""Measure demand fidelity against a warm, pinned Rust LSM on loopback."""
import argparse
import csv
import gzip
import hashlib
import json
import math
import os
from pathlib import Path
import random
import statistics
import subprocess
import sys

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "scripts"))
import tune

BINARY = ROOT / "target/release/uring-kv"
MODELS = ["poisson", "combined", "bursty"]
CLIENTS = 128
FIELDS = [
    "offered", "generator_late", "suppressed", "window_full", "shared_full",
    "backoff", "socket_blocked", "local_rejected", "rtt_rejected", "sent", "wire_starts",
    "hits", "misses", "timeouts", "unanswered", "late", "useful_bytes",
]


def fano(series):
    return statistics.variance(series) / statistics.mean(series) if sum(series) else None


def verify(d):
    c, s = d["client"], d["server"]["stats"]
    assert c["timing"] == "scheduled_arrival_to_reply" and c["largest_write_gets"] <= 1
    assert c["peak_live_per_stream"] <= 16 and c["deadline_us"] == 2000
    phases, samples = d["phases"], d["samples"]
    assert len(phases) == 2 and len(samples) == 2 * phases[0]["ms"]
    assert sum(p["offered"] for p in phases) == sum(c["offered_per_stream"])
    sent = sum(p["sent"] for p in phases)
    assert sent == sum(c["sent_per_stream"]) == sum(c["sent_per_generator"]) == s["received"]
    assert sent == c["verified_hits"] + c["verified_misses"] + c["unanswered"]
    assert s["rejected_full"] + s["expired_on_arrival"] == c["unanswered"]
    assert s["admitted"] == s["completed"] == d["server"]["admission"]["retired"] == sent - c["unanswered"]
    for phase in phases:
        bins = [r for r in samples if r["phase"] == phase["phase"]]
        assert len(bins) == phase["ms"] and phase["sent"] == phase["wire_starts"]
        assert all(phase[f] == sum(r[f] for r in bins) for f in FIELDS)
        for field, key in [("offered", "offered_fano"), ("wire_starts", "wire_fano")]:
            value = fano([r[field] for r in bins])
            assert phase[key] == value or math.isclose(phase[key], value, abs_tol=1e-9)
        for row in [phase, *bins]:
            good = row["hits"] + row["misses"]
            assert row["offered"] == row["sent"] + row["local_rejected"] + row["suppressed"] + row["generator_late"]
            assert row["suppressed"] == sum(row[x] for x in ["window_full", "shared_full", "backoff", "socket_blocked"])
            assert row["sent"] == good + row["timeouts"] == good + row["late"] + row["unanswered"]
            for field, key in [("offered", "timely_offered_pct"), ("sent", "timely_sent_pct")]:
                assert row[key] == (100 * good / row[field] if row[field] else None)
            if row["answer_p99_us"] is not None:
                assert row["answer_p99_us"] >= row["wire_answer_p99_us"]
            if row["sent"]:
                assert row["dispatch_lag_p99_us"] <= c["max_lag_us"]
            if row["demand"] == "bursty":
                assert row["offered_on"] == row["offered"]


def trial(args, model, rate, seed, client_binary):
    server, client = args.server_cpus, args.client_cpus
    explicit = tune.accepts_table_policy(args.binary)
    records = ["--table-policy", "warm"] if explicit else tune.buffered_record_args(args.binary)
    service = [args.binary, "serve", args.fixture, "--addr", "127.0.0.1:0", "--clients", str(CLIENTS),
               "--lsm-index", "locked", "--lsm-fences", *records,
               "--cpu-map", ",".join(map(str, server))]
    with tune.run(server, service) as db:
        hello = json.loads(db.stdout.readline())
        if explicit:
            assert hello["table_policy"] == "warm" and hello["index"]["records"] == "hybrid"
        threads = tune.ready(db, len(server), server=True)
        assert [os.sched_getaffinity(int(t.name)) for t in threads] == [{cpu} for cpu in server]
        bench = [client_binary, "bench", "--addr", hello["listen"], "--records", "65536",
                 "--connections", str(CLIENTS), "--generators", str(len(client)),
                 "--rates", f"{rate},{rate}", "--phase-ms", str(args.ms), "--sample-ms", "1",
                 "--arrival-seed", str(seed), "--demand", model]
        with tune.run(client, bench) as gen:
            workers = tune.ready(gen, len(client) + 1)[1:]
            for task, cpu in zip(workers, client):
                os.sched_setaffinity(int(task.name), {cpu})
                assert os.sched_getaffinity(int(task.name)) == {cpu}
            raw = gen.communicate(timeout=30 + args.ms / 500)[0]
            assert gen.returncode == 0
        final = json.loads(db.communicate(timeout=20)[0])
        assert db.returncode == 0
    meta, *rows = map(json.loads, raw.splitlines())
    d = dict(hello=hello, server=final, client=meta, server_cpus=server, client_cpus=client,
             kernel=os.uname().release, binary=hashlib.sha256(args.binary.read_bytes()).hexdigest(),
             client_binary=hashlib.sha256(client_binary.read_bytes()).hexdigest(),
             phases=[r for r in rows if r["kind"] == "phase"],
             samples=[r for r in rows if r["kind"] == "sample"])
    verify(d)
    return d


def summary(d):
    c = d["client"]
    p = d["phases"][1]
    return dict(arrival_seed=c["arrival_seed"], schedule_id=c["schedule_id"],
                run_peak_live_per_stream=c["peak_live_per_stream"], run_window_increases=c["window_increases"],
                **{k: p.get(k) for k in [
                    "demand", "load", "ms", *FIELDS, "on_ns", "offered_on", "offered_rate",
                    "send_rate", "goodput", "timely_offered_pct", "timely_sent_pct",
                    "answer_p50_us", "answer_p99_us", "answer_p999_us", "p99_us",
                    "wire_answer_p99_us", "dispatch_lag_p50_us", "dispatch_lag_p99_us",
                    "offered_fano", "wire_fano", "offered_gap_cv", "wire_gap_cv"
                ]})


def numbers(raw):
    return list(map(int, raw.split(",")))


def schedule(args):
    for seed in range(args.seed, args.seed + args.reps):
        rng = random.Random(seed)
        for rate in rng.sample(args.rates, len(args.rates)):
            for model in rng.sample(MODELS, len(MODELS)):
                clients = [("", args.binary)]
                if args.window_client:
                    clients.append(("-probe", args.window_client))
                    rng.shuffle(clients)
                for suffix, binary in clients:
                    yield seed, rate, model, suffix, binary


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("out", type=Path, help="New directory for logs and summary.csv")
    parser.add_argument("--binary", type=Path, default=BINARY,
                        help="Server and control client (default: target/release/uring-kv)")
    parser.add_argument("--fixture", type=Path, default=ROOT / "target/read-path/fixtures/n65536-t8")
    parser.add_argument("--server-cpus", type=numbers, default="0,2,4,6,8")
    parser.add_argument("--client-cpus", type=numbers, default="10,12,14,11,13,15")
    parser.add_argument("--rates", type=numbers, default="20000,50000,100000,200000")
    parser.add_argument("--ms", type=int, default=2000)
    parser.add_argument("--reps", type=int, default=5)
    parser.add_argument("--seed", type=int, default=60100)
    parser.add_argument("--window-client", type=Path, help="Pair each schedule with an isolated window probe")
    args = parser.parse_args()
    if not __debug__ or args.ms < 2 or len(args.client_cpus) < 2:
        parser.error("enable assertions, use at least two generators and two 1 ms samples per phase")
    args.out.mkdir(parents=True, exist_ok=False)
    (args.out / "machine.json").write_text(json.dumps(tune.machine(tune.topology()), indent=2)+"\n")
    with args.fixture.open("rb") as src:
        while src.read(1 << 20):
            pass
    with (args.out / "summary.csv").open("w", newline="") as dst:
        writer = None
        traces = {}
        for seed, rate, model, suffix, binary in schedule(args):
            trial_id = f"{seed}-{rate}-{model}{suffix}"
            data = trial(args, model, rate, seed, binary)
            with gzip.open(args.out / f"{trial_id}.json.gz", "wt", compresslevel=3) as log:
                json.dump(data, log, separators=(",", ":"))
            row = summary(data)
            identity = row["schedule_id"], row["offered"]
            assert identity == traces.setdefault((seed, rate, model), identity)
            if args.window_client:
                row["policy"] = "probe" if suffix else "control"
            if writer is None:
                writer = csv.DictWriter(dst, fieldnames=row, lineterminator="\n")
                writer.writeheader()
            writer.writerow(row)
            dst.flush()
            print(trial_id, *(f"{k}={row[k]}" for k in
                  ("offered", "generator_late", "sent", "goodput", "answer_p99_us")), flush=True)


if __name__ == "__main__":
    main()
