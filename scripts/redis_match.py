#!/usr/bin/env python3
"""Run the same open-loop GET schedule against Redis and both io_uring modes."""
import argparse
from dataclasses import asdict, replace
import gzip
import json
import os
from pathlib import Path

from adaptive_client import AUTO16, FULL, GENERATORS, PERIOD_NS, Experiment, check_trace
from batching import BURST, CONNS, PATHS, REFILL, Case, run_suite, validate

SUITES = ("smoke", "sweep", "sustained", "saturation", "deadline", "refill", "pin4")
# Hold the adaptive client's usual short-deadline limits throughout the run.
PIN4 = replace(FULL, name="pin4", live=8, size=4)
# Every configuration runs first, second and last twice, with both orders
# for its two peers. The six permutations also balance immediate predecessors.
ORDERS = (
    ("redis", "fixed", "feedback"), ("feedback", "fixed", "redis"),
    ("fixed", "redis", "feedback"), ("feedback", "redis", "fixed"),
    ("fixed", "feedback", "redis"), ("redis", "feedback", "fixed"),
)
RATES = (200, 300, 150, 60, 100, 180, 220, 250)


def workloads(key):
    def case(name, rates, ms=500, deadline=2000):
        return Case("redis-match", name, tuple(r*1000 for r in rates),
                    ms=ms, cap=16, deadline=deadline)

    if key == "smoke":
        return [case("smoke", (60, 200, 300, 60), 200)]
    if key == "sweep":
        return [case(f"rate{r}", (r,)*4) for r in RATES] + [
            case("tight", (100,)*4, deadline=500), case("burst", BURST)]
    if key == "sustained":
        return [case("long200", (200,)*31, 1000)]
    if key == "saturation":
        return [case("long300", (300,)*11, 1000)]
    if key == "deadline":
        return [case("longtight", (100,)*11, 1000, deadline=500)]
    if key == "pin4":
        return [case("pintight", (100,)*11, 1000, deadline=500)]
    if key == "refill":
        return [case(f"refill{r}", (r,)*4) for r in (150, 200, 300)]
    raise ValueError("unknown suite")


def workload(case, mode, policy):
    engine = "redis" if mode == "redis" else "uring"
    return Experiment(case, (policy,), fixed=mode=="fixed", engines=(engine,))


def client(key):
    return {"refill":REFILL, "pin4":PIN4}.get(key, AUTO16)


def definitions(key):
    policy = client(key)
    return json.loads(json.dumps([
        dict(case=asdict(case), clients={policy.name:policy.args()},
             control_period_ns=PERIOD_NS if policy == AUTO16 else None,
             generators=GENERATORS, redis=["--redis"], transfer=PATHS["batch"],
             servers={m:workload(case,m,policy).server.args() for m in ("fixed","feedback")})
        for case in workloads(key)]))


def schedule(key, repeats):
    policy = client(key)
    cases = workloads(key)
    for rep in range(1, repeats+1):
        for i, case in enumerate(cases):
            for mode in ORDERS[(rep-1+i) % len(ORDERS)]:
                test = workload(case, mode, policy)
                yield test, policy, test.engines[0], rep


def mode_of(t):
    if t["engine"] == "redis":
        return "redis"
    return "feedback" if t["server"]["controller"] else "fixed"


def audit(folder):
    env = json.loads((folder/"environment.json").read_text())
    if (env["tests"] != definitions(env["suite"]) or env["connections"] != CONNS
            or env["sample_ms"] != 100 or env["miss_every"] != 20
            or env["backends"] != ["uring", "redis"] or len(set(env["cpus"])) != 5
            or env["repeats"] < 1 or not env["redis_sha256"] or not env["binary_sha256"]):
        raise ValueError("different server or workload settings")
    jobs = schedule(env["suite"], env["repeats"])
    with gzip.open(folder/"trials.jsonl.gz", "rt") as f:
        for (test, policy, engine, rep), line in zip(jobs, f, strict=True):
            t = json.loads(line)
            if (t["engine"], t["rep"]) != (engine, rep):
                raise ValueError("unmatched repetition")
            if engine == "redis" and f'v={t["server"]["version"]} ' not in env["redis"]:
                raise ValueError("unexpected Redis version")
            validate(test, policy, t, env["seed"]+rep)
            check_trace(test, policy, t)
            yield t


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--suite", choices=SUITES, required=True)
    p.add_argument("--out", type=Path, required=True)
    p.add_argument("--cpus", type=int, nargs=5, default=[4,8,10,12,14])
    p.add_argument("--repeats", type=int, default=len(ORDERS))
    p.add_argument("--seed", type=int, default=2701)
    p.add_argument("--redis-server", type=Path)
    p.add_argument("--resume", action="store_true")
    opts = p.parse_args()
    if (opts.repeats <= 0 or opts.seed < 0 or len(set(opts.cpus)) != 5
            or not set(opts.cpus) <= os.sched_getaffinity(0)):
        p.error("choose five available CPUs, positive repeats and a nonnegative seed")
    opts.backends = ("uring", "redis")
    run_suite(opts, definitions(opts.suite), list(schedule(opts.suite,opts.repeats)), check_trace)


if __name__ == "__main__":
    main()
