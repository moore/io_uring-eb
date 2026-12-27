#!/usr/bin/env python3
"""Paired server FIFO, clock and grouped I/O trials using the same adaptive client."""
import argparse
from dataclasses import asdict, dataclass, replace
import gzip
import json
import os
from pathlib import Path

from adaptive_client import AUTO16, GENERATORS, LIMITS, PERIOD_NS, Experiment, check_trace
from admission import Mode
from batching import CONNS, PATHS, Case, run_suite, validate
from redis_match import PIN4


@dataclass(frozen=True)
class Server(Mode):
    stage: str = "off"
    width: int = 16
    audit_clock: bool = False
    predict: bool = False
    residence_audit: bool = False
    sample_audit: bool = False
    idle_reset_us: int | None = None
    midpoint: bool = False

    def args(self):
        flags = super().args()
        if self.stage != "off":
            flags.extend(["--server-batch", self.stage, "--server-batch-size", str(self.width)])
        if self.audit_clock:
            flags.append("--batch-audit")
        if self.predict:
            flags.append("--predict-budget")
        if self.residence_audit:
            flags.append("--residence-audit")
        if self.sample_audit:
            flags.append("--sample-audit")
        if self.idle_reset_us is not None:
            flags.extend(["--idle-reset-us", str(self.idle_reset_us)])
        if self.midpoint:
            flags.append("--retire-midpoint")
        return flags


@dataclass(frozen=True)
class Trial(Experiment):
    variant: str = "off"
    helper_cpu: int | None = None

    @property
    def server(self):
        # Use 35% of the original client budget as the mean residence
        # target in each matched run unless the sweep overrides it.
        target = 0 if self.fixed else max(1, (35*self.case.deadline + 50)//100)
        if self.variant.startswith(("admission", "hybrid", "retire")):
            parts = self.variant.split("-")
            stage = parts[-1] if parts[-1] in ("queue", "full") else "off"
            initial = 128 if self.variant == "admission-open" else 32
            if self.variant.startswith("admission-us"):
                target = int(self.variant.removeprefix("admission-us"))
                initial = 128
            if self.case.name == "target125":
                target = 125
            return Server(self.variant, target=target, initial=initial,
                          interval=0 if parts[0] == "retire" else 100_000,
                          clock=parts[0], stage=stage, predict="predict" in parts,
                          residence_audit="audit" in parts, sample_audit="check" in parts,
                          midpoint="midpoint" in parts,
                          idle_reset_us=100_000 if self.variant == "retire-predict-long" else None)
        stage = self.variant.removeprefix("feedback-").removeprefix("audit-")
        width = 16
        if stage.startswith("width"):
            width, stage = int(stage[5:]), "full"
        return Server(self.variant, target=target, clock="receive", stage=stage, width=width,
                      audit_clock=self.variant.startswith("audit-"))


STAGES = ("off", "queue", "clock", "full", "redis")
FEEDBACK = ("feedback-off", "feedback-clock", "feedback-full")
WIDTHS = tuple(f"width{n}" for n in (1, 2, 4, 8, 16))
STRESS_CLIENTS = (AUTO16, PIN4, *(p for p in LIMITS if p.live in (8, 16) and p.size == 8))
PIN4_Q4 = replace(PIN4, name="pin4_q4", backlog=4)
AUTO4_Q4 = replace(AUTO16, name="auto4_q4", size=4, backlog=4)
BACKLOG_CLIENTS = (PIN4, PIN4_Q4, replace(AUTO16, name="auto4_q16", size=4), AUTO4_Q4)
SHORT_CLIENTS = (PIN4_Q4, replace(AUTO4_Q4, name="auto4_q4_live8", live=8), AUTO4_Q4)
COUNTER = ("off", "clock", "full", "admission", "admission-full", "redis")
HYBRID = ("admission", "admission-predict", "hybrid", "hybrid-predict")
RETIRE = (*HYBRID, "retire", "retire-predict")
RECOVERY = ("retire", "retire-predict-long", "retire-predict")


def steady(rate, seconds=10, deadline=2000):
    name = f"rate{rate}" if deadline == 2000 else f"tight{rate}"
    return Case("server-batch", name, (rate * 1000,) * (seconds + 1), ms=1000,
                cap=16, deadline=deadline)


def sequence(name, rates, ms=500):
    return Case("server-batch", name, tuple(r*1000 for r in rates), ms=ms, cap=16)


def short_deadlines():
    return [replace(steady(rate, 6, 125), name=f"short{rate}") for rate in (100, 300)]


def residence_cases():
    return [steady(rate, 5) for rate in (20, 60, 100, 300, 450, 600)]


LOW_TARGET = replace(steady(450, 5), name="target125")
RETIRE_STEP = sequence("burst", (20, 20, 450, 450, 20, 20))


# One warmup interval per steady run. Keep diagnostics out of throughput comparisons.
SUITES = {
    "smoke": ([sequence("smoke", (60, 200, 450, 60), 200)],
              (*STAGES, *FEEDBACK, "width1", "audit-clock", "audit-full")),
    "stages": ([steady(300), steady(450)], STAGES),
    "sustained": ([steady(200, 30)], STAGES),
    "confirm": ([steady(300, 30)], ("off", "clock", "full", "feedback-full", "redis")),
    "feedback": ([steady(200), steady(300), steady(450)], (*FEEDBACK, "full")),
    "width": ([steady(450, 5)], WIDTHS),
    "deadline": ([steady(100, deadline=500)], ("off", "clock", "full", *FEEDBACK, "redis")),
    "sweep": ([sequence(f"rate{r}", (r,)*4) for r in (60, 150, 250, 325, 350, 375, 400, 500)],
              ("off", "clock", "full", "redis")),
    "burst": ([sequence("burst", (20, 20, 450, 450, 20, 20))],
              ("off", "clock", "full", "feedback-full", "redis")),
    "audit": ([steady(200, 4), steady(450, 4), steady(100, 4, 500), steady(300, 4, 500)],
              ("audit-clock", "audit-full")),
    # Follow up on the adaptive client falling to one live GET at this load.
    "stress": ([steady(300, 4, 500)], ("off", "clock", "full", "redis")),
    "ramp": ([Case("server-batch", "warm300", (100_000,) + (300_000,)*4,
                   ms=1000, cap=16, deadline=500)], ("off", "clock", "full", "redis")),
    "backlog": ([steady(300, 4, 500)], ("full", "redis")),
    "tight-confirm": ([steady(300, 10, 500)], ("off", "clock", "full", "feedback-full", "redis")),
    "admission-smoke": ([sequence("smoke", (60, 200, 450, 60), 200)],
                        (*COUNTER, "admission-queue", "admission-open", "feedback-off")),
    "admission-main": ([steady(300), steady(450)], COUNTER),
    "admission-headroom": ([steady(600)], ("off", "clock", "admission", "admission-queue",
                                          "admission-full", "redis")),
    "admission-light": ([steady(100, 10, 500)], COUNTER),
    "admission-tight": ([steady(300, 10, 500)], COUNTER),
    "admission-burst": ([sequence("burst", (20, 20, 450, 450, 20, 20))],
                        ("off", "clock", "full", "admission", "admission-open", "redis")),
    "admission-targets": ([steady(450)], ("admission", "admission-open", "admission-us250",
                                          "admission-us125", "admission-us75", "admission-us40")),
    "admission-placement": ([steady(300, 6), steady(450, 6)],
                            ("admission-shared", "admission-isolated")),
    "hybrid-smoke": ([sequence("smoke", (10, 60, 450, 20), 400)],
                     (*HYBRID, "hybrid-audit", "hybrid-predict-full")),
    "hybrid-calibration": ([Case("server-batch", "sparse200", (200,)*7, ms=1000, cap=16),
                            *(steady(rate, 6) for rate in (1, 20, 60, 100))],
                           ("admission", "hybrid", "hybrid-predict", "hybrid-audit")),
    "hybrid-validation": ([steady(20, 6), steady(100, 6)],
                          ("admission", "hybrid", "hybrid-predict", "hybrid-audit")),
    # Observe the fallback under real pressure. Timing every GET changes
    # saturation throughput, so keep this out of the paired speed suite.
    "hybrid-pressure": ([steady(300, 6), steady(450, 6)], ("hybrid-audit",)),
    "hybrid-load": ([steady(300), steady(450)], HYBRID),
    "retire-smoke": ([sequence("smoke", (20, 60, 450, 20), 400)],
                     ("retire", "retire-predict", "retire-audit", "retire-predict-full")),
    "retire-accuracy": ([steady(rate, 5) for rate in (20, 60, 100, 300, 450)], ("retire-audit",)),
    "retire-check": (residence_cases(), ("retire", "retire-check")),
    "retire-cohort": (residence_cases(), ("retire-check",)),
    "retire-validate": ([*residence_cases(), LOW_TARGET], ("retire-midpoint-check",)),
    "retire-response": ([steady(450, 5), LOW_TARGET, RETIRE_STEP], ("retire", "retire-midpoint")),
    "retire-transfer": ([steady(300, 5, 500)],
                        ("retire", "retire-midpoint", "retire-midpoint-check")),
    "retire-load": ([steady(rate, 5) for rate in (20, 60, 100)] + [steady(300), steady(450)],
                    ("admission", "hybrid-predict", "retire", "retire-predict")),
    "retire-tight": ([steady(300, 10, 500)], RETIRE),
    "retire-short": (short_deadlines(), RETIRE),
    "retire-recovery": (short_deadlines(), RECOVERY),
    "retire-fixed": (short_deadlines(), RECOVERY),
    "retire-burst": ([RETIRE_STEP], RETIRE),
}


def clients(suite):
    return {"stress": STRESS_CLIENTS, "backlog": BACKLOG_CLIENTS,
            "admission-tight": (SHORT_CLIENTS[1],),
            "retire-tight": (SHORT_CLIENTS[1],),
            "retire-short": (SHORT_CLIENTS[1],),
            "retire-recovery": (SHORT_CLIENTS[1],),
            "retire-fixed": (PIN4_Q4,),
            "retire-transfer": (SHORT_CLIENTS[1],),
            "tight-confirm": SHORT_CLIENTS}.get(suite, (AUTO16,))


def trial(case, variant, policy=AUTO16):
    engine = "redis" if variant == "redis" else "uring"
    return Trial(case, (policy,), fixed=not variant.startswith(("feedback-", "admission", "hybrid", "retire")),
                 engines=(engine,), variant=variant)


def definitions(suite):
    cases, variants = SUITES[suite]
    tests = dict(cases=[asdict(c) for c in cases], variants=variants,
                 clients={p.name: p.args() for p in clients(suite)}, generators=GENERATORS,
                 control_period_ns=PERIOD_NS, transfer=PATHS["batch"],
                 servers={c.name: {v: (["--redis"] if v == "redis" else trial(c, v).server.args())
                                   for v in variants} for c in cases})
    return json.loads(json.dumps(tests))


def schedule(suite, repeats, reactor=4, spare=6):
    cases, variants = SUITES[suite]
    policies = clients(suite)
    n = len(variants)
    # Balanced Latin square. For odd n the second cycle reverses each row.
    row = [(-1 if i % 2 == 0 else 1) * ((i + 1)//2) for i in range(n)]
    for i in range(repeats):
        for j, case in enumerate(cases):
            order = row[::-1] if n % 2 and (i//n) % 2 else row
            for pos in range(len(policies)):
                # Rotate both client blocks and the server order within each
                # client. Each client sees every server in each position.
                index = (pos + i) % len(policies)
                policy = policies[index]
                for k in order:
                    job = trial(case, variants[(k+i+j+index) % n], policy)
                    if suite == "admission-placement":
                        cpu = spare if job.variant == "admission-isolated" else reactor
                        job = replace(job, helper_cpu=cpu)
                    yield job, policy, job.engines[0], i+1


def check_trial(test, policy, t):
    check_trace(test, policy, t)
    if test.helper_cpu is not None:
        if t["helper_cpu"] != test.helper_cpu or not 0 <= t["pin_us"] < 100_000:
            raise ValueError("unexpected admission thread placement")
    elif "helper_cpu" in t:
        raise ValueError("unexpected sampler pin")
    if t["engine"] != "redis":
        check_grouping(test.server, t["server"])


def check_grouping(mode, s):
    """On this fixture each non-empty hit fits one buffered READ."""
    g, a, x = s["groups"], s["stats"], s["transfer"]
    if (s["server_batch"], s["server_batch_size"], s["batch_audit"]) != (
            mode.stage, mode.width, mode.audit_clock):
        raise ValueError("wrong batching mode")
    rejections = a["infeasible"] + a["overload_replies"]
    if (s["queued_groups"] or s["live_groups"] or g["canceled"] or g["canceled_gets"]
            or any(v < 0 for v in g.values())
            or mode.clock == "admission" and s["clock_reads"] != 0
            or mode.clock != "admission" and s["clock_reads"] <= 0
            or x["enters"] <= 0
            or x["sqes"] != a["file_reads"] or not 0 < x["pushes"] <= x["sqes"]
            or a["rejected"] > rejections
            or a["admitted"] + rejections != a["completed"]
            + a["dropped_dispatch"] + a["dropped_output"]):
        raise ValueError("incomplete drain or mismatched GET counts")
    if mode.stage == "off":
        if any(g.values()) or x["pushes"] != x["sqes"]:
            raise ValueError("unexpected grouping on the control")
        return
    if (not 0 < g["enqueued"] == g["dequeued"] == g["released"]
            or not 1 <= g["peak_size"] <= mode.width
            or not g["enqueued"] <= g["slices"] <= a["dequeued"] <= g["enqueued"]*g["peak_size"]
            or g["peak_size"] > a["max_queued"]
            or not 1 <= g["peak_queued"] <= a["max_queued"]
            or not g["peak_queued"] <= g["peak_live"] <= a["max_outstanding"]):
        raise ValueError("inconsistent group accounting")
    if mode.stage == "queue":
        if g["first_reads"] or g["read_groups"]:
            raise ValueError("queue-only mode shared read checks")
    elif (not 0 < g["read_groups"] <= g["slices"]
          or not g["read_groups"] <= g["first_reads"] == a["file_reads"] <= g["read_groups"]*mode.width):
        raise ValueError("shared read checks do not cover all first reads")
    if mode.stage == "full":
        if (x["pushes"] != g["read_groups"] or not 1 <= g["ready_runs"] <= g["ready_gets"]
                or g["ready_gets"] != a["admitted"] - a["dropped_dispatch"]
                or g["ready_gets"] > g["ready_runs"]*g["peak_size"]):
            raise ValueError("unmatched grouped reads or replies")
    elif g["ready_gets"] or g["ready_runs"] or x["pushes"] != x["sqes"]:
        raise ValueError("unexpected grouped I/O")
    if mode.audit_clock:
        if g["timed_groups"] != g["read_groups"] or not 0 <= g["possible_late_reads"] <= g["first_reads"]:
            raise ValueError("incomplete clock audit")
    elif g["timed_groups"] or g["max_prepare_us"] or g["possible_late_reads"]:
        raise ValueError("unexpected instrumentation")


def backends(suite):
    return ("uring", "redis") if "redis" in SUITES[suite][1] else ("uring",)


def audit(folder):
    env = json.loads((folder/"environment.json").read_text())
    key = env["suite"]
    spare = env.get("spare_cpu")
    if ((spare is not None) != (key == "admission-placement") or spare in env["cpus"]):
        raise ValueError("unexpected placement configuration")
    if (env["tests"] != definitions(key) or env["connections"] != CONNS
            or env["sample_ms"] != 100 or env["miss_every"] != 20
            or env["backends"] != list(backends(key)) or len(set(env["cpus"])) != 5
            or env["repeats"] < 1 or not env["binary_sha256"]
            or "redis" in backends(key) and not env["redis_sha256"]):
        raise ValueError("different benchmark configuration")
    with gzip.open(folder/"trials.jsonl.gz", "rt") as data:
        jobs = schedule(key, env["repeats"], env["cpus"][0], spare)
        for (test, policy, engine, rep), line in zip(jobs, data, strict=True):
            t = json.loads(line)
            if (t["engine"], t["rep"]) != (engine, rep):
                raise ValueError("out of order or missing trial")
            if engine == "redis" and f'v={t["server"]["version"]} ' not in env["redis"]:
                raise ValueError("wrong Redis version")
            if test.helper_cpu is not None and t["reactor_cpu"] != env["cpus"][0]:
                raise ValueError("sampler placement changed reactor affinity")
            validate(test, policy, t, env["seed"]+rep)
            check_trial(test, policy, t)
            yield test.variant, t


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--suite", choices=SUITES, required=True)
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("--cpus", type=int, nargs=5, default=[4, 8, 10, 12, 14])
    parser.add_argument("--spare-cpu", type=int, help="Other CPU for the admission-placement suite")
    parser.add_argument("--repeats", type=int)
    parser.add_argument("--seed", type=int, default=4000)
    parser.add_argument("--redis-server", type=Path)
    parser.add_argument("--resume", action="store_true")
    opts = parser.parse_args()
    if opts.repeats is None:
        opts.repeats = 1 if opts.suite.endswith("smoke") else len(SUITES[opts.suite][1])
    if (opts.repeats <= 0 or opts.seed < 0 or len(set(opts.cpus)) != 5
            or not set(opts.cpus) <= os.sched_getaffinity(0)):
        parser.error("choose five available CPUs, positive repeats and a nonnegative seed")
    opts.backends = backends(opts.suite)
    if opts.suite == "admission-placement":
        if opts.spare_cpu is None:
            opts.spare_cpu = 6
        if opts.spare_cpu in opts.cpus or opts.spare_cpu not in os.sched_getaffinity(0):
            parser.error("choose an available spare CPU outside the five workload CPUs")
    elif opts.spare_cpu is not None:
        parser.error("--spare-cpu needs admission-placement")
    jobs = list(schedule(opts.suite, opts.repeats, opts.cpus[0], opts.spare_cpu))
    run_suite(opts, definitions(opts.suite), jobs, check_trial)


if __name__ == "__main__":
    main()
