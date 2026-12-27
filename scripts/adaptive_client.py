#!/usr/bin/env python3
"""Measure client batching and server admission under the same arrival schedules."""

import argparse
from dataclasses import asdict, dataclass, replace
import gzip
import json
import os
from pathlib import Path

from batching import BURST, CONNS, PATHS, RECV, REFILL, SHORT, Case, Pacing, run_suite, validate


@dataclass(frozen=True)
class Client(Pacing):
    switches: tuple = ()

    def args(self):
        return super().args() + list(self.switches)


WIDE = Client("wide", 32, 256, 16, 16, 1000)
FULL = replace(WIDE, name="full", switches=("--full-refill",))
AUTO = replace(WIDE, name="auto", switches=("--adaptive-client","--client-trace"))
AUTO16 = replace(AUTO,name="auto16",live=16)
ADAPTIVE = (AUTO,AUTO16)
DEFAULTS = (REFILL, WIDE, FULL, AUTO)
LIMITS = tuple(replace(FULL, name=f"live{live}_group{size}",live=live,size=size)
               for live in (8,16,24,32) for size in (8,16) if live >= size)
SUITES = ("smoke", "steady", "changes", "sustained", "holdout", "limits", "ceiling", "server")
STEPS = (20, 60, 60, 100, 150, 200, 300, 300, 60, 60, 20, 20)
GENERATORS = 4
PERIOD_NS = 20_000_000


@dataclass(frozen=True)
class Experiment:
    case: Case
    policies: tuple = DEFAULTS
    fixed: bool = False
    engines: tuple = ("uring",)
    stall_ms: int = 0

    @property
    def server(self):
        target = 175 if self.case.deadline == 500 else 700
        return replace(RECV, target=0 if self.fixed else target)


def suite(key):
    def case(label, rates, ms=500, deadline=2000):
        return Case("adaptive-client", label, tuple(r*1000 for r in rates),
                    ms=ms, cap=16, deadline=deadline)
    if key == "smoke":
        c = case("smoke", (60,200,300,60), 200)
        return [Experiment(c), Experiment(c, fixed=True)]
    if key == "steady":
        return [Experiment(case(f"rate{r}", (r,)*4)) for r in (20,60,100,150,200,300)] + [
            Experiment(case("tight", (100,)*4, deadline=500), (*DEFAULTS, SHORT))]
    if key == "changes":
        return [Experiment(case("steps", STEPS), fixed=f) for f in (False,True)] + [
            Experiment(case("burst", BURST))]
    if key == "sustained":
        return [Experiment(case("long200", (200,)*11, 1000), fixed=f) for f in (False,True)]
    if key == "holdout":
        # Independent runs with a longer observation period. A server can
        # record at most 8192 complete control windows in one trace.
        return [Experiment(case("confirm200", (200,)*31, 1000), (AUTO,)),
                Experiment(case("confirm60", (60,)*11, 1000), (REFILL,AUTO))]
    if key == "limits":
        # Hold timer, FIFO capacity and flush behavior fixed while varying
        # the available concurrency and the intended number of GETs per write.
        return [Experiment(case("limits200", (200,)*6, 1000), (*LIMITS,AUTO))]
    if key == "ceiling":
        # The only difference between these adaptive clients is --max-live.
        return [Experiment(case("cap200", (200,)*31, 1000), ADAPTIVE),
                Experiment(case("cap60", (60,)*11, 1000), ADAPTIVE),
                Experiment(case("capsteps", STEPS), ADAPTIVE)]
    if key == "server":
        return [Experiment(case("server200", (200,)*31, 1000), (AUTO16,), fixed=f)
                for f in (False,True)]
    raise ValueError(key)


def definitions(key):
    return json.loads(json.dumps([dict(case=asdict(t.case),server=t.server.args(),
        transfer=PATHS["batch"],clients={p.name:p.args() for p in t.policies},
        control_period_ns=PERIOD_NS,generators=GENERATORS) for t in suite(key)]))


def schedule(key, repeats):
    # Alternate the two server settings within each policy, then rotate and
    # reverse the paired variants to spread thermal drift across the controls.
    tests = suite(key)
    for rep in range(1, repeats+1):
        for label in dict.fromkeys(t.case.name for t in tests):
            matched = [t for t in tests if t.case.name == label]
            variants = [(t,p,"uring",rep) for p in matched[0].policies for t in matched]
            offset = (rep-1)*len(variants)//repeats
            order = variants[offset:]+variants[:offset]
            yield from (order if rep % 2 else reversed(order))


def decide(policy, deadline, current, w, elapsed):
    """Replay the integer control calculation independently of the binary."""
    streams = CONNS // GENERATORS
    rate = lambda n: n * 1_000_000_000 // elapsed // streams
    arrivals = rate(w["offered"])
    initial = dict(live=min(8,policy.live),batch=1)
    if arrivals < (10000 if current["batch"] == 1 else 8500):
        return initial
    horizon = min(policy.wait, deadline//2, 700)
    fit = 1 + arrivals*horizon//1_000_000
    batch = min(1 << (fit.bit_length()-1),policy.live,policy.size)
    if batch == 1:
        return initial
    if w["sent"] and 4*w["good"] < w["sent"]:
        live = (current["live"]+1)//2
        return dict(live=live,batch=min(batch,live))
    service = (rate(w["good"])*horizon + 999_999)//1_000_000
    live = max(8,(batch+service+3)//4*4)
    if (w["writes"] and 4*w["sent"] < 3*current["batch"]*w["writes"]
            and 2*w["queue_ns"] > w["sent"]*horizon*1000):
        live += (batch+1)//2
    return dict(live=min(live,policy.live),batch=batch)


def check_trace(test, policy, trial):
    client, phases = trial["client"], trial["phases"]
    if "--adaptive-client" not in policy.args():
        if "client_trace" in client:
            raise ValueError("unexpected client trace")
        return
    traces = client["client_trace"]
    if len(traces) != GENERATORS:
        raise ValueError("missing generators")
    duration = test.case.ms*len(test.case.loads)*1_000_000
    for trace in traces:
        windows = trace["windows"]
        if not windows or len(windows) != trace["count"]:
            raise ValueError("incomplete client trace")
        expected = dict(live=min(8,policy.live),batch=1)
        start = 0
        for i,w in enumerate(windows):
            elapsed = w["end_ns"]-start
            final = i == len(windows)-1
            if (elapsed <= 0 or (final != (w["end_ns"] >= duration))
                    or not final and elapsed < PERIOD_NS or w["pace"] != expected):
                raise ValueError("bad client control interval")
            if (min(w[k] for k in ("offered","sent","good","queue_ns","writes")) < 0
                    or not 0 <= w["largest_write"] <= expected["batch"]
                    or not w["largest_write"] <= w["live_at_write"] <= expected["live"]
                    or not w["writes"] <= w["sent"] <= w["largest_write"]*w["writes"]
                    or bool(w["writes"]) != bool(w["largest_write"])):
                raise ValueError("client exceeded its dynamic limits")
            if not final:
                expected = decide(policy,test.case.deadline,expected,w,elapsed)
            if w["next"] != expected:
                raise ValueError("client control decision mismatch")
            start = w["end_ns"]
    ws = [w for trace in traces for w in trace["windows"]]
    def total(rows,k):
        return sum(r[k] for r in rows)
    if (any(total(ws,k)!=total(phases,k) for k in ("offered","sent"))
            or total(ws,"good") != total(phases,"hits")+total(phases,"misses")
            or max(w["live_at_write"] for w in ws) != client["peak_live_per_stream"]
            or max(w["largest_write"] for w in ws) != client["largest_write_gets"]
            or not 0 <= client["request_writes"]-total(ws,"writes") <= client["partial_writes"]
            or total(ws,"queue_ns") > total(phases,"queue_ns")
            or not total(phases,"queue_expired") and total(ws,"queue_ns") != total(phases,"queue_ns")):
        raise ValueError("client trace totals disagree with verified cohorts")


def audit(folder):
    env = json.loads((folder/"environment.json").read_text())
    if (env["tests"] != definitions(env["suite"]) or env["connections"] != CONNS
            or env["sample_ms"]!=100 or env["miss_every"]!=20 or env["backends"]!=["uring"]
            or len(set(env["cpus"]))!=5 or env["repeats"]<1):
        raise ValueError("unexpected experimental settings")
    jobs = schedule(env["suite"],env["repeats"])
    with gzip.open(folder/"trials.jsonl.gz","rt") as f:
        for (test,policy,engine,rep), line in zip(jobs,f,strict=True):
            t = json.loads(line)
            if (t["engine"], t["rep"]) != (engine,rep):
                raise ValueError("bad trial order")
            validate(test,policy,t,env["seed"]+rep)
            check_trace(test,policy,t)
            yield t


def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("--suite",choices=SUITES,required=True)
    p.add_argument("--out",type=Path,required=True)
    p.add_argument("--cpus",type=int,nargs=5,default=[4,8,10,12,14])
    p.add_argument("--repeats",type=int,default=5)
    p.add_argument("--seed",type=int,default=1901)
    p.add_argument("--resume",action="store_true")
    opts=p.parse_args()
    if (opts.repeats<=0 or opts.seed<0 or len(set(opts.cpus))!=5
            or not set(opts.cpus)<=os.sched_getaffinity(0)):
        p.error("choose distinct available CPUs, positive repeats and nonnegative seed")
    opts.backends=("uring",)
    run_suite(opts,definitions(opts.suite),list(schedule(opts.suite,opts.repeats)),check_trace)


if __name__=="__main__":
    main()
