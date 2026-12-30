#!/usr/bin/env python3
"""Validate the TCP and lookup runs, match by workload and seed, then build the offline report."""
import argparse
from collections import defaultdict
from itertools import permutations
import gzip
import json
from pathlib import Path
from statistics import median
import sys
from zipfile import ZIP_DEFLATED, ZipFile

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from analyze import load, report, require, write
from kvm import matrix
from cores.replay import replay as replay_lookups
from cores.run import matrix as lookup_matrix
from charts import render

MODES = ("rust", "checkpoint", "group")


def environment(folder):
    meta = json.loads((folder / "meta.json").read_text())
    require(meta["fs"] == "UKV_FS type=0xef53" and meta["uid"] > 0 and "kvm" in meta["args"],
            "expected a non-root KVM launch with ext4")
    require(meta["siblings"] == [f"{i & ~1}-{i | 1}" for i in range(16)], "wrong host topology")
    require(meta["files"]["/group.bpf.o"] != meta["files"]["/checkpoint.bpf.o"], "same objects")
    identity = {k: meta[k] for k in ("kernel_sha256", "host", "cpu", "qemu", "boot", "args")}
    identity["files"] = {k: v for k, v in meta["files"].items() if k not in ("/ukv-plan.json", "/empty.ext4")}
    return identity


def checked(folder, suite):
    identity = environment(folder)
    plan = json.loads((folder / "plan.json").read_text())
    require(plan == matrix(suite, 6, 1200), "unexpected workloads or run order")
    jit = defaultdict(set)
    rows = list(load(folder))
    for row in rows:
        with gzip.open(folder / f'trial-{row["trial"]:03d}.json.gz') as f:
            raw = json.load(f)
        require("pmu" not in raw and "async_work" not in raw, "instrumented trial")
        jit[row["mode"]].add(row["jit_bytes"])
        phase = [r for r in raw["rows"] if r["kind"] == "phase"][-1]
        require(0 <= phase["paced_gets"] <= phase["sent"] and phase["pacing_ns"] >= 0 and
                0 < phase["wire_answer_p99_us"] <= phase["answer_p99_us"], "pacing or p99")
        row.update(paced_pct=100 * phase["paced_gets"] / phase["sent"],
                   pacing_us_per_send=phase["pacing_ns"] / phase["sent"] / 1000,
                   window_wait_pct=phase["window_wait_pct"])
    require(jit["rust"] == {0} and len(jit["group"]) == len(jit["checkpoint"]) == 1
            and jit["group"] != jit["checkpoint"], "failed to distinguish the JITs")
    identity["jit"] = jit
    return rows, identity


def fixed(out, tcp, width, probes):
    previous = None
    for folder, vary_keys in ((width, False), (probes, True)):
        guest = environment(folder)
        require(previous is None or previous == guest, "different fixed-work guests")
        previous = guest
        require(all(guest[k] == tcp[k] for k in guest if k != "files"), "different KVM setup")
        for name in ("/checkpoint.bpf.o", "/group.bpf.o"):
            require(guest["files"][name] == tcp["files"][name], "changed search between TCP and perf")
        scopes = ["task"] if vary_keys else ["task", "off"]
        widths = [16] if vary_keys else [1, 2, 4, 8, 16]
        plan = list(lookup_matrix(scopes, widths, 6, 40960, [20], probes=vary_keys, compare=True))
        for c in plan:
            c["steps"] = 1
            if c["mode"] == "group":
                c.update(steps=10, unroll="default")
        require(plan == json.loads((folder / "plan.json").read_text()), "different lookup workload")
    rows = replay_lookups(out, [width, probes])
    require(all(r["jit_bytes"] in tcp["jit"][r["mode"]] for r in rows), "different JIT in the lookup run")
    return rows


def compare(rows):
    cases = defaultdict(lambda: defaultdict(dict))
    for row in rows:
        triplet = cases[row["case"]][row["seed"]]
        require(row["mode"] not in triplet, "duplicate backend")
        triplet[row["mode"]] = row
    for name, seeds in cases.items():
        require(len(seeds) == 6 and {tuple(x) for x in seeds.values()} == set(permutations(MODES)),
                f"{name} lacks a full set of ordered triples")
        for baseline in ("checkpoint", "rust"):
            pairs = [(g["group"], g[baseline]) for g in seeds.values()]
            def change(col):
                return [100 * (a[col] / b[col] - 1) for a, b in pairs]
            rates = change("timely_s")
            yield dict(case=name, baseline=baseline, n=len(pairs),
                       paired_pct=median(rates), min_pct=min(rates), max_pct=max(rates),
                       faster=sum(v > 0 for v in rates), same=sum(v == 0 for v in rates),
                       p99_pct=median(change("answer_p99_us")), wire_pct=median(change("wire_p99_us")),
                       query_cpu_pct=median(change("query_cpu_us")),
                       late_pp=median(a["late_pct"] - b["late_pct"] for a, b in pairs),
                       unanswered_pp=median(a["silent_pct"] - b["silent_pct"] for a, b in pairs))


def replay(out, main, control, width, probes, archive=False):
    runs = (main, control, width, probes)
    require(len({p.name for p in runs}) == len(runs), "duplicate run names")
    primary, first = checked(main, "unroll")
    controls, second = checked(control, "unroll-control")
    require(first == second, "different machines, kernels or builds")
    rows = primary + controls
    pairs = list(compare(rows))
    lookups = fixed(out / "lookup", first, width, probes)
    report(out, rows)
    write(out / "paired.csv", pairs)
    (out / "index.html").write_text(render(rows, pairs, lookups))
    if archive:
        with ZipFile(out / "measurements.zip", "w", compression=ZIP_DEFLATED) as z:
            for folder in runs:
                for f in (folder / "meta.json", folder / "plan.json", *sorted(folder.glob("trial-*.json.gz"))):
                    z.write(f, f"{folder.name}/{f.name}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--archive", action="store_true")
    parser.add_argument("out", type=Path)
    parser.add_argument("main", type=Path)
    parser.add_argument("control", type=Path)
    parser.add_argument("width", type=Path)
    parser.add_argument("probes", type=Path)
    args = parser.parse_args()
    replay(args.out, args.main, args.control, args.width, args.probes, args.archive)
