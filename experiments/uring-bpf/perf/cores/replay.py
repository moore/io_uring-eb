#!/usr/bin/env python3
"""Validate raw fixed-work and TCP observations, preserving separate denominators."""
import argparse
from collections import defaultdict
from functools import lru_cache
import gzip
import json
from pathlib import Path
from statistics import median
import sys
from zipfile import ZipFile, ZIP_DEFLATED

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from analyze import load, report, require, write

EVENTS = ("instructions", "cycles", "l2_data", "l2_inst")
MASK = (1 << 64) - 1


def counts(after, before=None):
    require(set(after) == set(EVENTS) and (before is None or set(before) == set(EVENTS)),
            "incomplete perf events")
    values = {}
    for name in EVENTS:
        delta = {k: after[name][k] - (before[name][k] if before else 0)
                 for k in ("enabled", "running", "count")}
        require(delta["enabled"] == delta["running"] > 0, f"multiplexed {name}")
        values[name] = delta["count"]
        require(values[name] >= 0, f"regressed {name}")
    require(values["cycles"] and values["instructions"], "inactive PMU")
    return values


def calibration(name, c):
    loop = counts(c["loop_after"], c["loop_before"])
    ratio = loop["instructions"] / c["expected"]
    require(.985 < ratio < 1.015, "instruction counter control")
    def chase(key):
        v = c[key]
        return counts(v["after"], v["before"])["l2_data"] / v["loads"]
    small, large = chase("small"), chase("large")
    require(small < .05 and .8 < large < 1.3, "L2 counter control")
    return dict(suite=name, instructions=loop["instructions"], expected=c["expected"],
                small_misses_per_load=small, large_misses_per_load=large)


def probes(key):
    if key is None:
        return None
    if key in (0, 253):
        return 1 if key == 0 else 2
    lo, hi, steps = 1, 253, 2
    while lo < hi:
        mid = (lo+hi)//2
        steps += 1
        if key == mid:
            return steps
        if key < mid:
            hi = mid
        else:
            lo = mid + 1
    raise ValueError("key outside first page")


@lru_cache(None)
def oracle(t, seed, n, miss, fixed):
    # Independent reproduction of the fixture's key/value positions.
    rows = 4096//t
    data = ((rows * 16 + 32 + 4095)//4096)*4096
    stride = ((data + rows*4112 + 4095)//4096)*4096
    digest = hits = 0
    for i in range(1, n+1):
        seed ^= (seed << 13) & MASK
        seed ^= seed >> 7
        seed ^= (seed << 17) & MASK
        key = fixed if fixed is not None else (4096 if i % miss == 0 else seed & 4095)
        value = 0
        if key < 4096:
            value = 4096 + key%t*stride + data + (key//t)*4112 + 16
            hits += 1
        digest = ((digest << 7) ^ (digest >> 57) ^ key*0x9e3779b97f4a7c15 ^ value) & MASK
    return digest, hits


def metrics(perf, n):
    v = {k: perf[k]/n if perf else None for k in EVENTS}
    v["l2_misses"] = v["l2_data"] + v["l2_inst"] if perf else None
    v["ipc"] = perf["instructions"]/perf["cycles"] if perf else None
    return v


def lookup(suite, i, d, matched):
    c, v = d["config"], d["lookup"]
    s = v["stats"]
    scope, t, w, m, n = (c[k] for k in ("scope", "tables", "width", "mode", "count"))
    key = c.get("key")
    require(t in (1, 8) and w in (1, 2, 4, 8, 16) and n >= 4096 and n % w == 0
            and v["elapsed_ns"] > 0 and c["miss"] in ((0,) if key is not None else (1, 20)),
            "bad lookup plan")
    digest, hits = oracle(t, c["seed"], n, c["miss"], key)
    require(v["checksum"] == digest and v["verified"] == s["searches"] == n, "work mismatch")
    require(v["cpu"] == 2 and v["storage"][0] == v["storage"][1], "bad CPU or storage reads")
    require(s["file_reads"] == s["tombstones"] == 0 and s["key_reads"] == hits, "value or key reads")
    require(n <= s["tables_visited"] <= n*t and s["tables_visited"] <= s["index_pages"]
            <= 14*s["tables_visited"], "invalid search visits")
    reads = hits + s["index_pages"]
    if key is not None:
        require(t == 1 and n == hits == s["index_pages"], "changed probe I/O")
    bpf = m in ("group", "checkpoint")
    if bpf:
        require(s["bpf_jit_bytes"] > 0 and s["bpf_enters"] * w == n
                and s["bpf_enters"] <= s["bpf_submits"] <= reads, "inactive JIT or batch")
        require(s["file_sqes"] == s["file_cqes"] == s["file_enters"] == 0, "extra ring")
    else:
        require(m in ("cursor", "rust") and s["file_sqes"] == s["file_cqes"] == reads
                and s["file_bytes"] == 4096*s["index_pages"] + 264*hits, "lookup I/O accounting")
        require(not any(s[k] for k in ("bpf_enters", "bpf_jit_bytes", "bpf_submits")), "unexpected JIT")
    waves = s["file_enters"] + s["bpf_submits"]
    sig = (t, w, c["seed"], n, c["miss"], key)
    work = (digest, s["tables_visited"], s["index_pages"], hits, waves)
    require(matched.setdefault(sig, work) == work, "different keys, reads or submission groups")
    require(scope in ("off", "cpu", "task") and bool(v["after"]) == bool(v["before"]) == (scope != "off"),
            "wrong PMU scope")
    perf = counts(v["after"], v["before"]) if v["after"] else None
    return dict(suite=suite, trial=i, scope=scope, tables=t, width=w, key=key, comparisons=probes(key),
                miss_every=c["miss"], seed=c["seed"], mode=m, steps=c.get("steps", 1) if bpf else None,
                verified=n, jit_bytes=s["bpf_jit_bytes"], **metrics(perf, n),
                ns=v["elapsed_ns"]/n, pages=s["index_pages"]/n, key_reads=hits/n,
                submit_groups=waves/n, entries=(s["file_enters"]+s["bpf_enters"])/n)


def aggregate(rows, dimensions, columns):
    groups = defaultdict(list)
    for r in rows:
        groups[tuple(r[k] for k in dimensions)].append(r)
    for keys, group in groups.items():
        require(len(set(r["seed"] for r in group)) == len(group), "duplicate repeat")
        stats = {k:median(r[k] for r in group) if group[0][k] is not None else None for k in columns}
        yield dict(zip(dimensions, keys), repeats=len(group), **stats)


def replay(out, runs):
    out.mkdir(exist_ok=True, parents=True)
    tcp, micro, checks, extra = [], [], [], []
    matched, programs = {}, {}
    require(len({r.name for r in runs}) == len(runs), "duplicate suites")
    for folder in runs:
        meta = json.loads((folder/"meta.json").read_text())
        cases = json.loads((folder/"plan.json").read_text())
        require(meta["fs"] == "UKV_FS type=0xef53" and "ticks=100" in meta["boot"]
                and len(meta["vcpus"]) == 16 and meta["uid"] != 0, "wrong guest")
        require(len(list(folder.glob("trial-*.json.gz"))) == len(cases) > 0, "incomplete sweep")
        work = "scope" in cases[0]
        if not work:
            baseline = list(load(folder))
            tcp.extend(baseline)
        needs_pmu = work or any(c["name"].startswith("pmu-") for c in cases)
        for i, c in enumerate(cases):
            with gzip.open(folder/f"trial-{i:03d}.json.gz") as stream:
                d = json.load(stream)
            require(c == d["config"], "plan mismatch")
            if i == 0 and needs_pmu:
                checks.append(calibration(folder.name, d["pmu_control"]))
            if c["mode"] in ("group", "checkpoint"):
                digest = meta["files"][f'/{c["mode"]}.bpf.o']
                program = (c.get("steps", 1), c.get("unroll"))
                require(programs.setdefault(program, digest) == digest, "inconsistent BPF object")
            if work:
                micro.append(lookup(folder.name, i, d, matched))
            else:
                b, server = baseline[i], d["server"]
                engines = server.get("queries", [{"idle":server["query_idle"],"stats":server["stats"]}])
                n = b["full_completed"]
                scope = "cpu" if c["name"].startswith("pmu-cpu-") else (
                    "task" if c["name"].startswith("pmu-") else "off")
                require(("pmu" in d) == (scope != "off"), "missing TCP perf events")
                extra.append(dict(suite=folder.name, trial=i, case=c["name"], mode=c["mode"],
                                  seed=c["seed"], scope=scope, query_threads=len(engines),
                                  polls_per_get=sum(q["idle"]["polls"] for q in engines)/n,
                                  parks_per_get=sum(q["idle"]["parks"] for q in engines)/n,
                                  **metrics(counts(d["pmu"]) if "pmu" in d else None, n)))
    if tcp:
        report(out/"tcp", tcp)
        write(out/"tcp/counters.csv", extra)
    if checks:
        write(out/"controls.csv", checks)
    if micro:
        require(len(programs) == len(set(programs.values())), "step variants used identical programs")
        groups = defaultdict(set)
        for r in micro:
            groups[tuple(r[k] for k in ("suite", "scope", "tables", "width", "miss_every", "key", "seed"))].add(r["mode"])
        paired = {r["suite"] for r in micro if r["mode"] == "checkpoint"}
        for key, modes in groups.items():
            control = "checkpoint" if key[0] in paired else "cursor"
            require(modes == {"rust", control, "group"}, "missing comparison")
        dims = ["suite", "scope", "tables", "width", "miss_every", "key", "comparisons", "mode", "steps"]
        measures = [*EVENTS, "l2_misses", "ipc", "ns", "pages", "key_reads", "submit_groups", "entries", "jit_bytes"]
        write(out/"trials.csv", micro)
        write(out/"summary.csv", list(aggregate(micro, dims, measures)))
        print(f'{len(micro)} fixed-work trials, {sum(r["verified"] for r in micro):,} verified lookups')
    return micro


if __name__ == "__main__":
    cli = argparse.ArgumentParser()
    cli.add_argument("--archive", action="store_true")
    cli.add_argument("out", type=Path)
    cli.add_argument("runs", nargs="+", type=Path)
    args = cli.parse_args()
    ordered = sorted(args.runs, key=lambda x: x.name)
    replay(args.out, ordered)
    if args.archive:
        with ZipFile(args.out/"measurements.zip", "w", compression=ZIP_DEFLATED) as z:
            for src in ordered:
                for p in [src/"meta.json", src/"plan.json", *sorted(src.glob("trial-*.json.gz"))]:
                    z.write(p, f"{src.name}/{p.name}")
