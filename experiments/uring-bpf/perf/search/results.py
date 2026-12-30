#!/usr/bin/env python3
"""Verify a complete search-only suite. Report counters and wall time from separate runs."""
import argparse
from collections import defaultdict
from functools import lru_cache
import gzip
import hashlib
import json
from pathlib import Path
import re
from statistics import median
import sys
from zipfile import ZipFile, ZIP_DEFLATED

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from analyze import require, write
from cores.replay import calibration, counts, metrics, oracle, probes

FLAGS = {"": 0, "file": 1, "buf": 2, "both": 3, "file-ring": 5}
PATHS = ("rust", "rust-file", "rust-buf", "rust-both", "tuned", "tuned-file", "tuned-buf",
         "tuned-both", "base", "base-file", "rust-file-ring", "tuned-file-ring",
         "base-file-ring", "drain", "words", "grouped", "single", "wave", "limit32")


def path(name):
    if name not in PATHS:
        raise ValueError(f"unknown lookup driver {name!r}")
    base, _, suffix = name.partition("-")
    return dict(variant=name, program="" if base == "rust" else name.removesuffix("-ring").replace("-", "_"),
                mode="rust" if base == "rust" else "group", flags=FLAGS[suffix])


@lru_cache(None)
def depth(tables, key):
    """Count pages from numeric page boundaries, independent of the two readers."""
    rows = 4096 // tables
    seen = 0
    visits = key % tables + 1 if key < 4096 else tables
    for t in range(visits):
        lo, hi, page = 0, (rows + 2 + 255) // 256, 0
        while lo < hi:
            seen += 1
            first = max(0, 256 * page - 2)
            last = min(rows, 256 * (page + 1) - 2) - 1
            if key < first * tables + t:
                hi = page
            elif key > last * tables + t:
                lo = page + 1
            else:
                break
            page = (lo + hi) // 2
    return seen, visits


@lru_cache(None)
def work(t, w, seed, n, miss, fixed):
    # A cache-hot wave issues one read per unfinished lookup. Its group
    # needs as many submissions as the longest dependent chain in the group.
    digest, hits = oracle(t, seed, n, miss, fixed)
    pages = tables = submissions = longest = events = 0
    chunks = {16: 0, 32: 0}
    for i in range(1, n + 1):
        seed ^= seed << 13 & 0xffffffffffffffff
        seed ^= seed >> 7
        seed ^= seed << 17 & 0xffffffffffffffff
        key = fixed if fixed is not None else (4096 if i % miss == 0 else seed & 4095)
        p, visited = depth(t, key)
        pages += p
        tables += visited
        reads = p + (key < 4096)
        events += 1 + reads  # One start plus each completion.
        longest = max(longest, reads)
        if i % w == 0:
            submissions += longest
            for limit in chunks:
                chunks[limit] += (events + limit - 1) // limit
            longest = events = 0
    return digest, hits, pages, tables, submissions, chunks


def check(row, suite, idx):
    c, v = row["config"], row["lookup"]
    t, w, n, s = c["tables"], c["width"], c["count"], c["scope"]
    k, m, seed, name = c["key"], c["miss"], c["seed"], c["variant"]
    require(path(name).items() <= c.items() and s in ("off", "task"), "bad driver")
    require(t in (1, 8) and w in (1, 2, 4, 8, 16) and n >= 4096 and n % w == 0
            and (k is None and m in (1, 20) or t == 1 and m == 0 and k in (0, 127, 16, 4, 1)),
            "bad workload")
    digest, hits, pages, visits, submissions, chunks = work(t, w, seed, n, m, k)
    require(v["cpu"] == 2 and v["storage"][0] == v["storage"][1], "cold I/O or CPU change")
    require(v["checksum"] == digest and v["verified"] == n and v["elapsed_ns"] > 0,
            "wrong workload or result")
    raw = v["stats"]
    require((raw["keys"], raw["pages"], raw["tables"], raw["submissions"]) ==
            (hits, pages, visits, submissions), "unexpected read schedule")
    if c["mode"] == "rust":
        require(raw["entries"] == submissions and raw["callbacks"] == v["jit"] == 0,
                "unexpected Rust ring activity")
    else:
        require(raw["entries"] == n // w and v["jit"] > 0, "missing JIT or extra enter")
        if name.partition("-")[0] in ("base", "words", "single"):
            expected = n + pages + hits
        elif name in ("drain", "grouped", "wave"):
            expected = n // w + submissions
        else:
            expected = chunks[32 if name == "limit32" else 16]
        require(raw["callbacks"] == expected, "unexpected callback count")
    require(raw["idle"] == 0, "unexpected idle wakeup")
    if s == "task":
        counters = counts(v["after"], v["before"])
    else:
        require(v["before"] is v["after"] is None, "unexpected PMU")
        counters = None
    return dict(suite=suite, trial=idx, tables=t, width=w, miss=m, key=k, probes=probes(k),
                variant=name, scope=s, seed=seed, count=n, hits=hits, jit=v["jit"],
                ns=v["elapsed_ns"] / n, **metrics(counters, n), entries=raw["entries"] / n,
                submissions=submissions / n, callbacks=raw["callbacks"] / n,
                pages=pages / n, keys=hits / n, tables_visited=visits / n)


def read_run(folder):
    meta = json.loads((folder / "meta.json").read_text())
    files = meta["files"]
    require(meta["args"][:2] == ["-accel", "kvm"] and set(meta["vcpus"]) == set(map(str, range(16)))
            and ["-nic", "none"] == meta["args"][-4:-2] and meta["fs"] == "UKV_FS type=0xef53"
            and "online=0-15" in meta["boot"], "unexpected guest")
    require("/init" in files and "/uring-kv" not in files and "/redis-server" not in files
            and all(re.fullmatch("[a-f0-9]{64}", v) for v in files.values()), "bad guest image")
    data = (folder / "plan.json").read_bytes()
    require(hashlib.sha256(data).hexdigest() == files["/ukv-plan.json"], "plan hash")
    plan = json.loads(data)
    require(plan and len(plan) == len(list(folder.glob("trial-*.json.gz"))), "incomplete run")
    require({f'/{c["program"]}.bpf.o' for c in plan if c["program"]} ==
            {n for n in files if n.endswith(".bpf.o")}, "unexpected BPF programs")
    drivers = {p["variant"] for p in plan}
    scopes = {p["scope"] for p in plan}
    rows, control, paired = [], None, defaultdict(set)
    for i, c in enumerate(plan):
        f = folder / f"trial-{i:03d}.json.gz"
        with gzip.open(f) as stream:
            d = json.load(stream)
        require(c == d["config"], f"plan mismatch {f}")
        if i == 0 and "task" in scopes:
            control = calibration(folder.name, d["pmu_control"])
        try:
            rows.append(check(d, folder.name, i))
        except Exception as e:
            raise ValueError(f"{f}: {e}") from e
        matches = paired[tuple(c[x] for x in ("seed", "tables", "width", "count", "miss", "key"))]
        pair = (c["variant"], c["scope"])
        require(pair not in matches, "duplicate observation")
        matches.add(pair)
    require(all(len(x) == len(scopes) * len(drivers) for x in paired.values()), "missing pair")
    return rows, control


GROUP = ("suite", "tables", "width", "miss", "key", "probes", "count")
MEASURES = ("ns", "cycles", "instructions", "ipc", "l2_data", "l2_inst", "l2_misses")
SCHEDULE = ("entries", "submissions", "callbacks", "pages", "keys", "tables_visited", "jit")


def summarize(rows):
    groups = defaultdict(lambda: defaultdict(dict))
    for row in rows:
        key = tuple(row[k] for k in GROUP)
        target = groups[key][row["variant"]].setdefault(row["seed"], {})
        for field in MEASURES + SCHEDULE:
            if row["scope"] == ("off" if field == "ns" else "task") or field in SCHEDULE:
                target[field] = row[field]
    summary, comparisons = [], []
    for group, paths in groups.items():
        for name, seeds in paths.items():
            head = dict(zip(GROUP, group), variant=name, repeats=len(seeds))
            def avg(k):
                return median(r[k] for r in seeds.values()) if k in next(iter(seeds.values())) else None
            summary.append(dict(head, **{k: avg(k) for k in MEASURES + SCHEDULE}))
            for ref, baseline in paths.items():
                if ref == name:
                    continue
                for field in (*MEASURES, "entries"):
                    if any(field not in row or not baseline[i][field] for i, row in seeds.items()):
                        continue
                    values = [100 * (row[field] / baseline[i][field] - 1) for i, row in seeds.items()]
                    comparisons.append(dict(head, baseline=ref, metric=field, median_pct=median(values),
                                            min_pct=min(values), max_pct=max(values),
                                            lower=sum(v < 0 for v in values)))
    return summary, comparisons


def save(out, runs, archive=False):
    rows, controls = [], []
    require(len(set(f.name for f in runs)) == len(runs), "duplicate suite")
    image, binaries = None, {}
    for run in runs:
        meta = json.loads((run / "meta.json").read_text())
        environment = [meta[k] for k in ("cpu", "host", "kernel_sha256", "args", "boot", "fs")]
        require(image is None or image == environment, "mixed machines or guest kernels")
        image = environment
        for name, digest in meta["files"].items():
            if name == "/init" or name.endswith(".bpf.o"):
                require(binaries.setdefault(name, digest) == digest, f"changed binary {name}")
        part, control = read_run(run)
        rows.extend(part)
        if control:
            controls.append(control)
    summary, changes = summarize(rows)
    out.mkdir(parents=True, exist_ok=True)
    for name, group in [("trials", rows), ("summary", summary), ("paired", changes),
                        ("calibration", controls)]:
        if group:
            write(out / f"{name}.csv", group)
    if archive:
        with ZipFile(out / "measurements.zip", "w", ZIP_DEFLATED) as z:
            for run in runs:
                for f in sorted([run / "plan.json", run / "meta.json", *run.glob("trial-*.json.gz")]):
                    z.write(f, f"{run.name}/{f.name}")
    print(f'Checked {len(rows):,} trials, {sum(r["count"] for r in rows):,} lookups, '
          f'{len(controls)} PMU controls. Wrote {out}')
    return summary


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("out", type=Path)
    parser.add_argument("runs", nargs="+", type=Path)
    parser.add_argument("--archive", action="store_true")
    args = parser.parse_args()
    save(args.out, args.runs, args.archive)


if __name__ == "__main__":
    main()
