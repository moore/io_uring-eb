"""Compare one release binary's hash and sorted-run GETs on matched numeric fixtures."""
import argparse
import gzip
import json
import os
import random
import subprocess
from pathlib import Path
from tempfile import TemporaryDirectory

import tune
import tune_report

TABLES = (0, 1, 2, 4, 8)  # zero denotes the resident hash index
RATES = {8: 700_000, 128: 700_000, 1024: 300_000, 4000: 700_000}


def schedule(args, cores, digest):
    """Keep each matched group together. Reverse the order on alternating seeds."""
    queries = getattr(args, "queries", 1)
    for rep in range(args.pairs):
        rng = random.Random(args.seed + rep // 2)
        groups = []
        for records in args.records:
            for streams in args.connections:
                modes = list(args.cache)
                if streams == 128 and "warm" in modes:
                    modes.append("miss")
                for mode in modes:
                    rate = 1_000_000 if mode == "miss" else RATES[streams]
                    evict = mode == "evicted"
                    case = [streams, 0, args.generators, 4096, 1 if mode == "miss" else 20,
                            700, [rate] if evict else [rate, rate]]
                    cpus = tune.mapped_placement(cores, case, args.cpu_map, queries=queries)
                    tune.check(len(cpus[1]) == args.generators <= streams,
                               "need one free logical CPU and one stream per generator")
                    common = dict(name=f"{mode}-{records}-{streams}c", case=case, records=records,
                                  options=["--queries", str(queries)] if queries > 1 else [],
                                  cpus=cpus, cpu_map=args.cpu_map, ms=args.ms,
                                  client_sha=digest, server_sha=digest, kernel=os.uname().release,
                                  seed=args.seed + rep, cache="evicted" if evict else "warm")
                    group = [dict(common, variant=f"lsm{n}" if n else "hash", lsm_tables=n)
                             for n in TABLES]
                    rng.shuffle(group)
                    groups.append(group)
        rng.shuffle(groups)
        jobs = [cfg for group in groups for cfg in group]
        yield from (reversed(jobs) if rep % 2 else jobs)


def fixture(binary, cfg, work):
    records, tables = cfg["records"], cfg["lsm_tables"]
    path = work / f"fixture-{records}-{tables}"
    if not path.exists():
        cmd = [binary, "lsm-build" if tables else "build", path, "--records", str(records),
               "--bytes", str(cfg["case"][3])]
        if tables:
            cmd.extend(["--tables", str(tables)])
        subprocess.run(cmd, check=True)
    # Equalize cache state before measuring startup, including after an eviction
    # trial. The benchmark requests eviction after the server announces readiness.
    for file in ([path] if tables else [path / "records.bin", path / "index.bin"]):
        with file.open("rb") as f:
            while f.read(1024 * 1024):
                pass
    return path


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--binary", type=Path, required=True)
    p.add_argument("--out", type=Path, required=True)
    p.add_argument("--table-policy", choices=["warm", "mlock", "cold"],
                   help="Required for current servers. Omit for the archived split-read control.")
    tune.cpu_arguments(p)
    p.add_argument("--generators", type=int, default=6)
    p.add_argument("--pairs", type=int, default=5)
    p.add_argument("--ms", type=int, default=1000)
    p.add_argument("--seed", type=int, default=88001)
    p.add_argument("--records", type=int, nargs="+", default=[4096, 65536])
    p.add_argument("--connections", type=int, choices=RATES, nargs="+", default=list(RATES))
    p.add_argument("--cache", choices=["warm", "evicted"], nargs="+")
    args = p.parse_args()
    args.cpu_map, args.queries = tune.manual_map(p, args, required=True)
    if args.cache is None:
        args.cache = ["warm"] if args.table_policy == "mlock" else ["warm", "evicted"]
    if args.table_policy == "mlock" and "evicted" in args.cache:
        p.error("an mlock table cannot have an evicted start")
    tune.check(args.pairs > 0 and args.ms >= 400 and args.ms % 100 == 0 and
               args.generators > 0 and 0 < min(args.records) <= max(args.records) < 2**20,
               "invalid experiment dimensions")
    binary = args.binary.resolve()
    digest = tune.signature(binary)
    cores = tune.topology()
    jobs = list(schedule(args, cores, digest))
    if tune.accepts_table_policy(binary):
        if not args.table_policy:
            p.error("choose --table-policy warm, mlock or cold for this server")
        for cfg in jobs:
            if cfg["lsm_tables"]:
                cfg["table_policy"] = args.table_policy
                # Exercise the server defaults. Record the expected index settings
                # explicitly so saved trials remain unambiguous across versions.
                if args.table_policy in ("warm", "mlock"):
                    cfg.update(lsm_index="locked", lsm_fences=True)
    else:
        if args.table_policy:
            p.error("the selected binary predates --table-policy")
        common = list(tune.buffered_record_args(binary))
        if common:
            for cfg in jobs:
                cfg["common"] = common
    args.out.mkdir(parents=True, exist_ok=True)
    host = args.out / "machine.json"
    info = tune.machine(cores)
    if host.exists():
        tune.check(json.loads(host.read_text()) == info, "changed machine")
    else:
        host.write_text(json.dumps(info, indent=2) + "\n")
    with TemporaryDirectory(dir=args.out, prefix="fixtures-") as work:
        for i, cfg in enumerate(jobs, 1):
            name = f"{cfg['name']}-{cfg['seed']}-{cfg['variant']}"
            path = args.out / f"{name}.json.gz"
            if path.exists():
                with gzip.open(path, "rt") as f:
                    previous = json.load(f)
                tune.check(previous["config"] == cfg, f"changed trial {name}")
                tune.validate(previous)
                continue
            data = tune.trial(cfg, binary, binary, fixture(binary, cfg, Path(work)))
            tmp = path.with_suffix(".tmp")
            with gzip.open(tmp, "wt") as f:
                json.dump(data, f, separators=(",", ":"))
            tmp.replace(path)
            r = tune.summarize(data)
            print(f"{i}/{len(jobs)} {name}: {r['timely']:.0f}/s  p99 {r['p99_us']} us  "
                  f"timeouts {r['timeout_pct']:.2f}%  read {r['runtime_read_bytes']/2**20:.1f} MiB",
                  flush=True)
    rows = tune_report.load(args.out)
    tune_report.export(args.out / "paired.csv", list(tune_report.report(rows, "hash")))
    tune_report.export(args.out / "medians.csv", list(tune_report.medians(rows)))


if __name__ == "__main__":
    main()
