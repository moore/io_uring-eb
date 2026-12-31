"""Compare the warm default against the same locked indexes without a directory."""
import argparse
import csv
import gzip
import json
import os
import tempfile
from pathlib import Path

import measure
from measure import native


def plan():
    # Keep the original load order for each seed. Balance which arm goes first.
    for cfg in measure.plan():
        if cfg["name"] == "hybrid" and cfg["seed"] < 60108 and cfg["rate"] in (20000, 200000, 700000):
            other = dict(cfg, name="hybrid-no-fences")
            yield from ((cfg, other) if cfg["seed"] % 2 == 0 else (other, cfg))


def run(out):
    out.mkdir()
    os.sched_setaffinity(0, {1})
    with tempfile.TemporaryDirectory(dir=out) as tmp:
        db = Path(tmp)/"private.lsm"
        native.fixture(db, measure.BIN)
        meta = dict(machine=native.machine(db, measure.BIN), plan=list(plan()))
        (out/"meta.json").write_text(json.dumps(meta, indent=2)+"\n")
        for n, cfg in enumerate(meta["plan"]):
            d = measure.rust_trial(cfg, db)
            if n % 2 == 0:
                expected = native.schedule_of(d)
            measure.validate(d, cfg, expected)
            with gzip.open(out/f"trial-{n:04d}.gz", "wt", compresslevel=2) as f:
                json.dump(d, f, separators=(",", ":"), allow_nan=False)
            print(n+1, cfg["rate"], cfg["seed"], cfg["name"], d["rows"][2]["goodput"], flush=True)


def rows(source):
    trials = native.read(source)
    meta = next(trials)
    assert meta["machine"]["fixture"] == json.loads((measure.HERE/"machine.json").read_text())["fixture"]
    assert meta["plan"] == list(plan())
    for n, (cfg, d) in enumerate(zip(meta["plan"], trials, strict=True)):
        if n % 2 == 0:
            expected = native.schedule_of(d)
        cpu = measure.validate(d, cfg, expected)
        client, _, phase, _ = d["rows"]
        stats = d["server"]["stats"]
        yield dict(order=n+1, load=cfg["rate"], seed=cfg["seed"], schedule_id=client["schedule_id"],
                   fences=cfg["name"] == "hybrid", offered=phase["offered"], sent=phase["sent"],
                   timely_gets_s=phase["goodput"], answer_p99_us=phase["answer_p99_us"],
                   run_index_pages=stats["index_pages"], run_completed=stats["completed"],
                   run_record_reads=stats["record_reads"], run_file_sqes=stats["file_sqes"],
                   query_cpu_pct=round(cpu["cpu_query_or_main_pct"], 2))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("source", type=Path, help="Saved trials or a new directory for a fresh run")
    parser.add_argument("csv", type=Path, help="New CSV path for verified trial counters")
    args = parser.parse_args()
    if not __debug__ or args.csv.exists():
        parser.error("enable assertions and use a fresh CSV path")
    if not args.source.exists():
        run(args.source)
    data = list(rows(args.source))
    with args.csv.open("x") as f:
        writer = csv.DictWriter(f, fieldnames=data[0], lineterminator="\n")
        writer.writeheader()
        writer.writerows(data)
