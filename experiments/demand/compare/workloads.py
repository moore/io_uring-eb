#!/usr/bin/env python3
"""Reconcile and summarize the native replay and the same-guest workload controls."""
import argparse
import csv
import gzip
import json
import lzma
from pathlib import Path
from statistics import median

from analyze import raw, write
from check import check_server, cpu_usage
from run import HERE, workloads


def collect(guest, native):
    results = raw(guest)
    meta = next(results)
    files = sorted(native.glob("trial-*.json.gz"))
    return dict(machine=meta, guest=list(results),
                native=[json.loads(gzip.decompress(p.read_bytes())) for p in files])


def verify(data):
    meta = data["machine"]
    assert meta["args"][:2] == ["-accel", "kvm"]
    assert len(data["native"]) == 5
    cases = []
    with (HERE.parent / "summary.csv").open() as f:
        previous = {(r["demand"], int(r["arrival_seed"])): r for r in csv.DictReader(f)
                    if r["load"] == "200000"}
    for cfg, d in zip(workloads(), data["guest"], strict=True):
        assert cfg == d["config"]
        c, warm, p = d["rows"]
        cpu_usage(d)
        if cfg["name"] in ("original", "paced"):
            assert c["timing"] == "submission_to_reply"
        else:
            assert c["timing"] == "scheduled_arrival_to_reply"
            old = previous[cfg["name"], cfg["seed"]]
            assert c["schedule_id"] == old["schedule_id"] and p["offered"] == int(old["offered"])
        cases.append(("KVM", d, c, warm, p))
    for i, d in enumerate(data["native"]):
        cfg = d["config"]
        assert cfg["name"] == "locked+fences" and cfg["seed"] == 59100 + i
        assert cfg["client_sha"] == meta["files"]["/original"]
        assert cfg["bin_sha"] == meta["files"]["/uring-kv"]
        assert d["memory"]["VmLck"] == d["memory"]["IndexRss"] == 1056 * 1024
        assert d["runtime_read_bytes"] == 0
        cases.append(("native", d, d["client"], *d["phases"]))

    for env, d, c, warm, p in cases:
        cfg = d["config"]
        name = cfg["name"] if env == "KVM" else "original"
        assert c["virtual_clients"] == 128 and c["deadline_us"] == 2000
        assert c["largest_write_gets"] == 1 and c["peak_live_per_stream"] <= 16
        assert p["ms"] == warm["ms"] == 2000
        assert p["load"] == warm["load"] == cfg.get("rate", 700000)
        sent = warm["sent"] + p["sent"]
        assert sent == sum(c["sent_per_stream"]) == c["verified_hits"] + c["verified_misses"] + c["unanswered"]
        check_server(dict(d, config=dict(mode="rust", name=name)), c, sent)
        assert d["hello"]["index"]["fence_bytes"] == 6976
        assert p["hits"] + p["misses"] + p["unanswered"] + p["late"] == p["sent"]
        assert p["goodput"] * 2 == p["hits"] + p["misses"]
        yield dict(environment=env, client="original" if name == "original" else "current",
                   workload="paced" if name == "original" else name, rate=p["load"], seed=cfg["seed"],
                   schedule_id=c.get("schedule_id"), offered_rate=p.get("offered_rate"),
                   send_rate=p["send_rate"], goodput=p["goodput"], answer_p99_us=p["answer_p99_us"],
                   timely_sent_pct=100 * (p["hits"] + p["misses"]) / p["sent"],
                   index_pages_per_get=d["server"]["stats"]["index_pages"] / d["server"]["stats"]["completed"])


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("source", type=Path, help="Saved .xz file or KVM workload control run directory")
    p.add_argument("out", type=Path, help="New output directory")
    p.add_argument("--native", type=Path, help="Native replay directory when reading a KVM run")
    args = p.parse_args()
    if not __debug__ or args.source.is_dir() != bool(args.native):
        p.error("Enable assertions and supply --native only with a raw KVM run")
    if args.native:
        data = collect(args.source, args.native)
    else:
        with lzma.open(args.source) as f:
            data = json.load(f)
    rows = list(verify(data))
    args.out.mkdir(parents=True)
    write(args.out / "workloads.csv", rows)
    if args.native:
        with lzma.open(args.out / "workloads.json.xz", "wt") as f:
            json.dump(data, f, separators=(",", ":"), allow_nan=False)
    group = ("environment", "client", "workload", "rate")
    for key in sorted(set(tuple(r[k] for k in group) for r in rows)):
        runs = [r for r in rows if tuple(r[k] for k in group) == key]
        assert len(runs) == 5
        print(*key, median(r["goodput"] for r in runs), median(r["answer_p99_us"] for r in runs))


if __name__ == "__main__":
    main()
