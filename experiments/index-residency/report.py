"""Check every scheduled TCP trial and regenerate per-trial and median tables."""
import argparse
import csv
from collections import defaultdict
import gzip
import json
import math
from pathlib import Path
from statistics import median, mean
from zipfile import ZipFile

import bench
import pairs
import verify_flash

HERE = Path(__file__).parent.resolve()
KEY = ["suite", "records", "streams", "rate", "pattern", "variant"]
METRICS = ["sent_s","timely_s","p50_us","p99_us","p999_us","wire_p99_us","late_pct","silent_pct",
           "local_rejected_s","rx_cpu","query_cpu","writer_cpu","writer0_cpu","writer1_cpu",
           "writer2_cpu","service_cpus","client_cpus","q_major",
           "q_minor","read_bytes","locked_kib","directory_bytes","eligible_limit","rss_kib",
           "index_rss_kib","tables","pages","mapped",
           "per_get_sqes","per_get_enters","per_get_promotions","per_get_replacements","per_get_joins",
           "per_get_busy","per_get_frequency","per_get_advice","rx_polls","query_polls","writer_polls",
           "peak_eligible","first_100ms_s",
           "first_100ms_p99"]


def write(path, rows):
    def compact(v):
        return round(v, 5) if isinstance(v, float) else v
    if rows:
        with path.open("w", newline="") as stream:
            out = csv.DictWriter(stream, fieldnames=list(rows[0]), lineterminator="\n")
            out.writeheader()
            for r in rows:
                out.writerow({k:compact(v) for k,v in r.items()})


def trials(suite, read):
    plan = json.loads(read("plan.json"))
    assert len(plan) == len({tuple(map(str,job)) for job in plan})
    for i, case in enumerate(plan):
        d = json.loads(gzip.decompress(read(f"trial-{i:04d}.json.gz")))
        if "timing" in d:
            assert [d["mode"], d["state"], d["seed"]] == case[:3]
            pairs.verify(d)
        else:
            c = d["config"]
            assert [c["name"], c["records"], c["case"][0], c["seed"], c["ms"], c["case"][-1]] == [
                *case[:5], [case[5]] * 2]
            assert c.get("pattern","uniform") == (case[6] if len(case) > 6 else "uniform")
            bench.verify(d)
        yield d


def warm_row(suite, d):
    cfg, ph = d["config"], d["phases"][1]
    srv = d["server"]
    start, end = d["cpu"]
    dt = end["t"] - start["t"]
    assert dt > 0
    def runtimes(group):
        return [100 * (b["runtime"] - a["runtime"]) / dt
                for a,b in zip(start[group],end[group],strict=True)]
    cpu = runtimes("server")
    assert len(cpu) == 5
    sample = next(s for s in d["samples"] if s["phase"] == 1)
    row = dict(suite=suite, records=cfg["records"], streams=cfg["case"][0], rate=ph["load"],
               pattern=cfg.get("pattern","uniform"), variant=cfg["name"], seed=cfg["seed"],
               ms=cfg["ms"], sent=ph["sent"], timely=ph["hits"] + ph["misses"], late=ph["late"],
               unanswered=ph["unanswered"], sent_s=ph["send_rate"], timely_s=ph["goodput"],
               p50_us=ph["answer_p50_us"], p99_us=ph["answer_p99_us"], p999_us=ph["answer_p999_us"],
               wire_p99_us=ph["wire_answer_p99_us"], late_pct=100*ph["late"]/ph["sent"],
               silent_pct=100*ph["unanswered"]/ph["sent"], local_rejected_s=ph["local_rejected"]*1000/ph["ms"],
               service_cpus=sum(cpu)/100, client_cpus=sum(runtimes("client"))/100,
               locked_kib=d["memory"]["VmLck"]/1024, rss_kib=d["memory"]["VmRSS"]/1024,
               read_bytes=d["runtime_read_bytes"], first_100ms_s=sample["goodput"],
               first_100ms_p99=sample["answer_p99_us"])
    if cfg["name"] != "redis":
        def delta(k):
            return end["server"][1][k] - start["server"][1][k]
        s = srv["stats"]
        n = s["completed"]
        info = d["hello"].get("index") or {}
        if "IndexRss" in d["memory"]:
            row["index_rss_kib"] = d["memory"]["IndexRss"]/1024
        row.update(rx_cpu=cpu[0], query_cpu=cpu[1], writer_cpu=mean(cpu[2:]),
                   writer0_cpu=cpu[2], writer1_cpu=cpu[3], writer2_cpu=cpu[4],
                   q_major=delta("major"), q_minor=delta("minor"),
                   directory_bytes=info.get("fence_bytes",0),
                   eligible_limit=info.get("eligible_limit"),
                   tables=s["tables_visited"]/n, pages=s["index_pages"]/n, mapped=s.get("mapped_pages",0)/n,
                   per_get_sqes=s["file_sqes"]/n, per_get_enters=s["file_enters"]/n,
                   per_get_promotions=s.get("promotions",0)/n, per_get_replacements=s.get("replacements",0)/n,
                   per_get_joins=s.get("shared_fills",0)/n, per_get_busy=s.get("busy_fallbacks",0)/n,
                   per_get_frequency=s.get("frequency_fallbacks",0)/n,
                   per_get_advice=s.get("advice_sqes",0)/n, peak_eligible=s.get("peak_eligible",0),
                   rx_polls=srv["receiver_idle"]["polls"]/n, query_polls=srv["query_idle"]["polls"]/n,
                   writer_polls=sum(w["polls"] for w in srv["writer_idle"])/n)
    for col in METRICS:
        row.setdefault(col, None)
    return row


def aggregate(rows):
    groups = defaultdict(list)
    for r in rows:
        groups[tuple(r[k] for k in KEY)].append(r)
    for group, data in sorted(groups.items()):
        rates = [r["timely_s"] for r in data]
        p99 = [r["p99_us"] for r in data]
        baseline = groups.get((*group[:-1], "buffered"))
        diff = []
        if baseline:
            paired = {r["seed"]: r["timely_s"] for r in baseline}
            assert set(paired) == {r["seed"] for r in data} and len(paired) == len(data)
            diff = [100 * (r["timely_s"] / paired[r["seed"]] - 1) for r in data]
        line = dict(zip(KEY,group))
        line["runs"] = len(data)
        for k in METRICS:
            values = [r[k] for r in data if r[k] is not None]
            line[k] = median(values) if values else None
        line.update(timely_low=min(rates), timely_high=max(rates), p99_low=min(p99), p99_high=max(p99),
                    wins=sum(x>0 for x in diff) if diff else None, paired_pct=median(diff) if diff else None)
        yield line


def pair_row(suite,d):
    t = d["timing"]
    return dict(suite=suite, variant=d["mode"], state=d["state"], seed=d["seed"],
                hot_us=t["hit_ns"]/1000, miss_us=t["miss_ns"]/1000, gap_us=t["offset_ns"]/1000,
                first=t["earlier"], absent=sum(part.count("0") for part in d["before"]),
                q_major=d["delta"]["majflt"], q_minor=d["delta"]["minflt"],
                read_bytes=d["delta"]["read_bytes"], locked_kib=d["memory"]["VmLck"]/1024)


def aggregate_pairs(rows):
    groups = defaultdict(list)
    for r in rows:
        groups[r["suite"],r["state"],r["variant"]].append(r)
    for (suite,state,variant),data in sorted(groups.items()):
        n = len(data)
        line = dict(suite=suite, state=state, variant=variant, pairs=n)
        for key in ("hot_us","miss_us","gap_us","absent","q_major","q_minor","read_bytes","locked_kib"):
            values = sorted(r[key] for r in data)
            line[key] = median(values)
            if key in ("hot_us","miss_us"):
                line[key[:-3]+"_p99_us"] = values[math.ceil(.99*n)-1]
                line[key[:-3]+"_late"] = sum(t>2000 for t in values)
        line["hot_first"] = sum(r["first"] == "hit" for r in data)
        yield line


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--archive", type=Path, default=HERE / "results/measurements.zip")
    p.add_argument("--out", type=Path, required=True)
    p.add_argument("--local", nargs="+")
    args = p.parse_args()
    args.out.mkdir(parents=True,exist_ok=True)
    if not __debug__:
        p.error("enable Python assertions to audit measurements")
    warm, cold, boots, bursts = [], [], [], []
    def study(name, read, binaries=None):
        if name.startswith("kvm"):
            meta, data = verify_flash.boot(name, read)
            if binaries:
                assert meta["rust_sha256"] == binaries["chosen/uring-kv"]
                assert meta["ebpf_sha256"] == binaries["chosen/uring-ebpf"]
            boots.append(meta)
            bursts.extend(data)
            return
        if binaries and name == "cold":
            assert json.loads(read("meta.json"))["server"] == binaries["fixed/uring-kv"]
        for trial in trials(name, read):
            if "timing" in trial:
                cold.append(pair_row(name,trial))
            else:
                if binaries:
                    cfg = trial["config"]
                    mode = cfg["name"]
                    service = {"main":"fixed/uring-kv", "policy":"next/lab",
                               "polling":"chosen/lab"}.get(name, "chosen/uring-kv")
                    client = "base/bench-pattern" if name in ("policy","guard") else "base/uring-kv"
                    if mode == "checkpoint":
                        service = "base/uring-kv"
                    if mode.startswith("random-"):
                        service = "next/uring-kv"
                    if mode == "redis":
                        service, client = "redis-server", "base/bench-redis"
                    assert cfg["bin_sha"] == binaries[service]
                    assert cfg["client_sha"] == binaries[client]
                warm.append(warm_row(name,trial))
    if args.local:
        for name in args.local:
            study(name,lambda path:(bench.WORK/name/path).read_bytes())
    else:
        with ZipFile(args.archive) as z:
            assert z.testzip() is None
            binaries = json.loads(z.read("manifest.json"))["binaries"]
            for name in sorted({s.split("/")[0] for s in z.namelist() if s.endswith("/plan.json")}):
                study(name,lambda path:z.read(f"{name}/{path}"),binaries)
    write(args.out/"trials.csv",warm)
    write(args.out/"summary.csv",list(aggregate(warm)))
    write(args.out/"pairs.csv",cold)
    write(args.out/"cold.csv",list(aggregate_pairs(cold)))
    write(args.out/"boots.csv",boots)
    write(args.out/"flash.csv",list(verify_flash.aggregate(bursts)))
    print(f"Checked {len(warm)} throughput trials, {len(cold)} native hot/cold pairs "
          f"and {len(bursts)} guest bursts in {len(boots)} boots.")


if __name__ == "__main__":
    main()
