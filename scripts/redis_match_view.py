#!/usr/bin/env python3
"""Build one portable Redis comparison from the audited experiment archives."""
import argparse
import json
from pathlib import Path

from redis_match import RATES
from redis_match_report import MODES, verified

FIELDS = ("goodput","on_time_pct","p99_us","limited_pct","timeout_pct","gets_per_write",
          "server_us_per_reply","seconds","seconds_met","recovery_ms","worst_second",
          "repeats","target")
TITLES = {
    "long200":"200k/s · 30-second runs",
    "long300":"300k/s · 10-second runs",
    "longtight":"100k/s · 500 µs · 10-second runs",
    "pintight":"100k/s · 500 µs · static client",
    **{f"rate{r}":f"{r}k/s · short runs" for r in sorted(RATES)},
    "tight":"100k/s · 500 µs deadline",
    "burst":"300k/s · one-second burst",
    **{f"refill{r}":f"{r}k/s · earlier client" for r in (150,200,300)},
}


def collect(root):
    cases = {k:{"name":v, "data":{}} for k,v in TITLES.items()}
    envs = {}
    for suite in ("sweep", "sustained", "saturation", "deadline", "refill", "pin4"):
        folder = root/suite
        env = json.loads((folder/"environment.json").read_text())
        if env["suite"] != suite:
            raise ValueError("archive stored under the wrong suite name")
        envs[suite] = env
        tables = verified(folder)
        for row in tables["summary.csv"]:
            if row["interval"] not in ("steady", "overload"):
                continue
            case = cases[row["case"]]
            case["load"] = row["load"]
            case["duration"] = row["measured_ms"]/1000
            case["data"][row["server"]] = {k:row[k] for k in FIELDS}
        for row in tables["runs.csv"]:
            if row["interval"] in ("steady", "overload"):
                dest = cases[row["case"]]["data"][row["server"]]
                dest.setdefault("runs",[]).append([row["rep"],row["goodput"],[]])
        for row in tables.get("seconds.csv",[]):
            dest = cases[row["case"]]["data"][row["server"]]
            track = dest["runs"][row["rep"]-1][2]
            if row["second"] != len(track)+1:
                raise ValueError("missing or reordered second")
            track.append(row["goodput"])
    for first, second in (("sweep", "refill"), ("deadline", "pin4")):
        if envs[first]["seed"] != envs[second]["seed"]:
            raise ValueError(f"different seeds in {first} and {second}")
    for key in ("cpu","cpus","binary_sha256","redis_sha256","kernel","clocksource","repeats","redis"):
        if not all(e[key] == envs["sweep"][key] for e in envs.values()):
            raise ValueError(f"different {key} across experiments")
    for case in cases.values():
        if set(case["data"]) != set(MODES):
            raise ValueError("missing server")
        for d in case["data"].values():
            if [r[0] for r in d["runs"]] != list(range(1, d["repeats"]+1)):
                raise ValueError("missing paired trial")
            if d["seconds"] and (any(len(r[2]) != case["duration"] for r in d["runs"])
                    or sum(x >= d["target"] for r in d["runs"] for x in r[2]) != d["seconds_met"]):
                raise ValueError("incorrect per-second comparison")
    version = envs["sweep"]["redis"].split("v=",1)[1].split()[0]
    return dict(cases=cases, modes=MODES, version=version)


def render(root):
    data = json.dumps(collect(root),allow_nan=False,separators=(",",":")).replace("<","\\u003c")
    return Path(__file__).with_suffix(".html").read_text().replace("__DATA__",data)


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("root",type=Path)
    p.add_argument("--check",action="store_true")
    args = p.parse_args()
    dest = args.root/"explore.html"
    result = render(args.root)
    if args.check:
        if result != dest.read_text():
            raise ValueError("viewer does not match the archives")
    else:
        dest.write_text(result)
    print(dest, "verified" if args.check else "written")
