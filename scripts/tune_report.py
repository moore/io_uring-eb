"""Recheck recorded tuning trials and compare matching runs, never ratios of medians."""
import argparse
import csv
import gzip
import json
import statistics
from collections import defaultdict
from pathlib import Path

from tune import check, summarize, validate

median = statistics.median


def load(root):
    rows = defaultdict(lambda: defaultdict(dict))
    binaries = {}
    for path in sorted(root.glob("*.json.gz")):
        with gzip.open(path, "rt") as f:
            data = json.load(f)
        validate(data)
        cfg = data["config"]
        identity = (cfg["server_sha"], cfg["options"], cfg["client_sha"])
        check(binaries.setdefault(cfg["variant"], identity) == identity, "changed variant")
        row = summarize(data)
        case = rows[cfg["name"]][cfg["variant"]]
        seed = cfg["seed"]
        check(seed not in case, "duplicate trial")
        case[seed] = (row, cfg)
    check(rows, f"no trials in {root}")
    return rows


def compare(control, variant):
    check(control.keys() == variant.keys(), "incomplete pairing")
    changes = []
    for seed in sorted(control):
        (a, ca), (b, cb) = control[seed], variant[seed]
        for key in ("client_sha", "name", "case", "ms", "records", "cpus", "seed", "kernel"):
            check(ca[key] == cb[key], f"unmatched {key}")
        check(ca.get("common") == cb.get("common"), "unmatched common settings")
        check(ca.get("client_args") == cb.get("client_args"), "unmatched client settings")
        check(a["timely"] > 0 and a["p99_us"] and b["p99_us"], "no measured answers")
        changes.append(dict(rate=100 * (b["timely"] / a["timely"] - 1),
                            delay=b["p99_us"] - a["p99_us"],
                            timeout=b["timeout_pct"] - a["timeout_pct"],
                            cores=b["cores"] - a["cores"]))
    return changes


def report(rows, reference):
    for name, variants in rows.items():
        control = variants[reference]
        for label, group in variants.items():
            if label == reference:
                continue
            pairs = compare(control, group)
            change = [p["rate"] for p in pairs]
            yield dict(case=name, reference=reference, variant=label, n=len(pairs),
                       rate_delta_pct=median(change), abs_rate_delta_pct=median(map(abs, change)),
                       rate_wins=sum(c > 0 for c in change),
                       p99_delta_us=median(p["delay"] for p in pairs),
                       lower_p99=sum(p["delay"] < 0 for p in pairs),
                       timeout_delta_pp=median(p["timeout"] for p in pairs),
                       cores_delta=median(p["cores"] for p in pairs),
                       **{tag + "_" + metric: median(v[metric] for v, _ in series.values())
                          for tag, series in [("before", control), ("after", group)]
                          for metric in ("timely", "p99_us", "timeout_pct", "cores", "startup_ms")})


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("directory", type=Path)
    parser.add_argument("reference")
    parser.add_argument("--csv", type=Path)
    parser.add_argument("--trials-csv", type=Path, help="refresh all metrics from compressed records")
    args = parser.parse_args()
    records = load(args.directory)
    rows = list(report(records, args.reference))
    check(rows, "need two or more variants")
    if args.csv:
        with args.csv.open("w", newline="") as f:
            w = csv.DictWriter(f, fieldnames=list(rows[0]))
            w.writeheader()
            w.writerows(rows)
    if args.trials_csv:
        trials = [row for variants in records.values() for runs in variants.values()
                  for row, _ in runs.values()]
        with args.trials_csv.open("w", newline="") as f:
            w = csv.DictWriter(f, fieldnames=list(trials[0]))
            w.writeheader()
            w.writerows(trials)
    print("case vs", args.reference, "   timely/s    paired %   wins  p99 us   delta us   timeout pp  cores delta")
    for r in rows:
        print("{case:10} {variant:10} {after_timely:8.0f} {rate_delta_pct:+7.2f} "
              "{rate_wins:2}/{n:<2} {after_p99_us:8.1f} {p99_delta_us:+8.1f} "
              "{timeout_delta_pp:+9.3f} {cores_delta:+9.2f}".format(**r))


if __name__ == "__main__":
    main()
