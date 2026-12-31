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
        spec = cfg.get("cpu_map")
        # Automatic assignments rotate with the seed. An exact map fixes
        # the writer count and order for every trial of that variant.
        fixed_map = spec if spec and not spec.startswith("auto:") else None
        identity = (cfg["server_sha"], cfg["options"], cfg["client_sha"], fixed_map,
                    cfg.get("pin_server", True), cfg.get("placement_test"),
                    cfg.get("inherit_affinity", False), cfg.get("lsm_tables", 0),
                    cfg.get("table_policy"))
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
        check(ca.get("cache") == cb.get("cache"), "unmatched file cache preparation")
        check(ca.get("common") == cb.get("common"), "unmatched common settings")
        check(ca.get("client_args") == cb.get("client_args"), "unmatched client settings")
        check(ca.get("inherit_affinity", False) == cb.get("inherit_affinity", False),
              "unmatched inherited affinity")
        same_placement = ca.get("pin_server", True) == cb.get("pin_server", True)
        if "placement_test" in ca or "placement_test" in cb:
            check(ca.get("placement_test") == cb.get("placement_test") and not same_placement
                  and ca["server_sha"] == cb["server_sha"] and ca["options"] == cb["options"],
                  "placement must be the only change")
            check(a.get("writers") == b.get("writers"),
                  "writer count changed in placement comparison")
        else:
            check(same_placement, "unmatched thread placement")
            # An older binary can use the same rotated order via the
            # external affinity setter. Exact maps must match verbatim.
            ma, mb = ca.get("cpu_map"), cb.get("cpu_map")
            if ma != mb:
                rotated = "auto:" + ",".join(map(str, ca["cpus"][0][:10]))
                check({ma, mb} == {None, rotated}, "unmatched CPU map")
        check(a["timely"] > 0 and a["p99_us"] and b["p99_us"], "no measured answers")
        changes.append(dict(rate=100 * (b["timely"] / a["timely"] - 1),
                            delay=b["p99_us"] - a["p99_us"],
                            timeout=b["timeout_pct"] - a["timeout_pct"],
                            cores=b["cores"] - a["cores"]))
    return changes


def report(rows, reference, repeat=None):
    for name, variants in rows.items():
        check(reference in variants, f"no {reference} control for {name}")
        control = variants[reference]
        if repeat:
            check(repeat != reference and repeat in variants and len(variants) >= 3,
                  f"need a separate repeat control and candidate for {name}")
            second = variants[repeat]
            noise = compare(control, second)
            for seed, (_, a) in control.items():
                b = second[seed][1]
                check(a["server_sha"] == b["server_sha"] and a["options"] == b["options"]
                      and a.get("lsm_tables", 0) == b.get("lsm_tables", 0)
                      and a.get("table_policy") == b.get("table_policy")
                      and a.get("pin_server", True) == b.get("pin_server", True),
                      "repeat must use identical server settings and binary")
        for label, group in variants.items():
            if label in (reference, repeat):
                continue
            pairs = compare(control, group)
            change = [p["rate"] for p in pairs]
            extra = {}
            if repeat:
                other = compare(second, group)
                # Both comparisons are sorted by the same, checked seed set.
                extra = dict(repeat=repeat,
                             aa_rate_pct=median(abs(p["rate"]) for p in noise),
                             aa_p99_us=median(abs(p["delay"]) for p in noise),
                             vs_repeat_pct=median(p["rate"] for p in other),
                             vs_repeat_p99_us=median(p["delay"] for p in other),
                             beat_both=sum(min(p["rate"], q["rate"]) > 0
                                           for p, q in zip(pairs, other)),
                             lost_to_both=sum(max(p["rate"], q["rate"]) < 0
                                              for p, q in zip(pairs, other)))
            yield dict(case=name, reference=reference, variant=label, n=len(pairs),
                       rate_delta_pct=median(change), abs_rate_delta_pct=median(map(abs, change)),
                       rate_wins=sum(c > 0 for c in change),
                       p99_delta_us=median(p["delay"] for p in pairs),
                       lower_p99=sum(p["delay"] < 0 for p in pairs),
                       timeout_delta_pp=median(p["timeout"] for p in pairs),
                       cores_delta=median(p["cores"] for p in pairs), **extra,
                       **{tag + "_" + metric: median(v[metric] for v, _ in series.values())
                          for tag, series in [("before", control), ("after", group)]
                          for metric in ("timely", "p99_us", "timeout_pct", "cores", "startup_ms")})


def medians(rows):
    """Keep missing counters blank and expose the coverage of transition timings."""
    for name, variants in rows.items():
        for label, group in variants.items():
            runs = [row for row, _ in group.values()]
            result = dict(case=name, variant=label, n=len(runs))
            for key in runs[0]:
                if key in ("case", "variant", "seed"):
                    continue
                values = [run[key] for run in runs if run[key] is not None]
                result[key] = median(values) if values else None
                if key in ("convergence_ms", "recovery_ms"):
                    result[key.removesuffix("_ms") + "_count"] = len(values)
            yield result


def export(path, rows):
    with path.open("w", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=list(rows[0]), lineterminator="\n")
        writer.writeheader()
        writer.writerows(rows)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("directory", type=Path)
    parser.add_argument("reference")
    parser.add_argument("--repeat", help="identical control for a paired A/A noise estimate")
    parser.add_argument("--csv", type=Path)
    parser.add_argument("--trials-csv", type=Path, help="refresh all metrics from compressed records")
    parser.add_argument("--medians-csv", type=Path, help="all metric medians by case and variant")
    args = parser.parse_args()
    records = load(args.directory)
    rows = list(report(records, args.reference, args.repeat))
    check(rows, "need two or more variants")
    if args.csv:
        export(args.csv, rows)
    if args.medians_csv:
        export(args.medians_csv, list(medians(records)))
    if args.trials_csv:
        trials = [row for variants in records.values() for runs in variants.values()
                  for row, _ in runs.values()]
        export(args.trials_csv, trials)
    print("case vs", args.reference, "   timely/s    paired %   wins  p99 us   delta us   timeout pp  cores delta")
    for r in rows:
        print("{case:10} {variant:10} {after_timely:8.0f} {rate_delta_pct:+7.2f} "
              "{rate_wins:2}/{n:<2} {after_p99_us:8.1f} {p99_delta_us:+8.1f} "
              "{timeout_delta_pp:+9.3f} {cores_delta:+9.2f}".format(**r))
    if args.repeat:
        print("case       variant    A/A abs %   abs p99 us   vs repeat %   p99 us    beat both  lost to both")
        for r in rows:
            print("{case:10} {variant:10} {aa_rate_pct:8.2f} {aa_p99_us:11.1f} "
                  "{vs_repeat_pct:+13.2f} {vs_repeat_p99_us:+9.1f} "
                  "{beat_both:9}/{n:<2} {lost_to_both:9}/{n:<2}".format(**r))


if __name__ == "__main__":
    main()
