"""Refresh the offline report from verified hybrid archives and sweep summaries."""
import argparse
import csv
import json
import lzma
from collections import defaultdict
from pathlib import Path

HERE = Path(__file__).resolve().parent


def period(row):
    return [row["goodput"], row["answer_p99_us"], round(100*row["generator_late"]/row["offered"], 3)]


def series(values):
    assert len(values) == 4000
    return [sum(values[i:i+100]) for i in range(0, 4000, 100)]


def matched(path, arms):
    rates = defaultdict(lambda: defaultdict(dict))
    with lzma.open(path, "rt") as f:
        next(f)  # Machine metadata
        for d in map(json.loads, f):
            cfg = d["config"]
            name = cfg["name"].removeprefix("buffered-")
            _, startup, later, bins = d["rows"]
            group = rates[cfg["rate"]][cfg["seed"]]
            offered = series(bins["offered"])
            assert name not in group and min(offered) > 0
            assert group.setdefault("n", offered) == offered
            timely = [x+y for x, y in zip(series(bins["hits"]), series(bins["misses"]), strict=True)]
            assert sum(timely[:20]) == 2*startup["goodput"] and sum(timely[20:]) == 2*later["goodput"]
            group[name] = [period(startup), period(later), timely]
    for group in rates.values():
        assert set(group) == set(range(60100, 60112))
        assert all(set(row) == {"n", *arms} for row in group.values())
    return rates


def render(template, out):
    data = dict(locked=matched(HERE/"measurements.jsonl.xz", ("hybrid", "reuse", "whole")),
                buffered=matched(HERE/"buffered/measurements.jsonl.xz", ("hybrid", "reuse")))
    for part in ("probe", "storage", "virtio", "repeat"):
        with (HERE/part/"summary.csv").open() as f:
            data[part] = list(csv.DictReader(f))
    marker = '<script id="data" type="application/json">'
    head, tail = template.read_text().split(marker)
    payload = json.dumps(data, sort_keys=True, separators=(",", ":"), allow_nan=False)
    out.write_text(head + marker + payload.replace("<", r"\u003c") + tail[tail.index("</script>"):])


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("out", type=Path)
    parser.add_argument("--template", type=Path, default=HERE/"report.html")
    args = parser.parse_args()
    if not __debug__:
        parser.error("Enable assertions")
    render(args.template, args.out)
