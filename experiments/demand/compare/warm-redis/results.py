#!/usr/bin/env python3
"""Recheck the native Redis comparison, then emit the tables and the portable report."""
import argparse
from collections import Counter, defaultdict
import csv
import itertools
import json
from pathlib import Path
import sys

# Load the demand analysis module before run.py adds the older KVM tools.
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import analyze
import measure
from measure import HERE, SERVER, CLIENT, native, check

NAMES = {"hybrid": "Warm locked", "buffered-hybrid": "Warm buffered", "redis": "Redis"}
ARMS = tuple(NAMES.values())
METRICS = (*analyze.METRICS, "p99_us", "run_reuse_pct", "run_file_sqes_per_get",
           "startup_goodput", "startup_answer_p99_us", "cpu_busiest_writer_or_io_pct")


def historical():
    # Match the 120 schedules used in the previous head-to-head. The earlier
    # timings are intentionally excluded from the new native measurements.
    previous = {}
    for path in [HERE.parent/"trials.csv", HERE.parent/"high/trials.csv"]:
        with path.open() as src:
            for row in csv.DictReader(src):
                key = int(row["load"]), int(row["arrival_seed"])
                sig = row["schedule_id"], int(row["offered"])
                assert previous.setdefault(key, sig) == sig
    return previous


def render(out, machine, data):
    # Each saved report is also a reusable template. The browser reads only
    # the numbers in this file, including when opened from another machine.
    keys = ("load", "backend", "arrival_seed", "goodput", "answer_p99_us",
            "offered", "generator_late", "suppressed", "local_rejected",
            "late", "unanswered", "hits", "misses")
    short = [{k: row[k] for k in keys} for row in data["trials"]]
    payload = dict(data, trials=short, machine=machine)
    for rows in [payload[k] for k in data]:
        for row in rows:
            for key, val in row.items():
                if isinstance(val, float):
                    row[key] = round(val, 6)
    template = (HERE/"report.html").read_text()
    mark = '<script type="application/json" id="data">'
    head, tail = template.split(mark)
    body = json.dumps(payload, allow_nan=False, separators=(",", ":")).replace("<", r"\u003c")
    (out/"report.html").write_text(head + mark + body + tail[tail.index("</script>"):])


def summary(source, replay=False):
    stream = native.read(source)
    meta = next(stream)
    machine = meta["machine"]
    assert machine["execution"] == "native" and machine["page_bytes"] == 4096
    assert machine["server_cpus"] == SERVER and machine["generator_cpus"] == CLIENT
    assert machine["fixture"] == json.loads((HERE.parent/"records/native/warm/machine.json").read_text())["fixture"]
    cases = list(measure.plan(meta["smoke"]))
    assert meta["plan"] == cases
    previous = {} if meta["smoke"] else historical()
    rows, states = [], {}
    periods, per_order = defaultdict(Counter), defaultdict(Counter)
    counts = Counter()
    for i, (d, cfg) in enumerate(zip(stream, cases, strict=True)):
        client, warm, phase, bins = d["rows"]
        load, seed = cfg["rate"], cfg["seed"]
        if i % len(ARMS) == 0:
            schedule = check.replay(cfg, measure.WORK/"bin") if replay else native.schedule_of(d)
            if not meta["smoke"]:
                assert previous.pop((load, seed)) == (client["schedule_id"], phase["offered"])
            assert states.setdefault(seed, bins["on_ns"]) == bins["on_ns"]
            order = tuple(c["name"] for c in cases[i:i+3])
            per_order[load][order] += 1
            counts["schedules"] += 1
            counts["unique_measurement_offers"] += phase["offered"]
        cpu = measure.validate(d, cfg, schedule)
        assert client["traffic_profile"] == "uniform"
        assert 0 < cpu["sample_seconds"] < cfg["ms"]/1000
        a, b = d["cpu"]
        first = 1 if cfg["mode"] == "redis" else 2
        busy = max(y[3] - x[3] for x, y in zip(a[1][first:5], b[1][first:5], strict=True))
        row = analyze.trial(i, d, cpu, [])
        s = d["server"]["stats"]
        rust = cfg["mode"] == "rust"
        row.update(backend=NAMES[cfg["name"]], startup_goodput=warm["goodput"],
                   startup_answer_p99_us=warm["answer_p99_us"],
                   run_record_reads=s.get("record_reads"), run_mapped_values=s.get("mapped_values"),
                   run_reuse_pct=100*s["mapped_values"]/client["verified_hits"] if rust else None,
                   run_file_sqes_per_get=s["file_sqes"]/s["completed"] if rust else None,
                   cpu_busiest_writer_or_io_pct=100*busy/(b[0]-a[0]),
                   query_minor_faults=d["query_faults"][0], query_major_faults=d["query_faults"][1],
                   server_read_bytes=d["read_bytes"])
        assert phase["p99_us"] <= phase["answer_p99_us"]
        analyze.collect_periods(bins, row, periods)
        rows.append(row)
        counts["trials"] += 1
        counts["verified_across_both_phases"] += client["verified_hits"] + client["verified_misses"]
        counts["measured_verified"] += phase["hits"] + phase["misses"] + phase["late"]
        counts["measured_timely"] += phase["hits"] + phase["misses"]
        counts["measured_unanswered"] += phase["unanswered"]
        counts["sampled_server_read_bytes"] += d["read_bytes"]
        counts["sampled_main_or_query_major_faults"] += d["query_faults"][1]
    assert not previous and len(rows) == len(cases)
    if not meta["smoke"]:
        expected = Counter({order: 2 for order in itertools.permutations(measure.ARMS)})
        assert all(orders == expected for orders in per_order.values())
        assert counts["schedules"] == 120 and counts["trials"] == 360
    medians = analyze.medians(rows, arms=ARMS, metrics=METRICS)
    pairs = analyze.differences(rows, comparisons=[(ARMS[0], ARMS[2]), (ARMS[1], ARMS[2]), (ARMS[0], ARMS[1])])
    pooled = analyze.period_summary(periods, rows, arms=ARMS)
    return machine, counts, dict(trials=rows, summary=medians, pairs=pairs, periods=pooled)


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("source", type=Path, help="Raw trial directory or measurements.jsonl.xz")
    p.add_argument("out", type=Path, help="New output directory")
    p.add_argument("--archive", action="store_true", help="Also save the full, validated measurements")
    p.add_argument("--replay", action="store_true", help="Regenerate every schedule with one worker and no sockets")
    args = p.parse_args()
    if not __debug__:
        p.error("Enable Python assertions")
    machine, counts, data = summary(args.source, args.replay)
    print(json.dumps(counts, indent=2))
    args.out.mkdir(parents=True)
    (args.out / "machine.json").write_text(json.dumps(machine, indent=2) + "\n")
    (args.out / "verified.json").write_text(json.dumps(counts, indent=2) + "\n")
    for filename, rows in data.items():
        analyze.write(args.out / (filename + ".csv"), rows)
    render(args.out, machine, data)
    if args.archive:
        native.archive(args.source, args.out)


if __name__ == "__main__":
    main()
