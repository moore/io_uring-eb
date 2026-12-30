"""Render one self-contained, offline comparison with all numeric data inline."""
from collections import defaultdict
import json
from pathlib import Path

SUMMARY = """
suite mode variant tables connections requested_s timely_s sent_s answered_s
answer_p50_us answer_p99_us wire_p99_us silent_pct late_pct timely_pct repeats
rx_pct query_pct writer1_pct writer2_pct writer3_pct writer_max_pct query_kernel_pct
query_polls_get batch pages_get keys_get entries_get admission_mean_us
admission_initial admission_peak admission_final rejected_global_pct rejected_stream_pct
rejected_blocked_pct expired_pct admission_clock_reads
"""
PAIR = """
suite mode variant tables connections requested_s ref_mode ref_variant repeats
timely_s_pct timely_s_pct_min timely_s_pct_max timely_s_pct_higher
timely_s_pct_lower answer_p99_us_pct
"""


def project(rows, names):
    def rounded(value):
        return round(value, 4) if isinstance(value, float) else value
    return [{k: rounded(row[k]) for k in names.split() if row[k] is not None} for row in rows]


def render(out, cells, pairs, rows):
    template = Path(__file__).with_name("template.html.in").read_text()
    groups = defaultdict(list)
    for r in rows:
        key = (r["suite"], r["mode"], r["tables"], r["variant"], r["connections"], r["requested_s"])
        point = [r["seed"], round(r["timely_s"]), round(r["answer_p99_us"], 1)]
        if r["mode"] == "ebpf" and r["suite"] in ("main", "long", "miss"):
            point.extend(round(r[k]) for k in ("lowest_bin_start_ms", "lowest_bin_timely_s",
                                               "lowest_bin_sent_s", "lowest_bin_local_rejected_s"))
        groups[key].append(point)
    data = project(cells, SUMMARY)
    for r in data:
        key = (r["suite"], r["mode"], r["tables"], r["variant"], r["connections"], r["requested_s"])
        r["trials"] = sorted(groups[key])
    payload = json.dumps([data, project(pairs, PAIR)], separators=(",", ":"), allow_nan=False)
    html = template.replace("%%DATA%%", payload.replace("<", r"\u003c"))
    html = html.replace("%%TRIALS%%", f"{len(rows):,}")
    html = html.replace("%%REPLIES%%", f"{sum(r['full_completed'] for r in rows):,}")
    (out / "index.html").write_text(html)
