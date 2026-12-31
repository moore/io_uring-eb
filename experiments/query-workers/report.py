#!/usr/bin/env python3
"""Render the validated worker and receiver comparisons as one offline HTML file."""
import argparse
import csv
from pathlib import Path

HERE = Path(__file__).resolve().parent
ARMS = {
    "main": ("1x1x3", "1x2x2", "1x2x3"),
    "scaling": ("1x1x3", "1x2x3", "1x3x3"),
    "polling": ("1x1x3", "1x1x3-parked", "1x2x3", "1x2x3-parked"),
    "receiver": ("1x1x3", "1x1x3-rx-parked", "1x2x2", "1x2x2-rx-parked"),
}


def read(folder, table):
    with (folder / (table + ".csv")).open(newline="") as f:
        return list(csv.DictReader(f))


def label(arm):
    name, _, suffix = arm.partition("-")
    note = {"": "", "parked": "all park", "rx-parked": "RX parks"}[suffix]
    return name.replace("x", "×") + (f"<small>{note}</small>" if note else "")


def bar(text, value, limit, color):
    width = min(100, value / limit * 100)
    return f'<span class="bar {color}" style="--value:{width:.2f}%">{text}</span>'


def layout(arm, row, peaks):
    sent, good, p99, met, lag = (float(row[k]) for k in (
        "send_rate", "goodput", "answer_p99_us", "timely_offered_pct", "generator_late_pct"))
    usage = []
    for role, key in (("RX", "cpu_receiver_pct"), ("Query", "cpu_busiest_query_pct"),
                      ("Writer", "cpu_busiest_writer_pct")):
        pct = float(row[key])
        usage.append(bar(f"{role} {pct:.0f}%", pct, 100, "cpu"))
    return f"""<tbody>
<tr><th scope="rowgroup" rowspan="2">{label(arm)}</th><td>{sent/1000:.1f}k</td>
<td>{bar(f"{good/1000:.1f}k", good, peaks[0], "good")}</td>
<td>{bar(f"{p99:.1f}", p99, peaks[1], "tail")}</td>
<td>{met:.1f}%</td><td>{lag:.1f}%</td></tr>
<tr><td colspan="5"><div class="usage">{"".join(usage)}</div></td></tr>
</tbody>"""


def highlights(rows):
    def arm(suite, index, rate, name):
        row, = [r for r in rows if r["suite"] == suite and r["index"] == index
                and r["backend"] == name and int(r["load"]) == rate and r["workload"] == "mixed_4k"]
        return row

    cards = []
    for index, label in (("locked", "Locked"), ("buffered", "Buffered")):
        a, b = (arm("main", index, 400000, name) for name in ("1x1x3", "1x2x2"))
        cards.append(f"""<div>{label} · reply p99
<strong>{float(a["answer_p99_us"]):,.0f} → {float(b["answer_p99_us"]):,.0f} µs</strong>
1×1×3 → 1×2×2 · 400k nominal</div>""")
    a, b = (arm("receiver", "locked", 700000, name) for name in ("1x1x3", "1x1x3-rx-parked"))
    cards.append(f"""<div>Receiver CPU · 1×1×3
<strong>{float(a["cpu_receiver_pct"]):.0f}% → {float(b["cpu_receiver_pct"]):.0f}%</strong>
Adaptive → park · 700k nominal</div>""")
    return '<div class="highlights">' + "".join(cards) + "</div>"


def panel(title, suite, stats, pairs, peaks):
    arms = ARMS[suite]
    schedules = 6 if suite in ("main", "scaling") else 4
    changes, blocks = [], []
    for load in sorted({int(r["load"]) for r in stats}):
        group = {r["backend"]: r for r in stats if int(r["load"]) == load}
        if group.keys() != set(arms) or any(int(r["schedules"]) != schedules for r in group.values()):
            raise ValueError(f"Incomplete {suite} results for {title} at {load}")
        scheduled, = {float(row["offered_rate"]) for row in group.values()}
        rows = "".join(layout(a, group[a], peaks) for a in arms)
        blocks.append(f"""<table>
<caption>{load//1000}k nominal <span>· {scheduled:,.0f} scheduled GETs/s</span></caption>
<thead><tr><th>Layout</th><th>Sent/s</th><th class="good">Timely/s</th>
<th class="tail">p99 µs</th><th>Met</th><th>Lag</th></tr></thead>{rows}</table>""")
        # Each difference compares the same arrival schedule before taking the median.
        comparisons = {(r["first"], r["second"]): r for r in pairs if int(r["load"]) == load}
        targets = [(1, 0), (2, 0)] if len(arms) == 3 else [(1, 0), (3, 2)]
        for i, j in targets:
            r = comparisons[arms[i], arms[j]]
            if int(r["pairs"]) != schedules:
                raise ValueError("Incomplete matched schedules")
            gain = 100 * (float(r["median_goodput_ratio"]) - 1)
            latency = float(r["median_p99_delta_us"])
            wins = int(r["first_higher_goodput"])
            changes.append(f'<tr><td>{load//1000}k</td><th scope="row">{label(arms[i])}</th>'
                           f'<td>{gain:+.2f}%</td><td>{latency:+.1f}</td><td>{wins}/{schedules}</td></tr>')
    baseline = "1×1×3" if len(arms) == 3 else "the same layout with adaptive polling"
    return f"""<article><h3>{title}</h3>{"".join(blocks)}
<details><summary>Matched changes</summary>
<p>Median changes against {baseline}. Wins count schedules with more timely GETs.</p>
<table><thead><tr><th>Load</th><th>Layout</th><th>Timely/s</th><th>p99 µs</th><th>Wins</th></tr></thead>
<tbody>{"".join(changes)}</tbody></table></details></article>"""


def charts(suite, stats, pairs):
    rows = [r for r in stats if r["suite"] == suite]
    expected = {"main": 18, "receiver": 8, "scaling": 12, "polling": 12}
    if len(rows) != expected[suite]:
        raise ValueError(f"Expected {expected[suite]} summary rows for {suite}")
    peaks = [max(float(r[k]) for r in rows) for k in ("goodput", "answer_p99_us")]
    panels = []
    if suite == "receiver":
        field, groups = "workload", (("mixed_4k", "4 KiB values · 5% misses"), ("all_miss", "All misses"))
    else:
        field, groups = "index", (("locked", "Locked index"), ("buffered", "Buffered index"))
    for name, title in groups:
        subset = [r for r in rows if r[field] == name]
        contrasts = [r for r in pairs if r["suite"] == suite and r[field] == name]
        panels.append(panel(title, suite, subset, contrasts, peaks))
    return '<div class="grid">' + "".join(panels) + "</div>"


PAGE = """<!doctype html>
<html lang="en">
<meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>Query workers and the 2 ms deadline · uring-kv</title>
<style>
:root{color-scheme:light dark;--bg:#f3f6f5;--paper:#fff;--ink:#173137;--muted:#52656a;
  --rule:#d8e2e1;--track:#e4eae9;--good:#00756b;--tail:#a34412;--cpu:#6252ab}
@media(prefers-color-scheme:dark){
  :root{--bg:#10191c;--paper:#182428;--ink:#eff8f8;--muted:#bdced1;--rule:#354b50;
    --track:#3b4d52;--good:#55d5c3;--tail:#ffae80;--cpu:#bdabff}}
*{box-sizing:border-box}
body{margin:0;background:var(--bg);color:var(--ink);font:15px/1.48 system-ui,sans-serif;
  font-variant-numeric:tabular-nums}
main{max-width:1160px;margin:auto;padding:32px 24px}
h1,h2,h3,p{margin:0}
h1{font:500 clamp(32px,4.3vw,48px)/1.12 Georgia,serif;letter-spacing:-.035em;margin:6px 0 12px}
h2{font-size:22px;margin-top:26px}
h3{font-size:18px}
p,footer{font-size:14px;color:var(--muted);max-width:100ch;margin-top:6px}
.kicker{font-size:12px;letter-spacing:.1em;text-transform:uppercase;color:var(--good);font-weight:700}
.highlights{display:grid;grid-template-columns:repeat(3,1fr);gap:12px;margin:20px 0}
.highlights div{border-left:3px solid var(--tail);padding:4px 14px;font-size:13px;color:var(--muted)}
.highlights div:last-child{border-color:var(--cpu)}
.highlights strong{display:block;font:600 26px/1.55 system-ui;color:var(--ink)}
.grid{display:grid;grid-template-columns:repeat(2,minmax(0,1fr));gap:16px;margin-top:14px}
article{padding:16px 18px;background:var(--paper);border:1px solid var(--rule);border-radius:14px}
table{width:100%;border-collapse:collapse;font-size:14px;text-align:right}
caption{text-align:left;font-weight:650;margin:15px 0 3px}
caption span{font-weight:400;color:var(--muted)}
td,th{padding:5px 3px;vertical-align:top}
th:first-child,td:first-child{text-align:left}
thead,tbody{border-bottom:1px solid var(--rule)}
thead{font-size:13px;color:var(--muted)}
tbody:last-child{border:0}
small{font-weight:500;display:block;color:var(--muted)}
.bar{display:block}
.bar:after{content:"";display:block;height:4px;background:linear-gradient(to right,currentColor var(--value),
  var(--track) var(--value));margin-top:3px;border-radius:1px;print-color-adjust:exact}
.good{color:var(--good)}.tail{color:var(--tail)}
.usage{display:grid;grid-template-columns:repeat(3,1fr);gap:12px;margin:-2px 0 5px;
  color:var(--cpu);font-size:12px;text-align:left}
details{border-top:1px solid var(--rule);margin-top:16px}
summary{padding:12px 0 2px;font-weight:650;cursor:pointer}
details table{margin-top:8px}
footer{margin-top:22px}
@media(max-width:930px){.highlights,.grid{grid-template-columns:minmax(0,1fr)}
  main{max-width:630px;padding:18px 10px}article{padding:14px 10px}}
@media(max-width:520px){td,th{padding:5px 1px}
  table,thead{font-size:clamp(11px,3.35vw,14px)}.usage{font-size:clamp(11px,3.1vw,13px);gap:6px}}
@media print{article,table{break-inside:avoid}main{padding:0}}
</style>
<main>
<header>
<div class="kicker">uring-kv · native Linux · TCP loopback</div>
<h1>Query workers and the 2 ms deadline</h1>
<p>Each layout lists receivers × query workers × writers. Each server thread gets a physical core.
Moving from 1×1×3 to 1×2×2 trades a writer for a query worker. Moving to 1×2×3 adds a sixth core.</p>
__HIGHLIGHTS__
<p><b class="good">Timely/s</b> counts verified hits and misses within 2 ms of scheduled arrival.
<b class="tail">Answer p99</b> measures scheduled arrival to complete reply, including late replies and excluding unanswered GETs.
<b>Met</b> is the share of scheduled GETs answered on time.
<b>Lag</b> is the share skipped because the generator fell over 50 µs behind.</p>
<p>Bursty Poisson demand makes the realized schedule vary around the nominal rate.
Generator lag, client windows and backoff can reduce actual sends. High lag can mask spare server capacity.</p>
<p>Bars share a scale across both columns of each experiment. Purple bars show CPU time for the receiver
(RX), busiest query worker and busiest writer. A full bar means one logical CPU, including polling time.</p>
</header>
<section>
<h2>How does the index read path affect scaling?</h2>
<p>Four generators shared two cores. The locked reader accessed index pages through a mapping.
The buffered reader fetched them through io_uring. Both used page fences and reused mapped records.
Each number is a median across six matched schedules.</p>
__MAIN__
</section>
<section>
<h2>How busy was the receiver?</h2>
<p>Six generators shared three cores at 700k nominal GETs/s with locked indexes.
<b>RX parks</b> disables only receiver polling. Other threads retain adaptive polling.
The all-miss workload skips record reads and sends 13-byte replies, reducing client validation work too.
Each number is a median across four matched schedules.</p>
__RECEIVER__
</section>
<details><summary>Control · One to three query workers with three writers</summary>
<p>Two generators shared a single core so that a seventh server core was available.
Compare these layouts within this control. Each used six schedules.</p>
__SCALING__
</details>
<details><summary>Control · Disabling polling across the server</summary>
<p>Four generators shared two cores. <b>All park</b> disables polling for the receiver, queries and writers.
Each layout used four schedules.</p>
__POLLING__
</details>
<footer>
<p>Each trial on the Ryzen 9 5900HX used 128 persistent connections, 65,536 keys in eight warm tables, 4 KiB values and
one scheduled miss in twenty except in the all-miss control. One second of warmup preceded one second
of measurement. CPU samples cover the middle 900 ms.</p>
</footer>
</main>
</html>
"""


def render(results, receiver):
    page = PAGE.replace("__HIGHLIGHTS__", highlights(read(results, "summary") + read(receiver, "summary")))
    for folder, suites in ((results, ("main", "scaling", "polling")), (receiver, ("receiver",))):
        stats, pairs = read(folder, "summary"), read(folder, "pairs")
        for suite in suites:
            page = page.replace("__" + suite.upper() + "__", charts(suite, stats, pairs))
    return page


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--results", type=Path, default=HERE / "results")
    parser.add_argument("--receiver", type=Path, default=HERE / "receiver")
    parser.add_argument("--output", type=Path, default=HERE / "report.html")
    args = parser.parse_args()
    args.output.write_text(render(args.results, args.receiver), encoding="utf-8")
