#!/usr/bin/env python3
"""Make a self-contained, script-free comparison from the checked KVM summaries."""
import argparse
import csv
from pathlib import Path

STYLE = """
*{box-sizing:border-box}body{background:#f6f5f0;color:#153338;margin:0;font:16px/1.55 system-ui,sans-serif;
font-variant-numeric:tabular-nums;--rust:#006c63;--group:#ae4222;--more:#245fa4}
main{margin:auto;max-width:1060px;padding:46px 30px 60px}
h1,h2,h3,p{margin:0}h1,h2{letter-spacing:-.04em;line-height:1.1}
h1{font-size:clamp(36px,5vw,58px);margin:16px 0}
h2{margin-top:40px;font-size:clamp(24px,3.4vw,32px)}
h3{font-size:18px;letter-spacing:-.015em}
p{max-width:850px;margin:10px 0 18px;color:#385456}
header p{font-size:19px;max-width:835px}
small,footer,.meta{font-size:14px;color:#465e60}
.kicker,th{font:600 12px/1.55 ui-monospace,monospace;letter-spacing:.06em;text-transform:uppercase}
.kicker{color:var(--rust)}
input{position:absolute;width:1px;height:1px;opacity:0}
label{display:inline-block;cursor:pointer;padding:8px 15px;font-weight:610;font-size:14px;
border:1px solid #a2b5b1;border-radius:6px;margin:2px 5px 8px 0}
input:checked+label{background:#153338;color:white;border-color:#153338}
input:focus-visible+label,summary:focus-visible{outline:3px solid #dc8046;outline-offset:2px}
.panel,.width{display:none}
#p81:checked~.p81,#p816:checked~.p816,#p11:checked~.p11,#p116:checked~.p116,
#w1:checked~.w1,#w8:checked~.w8{display:block}
.grid{display:grid;grid-template-columns:repeat(3,1fr);gap:12px;margin:8px 0 10px}
article,.sheet{background:white;border:1px solid #dae1dc;border-radius:10px;padding:20px;min-width:0}
.value{display:flex;align-items:center;justify-content:space-between;margin:12px 0 3px}
.bar{height:8px;border-radius:2px;background:#e9eeeb;overflow:hidden}
.bar b{display:block;height:100%;background:var(--color)}.rust{--color:var(--rust)}
.group{--color:var(--group)}.more{--color:var(--more)}
.value strong{color:var(--color);font-size:19px}
.delta{font-size:14px;color:#385456;border-top:1px solid #e5eae7;margin-top:16px;padding-top:10px}
.meta{display:block;margin-top:10px}
.sheet{margin:8px 0 14px}.scroll{overflow-x:auto}
table{border-collapse:collapse;width:100%;font-size:15px}
th,td{text-align:right;padding:9px;border-bottom:1px solid #e2e7e5;white-space:nowrap}
tr:last-child td{border:0}th:first-child,td:first-child{text-align:left}
svg{display:block;width:100%;font-size:14px;fill:#415858;max-width:830px;margin:0 auto}
.legend{display:flex;flex-wrap:wrap;justify-content:center;column-gap:24px;row-gap:5px;font-size:14px}
.legend b{color:var(--color)}.legend b:before{display:inline-block;content:'';width:1em;height:.23em;
background:currentColor;margin-right:6px;vertical-align:middle}
summary{font-weight:600;cursor:pointer;margin-top:14px;font-size:14px}
footer{margin-top:36px;border-top:1px solid #bdcbc6;padding-top:14px}
@media(max-width:760px){main{padding:26px 16px}header p{font-size:17px}
.grid{grid-template-columns:1fr}article,.sheet{padding:14px}
label{padding:7px 10px}svg{font-size:18px}.value{margin-top:6px}.delta{margin-top:10px;padding-top:6px}
th,td{padding:8px 5px}table{font-size:14px}.legend{font-size:13px}}
@media print{body{background:white}main{padding:0}.sheet,article,svg{break-inside:avoid}
*{print-color-adjust:exact}label,input{display:none}input:checked+label{display:inline-block}}
"""


def button(name, key, label, selected=False):
    return (f'<input type="radio" id="{key}" name="{name}" {"checked" if selected else ""}>'
            f'<label for="{key}">{label}</label>')


def table(head, rows):
    def cells(values, tag):
        return "<tr>" + "".join(f"<{tag}>{v}</{tag}>" for v in values) + "</tr>"
    body = "".join(cells(row, "td") for row in rows)
    return f'<div class="scroll"><table><thead>{cells(head, "th")}</thead><tbody>{body}</tbody></table></div>'


def plot(title, xs, series, ticks, fmt):
    """Equally spaced categories. Numeric Y-axis shares the same scale for all series."""
    def x(i):
        return 76 + 580 * i / (len(xs) - 1)

    def y(v):
        return 232 - 210 * (v - ticks[0]) / (ticks[-1] - ticks[0])

    parts = [f'<svg viewBox="0 0 700 278" role="img" aria-label="{title}"><title>{title}</title>']
    for t in ticks:
        tone = "#73928d" if t == 0 else "#dce6e3"
        parts.append(f'<path d="M68 {y(t)} H668" stroke="{tone}"/>'
                     f'<text text-anchor="end" x="58" y="{y(t)+5}">{fmt(t)}</text>')
    for i, v in enumerate(xs):
        parts.append(f'<text text-anchor="middle" x="{x(i)}" y="258">{v}</text>')
    for color, _, values in series:
        pos = " ".join(f"{x(i)},{y(v):.2f}" for i, v in enumerate(values))
        parts.append(f'<polyline fill="none" stroke="var(--{color})" stroke-width="3" points="{pos}"/>')
        for i, v in enumerate(values):
            parts.append(f'<circle cx="{x(i)}" cy="{y(v):.2f}" r="5" fill="var(--{color})" stroke="white"/>')
    parts.append('</svg><div class="legend">')
    parts.extend(f'<b class="{c}">{label}</b>' for c, label, _ in series)
    return "".join(parts) + "</div>"


def render(folder):
    with (folder / "summary.csv").open() as f:
        data = {(r["suite"], r["tables"], r["width"], r["mode"], r["comparisons"]): r
                for r in csv.DictReader(f) if r["scope"] == "task"}

    def get(suite, t, w, mode, field, cmp=""):
        row = data[f"lookup-{suite}-1", str(t), str(w), mode, str(cmp)]
        return float(row[field])

    panels, buttons = [], []
    for t, w in [(8, 16), (8, 1), (1, 16), (1, 1)]:
        key = f"p{t}{w}"
        buttons.append(button("work", key, f'{t} table{"s" if t == 8 else ""} · batch {w}', not buttons))
        cards = []
        for field, name, fmt in [("instructions", "Retired instructions", ",.0f"),
                                 ("cycles", "CPU cycles", ",.0f"), ("l2_misses", "L2 misses", ".1f")]:
            a, b = (get("cost", t, w, mode, field) for mode in ("rust", "group"))
            bars = ""
            for mode, label, v in [("rust", "Rust", a), ("group", "eBPF", b)]:
                bars += (f'<div class="{mode}"><div class="value">{label}<strong>{v:{fmt}}</strong></div>'
                         f'<div class="bar"><b style="width:{v/max(a,b)*100:.3f}%"></b></div></div>')
            cards.append(f'<article><h3>{name}</h3>{bars}<div class="delta">eBPF vs Rust '
                         f'<b>{(b/a-1):+.1%}</b></div></article>')
        pages = get("cost", t, w, "rust", "pages")
        re, be = (get("cost", t, w, m, "entries") for m in ("rust", "group"))
        panels.append(f'<div class="panel {key}"><div class="grid">{"".join(cards)}</div>'
                      f'<span class="meta">Each lookup averaged {pages:.2f} page reads and 0.95 key reads. '
                      f'Average kernel entries per lookup were {re:.3f} for Rust and {be:g} for eBPF.</span></div>')

    widths = [1, 2, 4, 8, 16]
    charts = []
    for t in [8, 1]:
        series = []
        for steps, color, label in [(1, "group", "Original eBPF"), (4, "more", "Four comparisons per step")]:
            deltas = []
            for w in widths:
                a, b = (get(f"width{steps}", t, w, m, "cycles") for m in ("rust", "group"))
                deltas.append(100 * (b / a - 1))
            series.append((color, label, deltas))
        graph = plot("Change in cycles against Rust, by batch size", widths, series,
                     range(-40, 21, 10), lambda v: f"{v}%")
        numbers = table(["Lookups per batch", "Original", "Four per step"],
                        [[w, *(f"{s[2][i]:+.1f}%" for s in series)] for i, w in enumerate(widths)])
        charts.append(f'<section class="width w{t} sheet"><h3>Change in cycles per lookup vs Rust</h3>'
                      f'{graph}<p class="meta">Horizontal axis shows lookups per batch. Each line uses {t} sorted table{"s" if t != 1 else ""} in one file.</p><details><summary>Batch sizes and percentages</summary>{numbers}</details></section>')

    probes = [1, 3, 6, 8, 10]
    costs = []
    for mode, label, suite in [("rust", "Rust", "probes"), ("cursor", "Native cursor", "probes"),
                               ("group", "Original eBPF", "probes"), ("group", "Eight per step", "probes8")]:
        values = [get(suite, 1, 16, mode, "instructions", n) for n in probes]
        costs.append([label, *(f"{v:,.0f}" for v in values), f"{(values[-1]-values[0])/9:,.0f}"])
    ptable = table(["Path", *probes, "Per extra compare"], costs)
    rows = []
    for steps in [1, 2, 4, 6, 8]:
        suite = "cost" if steps == 1 else f"step{steps}"
        fields = [get(suite, 8, 16, "group", k) for k in ("instructions", "cycles", "l2_misses")]
        base = get(suite, 8, 16, "rust", "cycles")
        rows.append([steps, f"{fields[0]:,.0f}", f"{fields[1]:,.0f}", f"{fields[2]:.1f}",
                     f"{fields[1]/base-1:+.1%}"])
    steps_table = table(["Comparisons per step", "Instructions", "Cycles", "L2 misses", "Cycles vs Rust"], rows)
    return f"""<!doctype html>
<html lang="en"><meta charset="utf-8"><meta name="viewport" content="width=device-width, initial-scale=1">
<title>Cost of an index lookup · Rust and eBPF</title><style>{STYLE}</style>
<main><header><div class="kicker">io_uring &nbsp; / &nbsp; KVM &nbsp; / &nbsp; AMD Zen 3</div>
<h1>Cost of an index lookup</h1>
<p>Both searches read the same pages. The original eBPF search spends more instructions saving and
restoring state. At small batch sizes, avoiding repeated trips into the kernel makes up for that cost.</p></header>
<h2>One verified lookup</h2>
<p>The file has 4,096 records in one sorted table or eight tables of 512 records each.
A batch of 16 means the worker processes 16 independent lookups together. Counts include the search and its I/O through the final offset or miss.</p>
{"".join(buttons)}{"".join(panels)}
<h2>How many lookups can share a kernel entry?</h2>
<p>Below zero, eBPF uses fewer cycles than Rust. Increasing the batch size lets Rust spread the cost
of each kernel entry across more lookups. These separate sweeps remeasure Rust alongside each variant.</p>
{button("tables","w8","8 tables",True)}{button("tables","w1","1 table")}{"".join(charts)}
<h2>What one more comparison costs</h2>
<p>Each key requires one page read and one key read. Only the position on that page changes.
The native cursor runs the eBPF state transitions as ordinary x86-64 code.</p>
<section class="sheet"><h3>Instructions per lookup by number of on-page comparisons</h3>{ptable}
<small>The last column divides the increase from one to ten comparisons by nine.</small></section>
<h2>Saving state less often</h2>
<p>A step can do several comparisons on the same page. Four comparisons capture most of the cycle savings.
These tests keep eight tables and 16 lookups per batch throughout.</p>
<section class="sheet">{steps_table}<small>A step is one call to the search routine within a lookup. Each percentage compares with Rust in the same guest.</small></section>
<footer>AMD Ryzen 9 5900HX · Linux 7.3.0-27-generic · 4,096 records · warm guest page cache<br>
Medians of six trials with 40,960 verified lookups each. A lookup includes the ring and the search.
TCP, value reads and reply handling are excluded. L2 counts combine instruction and data misses.</footer>
</main></html>
"""


if __name__ == "__main__":
    cli = argparse.ArgumentParser()
    cli.add_argument("folder", type=Path)
    root = cli.parse_args().folder
    (root / "index.html").write_text(render(root))
