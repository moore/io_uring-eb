#!/usr/bin/env python3
"""Render the checked summaries to a self-contained, offline HTML file."""
import csv
import sys
from pathlib import Path

NAMES = {"rust": "Rust", "fixture": "eBPF ×2", "16": "eBPF ×16", "group": "eBPF grouped",
         "redis": "Redis", "hash": "Hash"}
METRICS = [
    ("timely_s", "On time", "Verified GETs within 2 ms per second", "{:,.0f}", "Higher is better"),
    ("answer_p99_us", "Answer p99", "Submission to full reply in µs", "{:,.0f}", "Lower is better"),
    ("wire_p99_us", "Wire p99", "First write to full reply in µs", "{:,.0f}", "Lower is better"),
    ("silent_pct", "Unanswered", "Percent of sends without a reply", "{:.2f}%", "Lower is better"),
    ("query_cpu_us", "Query CPU", "Estimated query CPU in µs per reply", "{:.2f}", "Lower is better"),
    ("entries_get", "Ring entries", "File-ring entries per completed GET", "{:.3f}", "Lower means fewer entries"),
]

CSS = """
*{box-sizing:border-box}body{margin:0;background:#f4f4ef;color:#162f39;font:16px/1.53 system-ui,sans-serif}
main{max-width:1120px;margin:auto;padding:48px 28px}h1,h2,h3,p{margin:0}
h1{font-size:clamp(32px,5vw,56px);line-height:1.06;letter-spacing:-.045em;margin:14px 0 16px}
h2{font-size:26px;letter-spacing:-.03em;margin:38px 0 8px}h3{font-size:19px;margin-bottom:10px}
p{max-width:850px;margin:8px 0 20px}header p{font-size:18px;color:#37525a}
.eyebrow,th,.small{font:600 12px/1.5 ui-monospace,monospace;letter-spacing:.065em;text-transform:uppercase}
.eyebrow{color:#006d62}.small,th,footer{color:#526269}
.toggle{position:absolute;opacity:0}
label{display:inline-block;font-size:14px;font-weight:600;padding:8px 14px;border:1px solid #acbcb8;
border-radius:6px;margin:4px 3px 4px 0;cursor:pointer}
input:checked+label{background:#162f39;color:white;border-color:#162f39}
input:focus-visible+label{outline:3px solid #b65224}
.panel{display:none}.pair{display:grid;grid-template-columns:1fr 1fr;gap:16px}
article,.scroll{background:white;padding:20px 24px;border:1px solid #dce1dc;border-radius:12px}
.metric{display:flex;justify-content:space-between;align-items:baseline;gap:8px;flex-wrap:wrap;margin:18px 0 10px}
.group{border-top:1px solid #e3e8e5;padding:10px 0 8px}
.row{display:grid;grid-template-columns:84px auto 78px;gap:10px;align-items:center;font-size:14px;margin-top:6px}
.row b,td{font-variant-numeric:tabular-nums;text-align:right}
.track{background:#f0f2f1;height:12px;border-radius:2px}
.bar{height:100%;background:#186e66;border-radius:2px}.mfixture{background:#9270b5}.m16{background:#cf6b32}
.scroll{overflow-x:auto;padding:6px 16px}table{border-collapse:collapse;width:100%;white-space:nowrap}
th,td{padding:9px 12px;text-align:right}td:first-child,th:first-child{text-align:left}
td{font-size:14px;border-top:1px solid #e6eae8}.block td{border-top:2px solid #bdcdc7}
details{margin:16px 0}summary{cursor:pointer;font-weight:600}
footer{border-top:1px solid #bdcdc7;margin-top:32px;padding-top:16px;font-size:14px}
@media(max-width:750px){main{padding:22px 14px}.pair{grid-template-columns:1fr}article{padding:16px}.row{gap:6px}}
@media print{.panel{display:block!important;break-inside:avoid}label{display:none}body{background:white}main{padding:0}
.bar{print-color-adjust:exact}.group{padding:3px 0}}
"""


def card(rows, tables, col, fmt, maximum):
    parts = [f"<article><h3>{'One table' if tables == 1 else 'Eight tables'}</h3>"]
    for n in (8, 128, 1024, 4000):
        parts.append(f'<div class="group"><span class="small">{n:,} connections</span>')
        for mode in ("rust", "fixture", "16"):
            v = float(rows["balanced", f"t{tables}-c{n}", mode][col])
            parts.append(f'<div class="row"><span>{NAMES[mode]}</span><div class="track">'
                         f'<div class="bar m{mode}" style="width:{100*v/maximum:.2f}%"></div></div>'
                         f'<b>{fmt.format(v)}</b></div>')
        parts.append("</div>")
    return "".join(parts)+"</article>"


def table(title, header, records):
    parts = [f'<h2>{title}</h2><div class="scroll"><table><thead><tr>']
    parts.extend(f"<th>{c}</th>" for c in header)
    parts.append("</tr></thead><tbody>")
    for start, values in records:
        parts.append('<tr class="block">' if start else "<tr>")
        parts.extend(f"<td>{v}</td>" for v in values)
        parts.append("</tr>")
    return "".join(parts)+"</tbody></table></div>"


def render(out):
    with (out/"summary.csv").open() as f:
        rows = {(r["suite"], r["case"], r["mode"]): r for r in csv.DictReader(f)}
    with (out/"trials.csv").open() as f:
        trials = list(csv.DictReader(f))
    base = [r for r in trials if r["suite"] == "balanced"]
    wins = sum(int(r["faster"]) for k, r in rows.items() if k[0] == "balanced" and k[2] == "16")
    n = len(base)//3
    css = CSS+"".join(f"#t{i}:checked~.p{i}{{display:block}}" for i in range(len(METRICS)))
    html = [f"""<!doctype html><html lang="en"><meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>KVM benchmark · TCP GET throughput and latency</title><style>{css}</style><main>
<header><div class="eyebrow">uring-kv &nbsp; / &nbsp; KVM · Linux 7.3.0-27-generic</div>
<h1>Where should the index search run?</h1>
<p>Rust delivered more on-time GETs than the wider eBPF search in <b>{n-wins} of {n}</b> paired trials.
Both used the same Rust search logic, immutable files, TCP server and load generator.</p></header>
<h2>One workload, three search paths</h2>
<p>The eBPF labels give the maximum lookups per entry. The worker takes ready requests without
waiting to fill the batch. Each bar shows the median of six runs at a ceiling of 700,000 GETs/s.</p>"""]
    for i, (_, label, *_) in enumerate(METRICS):
        html.append(f'<input type="radio" name="metric" id="t{i}" class="toggle" {"checked" if not i else ""}>'
                    f'<label for="t{i}">{label}</label>')
    for i, (col, _, title, fmt, direction) in enumerate(METRICS):
        maximum = max(float(v[col]) for k, v in rows.items() if k[0] == "balanced")
        html.append(f'<section class="panel p{i}"><div class="metric"><strong>{title}</strong>'
                    f'<span class="small">{direction}</span></div><div class="pair">')
        html.extend(card(rows, t, col, fmt, maximum) for t in (1, 8))
        html.append("</div></section>")
    html.append("""<p>Both p99s include late answers. A silent refusal has no latency sample.
The submission clock includes client pacing. The wire clock starts with the first client write.
The query CPU estimate includes polling. Ring entries include the separate payload path.</p>""")
    summary = []
    for case, label in [("few", "1 table · 8"), ("mixed", "1 table · 128"), ("many", "1 table · 4,000"),
                        ("deep", "8 tables · 128"), ("many-deep", "8 tables · 4,000"),
                        ("light", "1 table · 50k/s"),
                        ("light-deep", "8 tables · 50k/s"),
                        ("misses", "1 table · misses"), ("deep-misses", "8 tables · misses")]:
        for mode in ["rust", "16", "group", "hash", "redis"]:
            r = rows.get(("extra", case, mode))
            if not r:
                continue
            def value(k, digits=0):
                return f"{float(r[k]):,.{digits}f}" if r[k] else "—"
            summary.append((mode == "rust", [label if mode == "rust" else "", NAMES[mode],
                    value("sent_s"), value("timely_s"), value("answer_p99_us"), value("wire_p99_us"),
                    value("silent_pct", 2), value("helper_calls_get", 2) if mode in ("16", "group") else "—"]))
    if summary:
        html.append(table("Separate controls and grouped submissions",
            ["Workload", "Path", "Sent/s", "On time/s", "P99 µs", "Wire µs", "Silent %", "Calls/GET"], summary))
        html.append("""<p>Each figure is the median of four follow-up trials using 128 connections unless marked otherwise.
The calls column counts BPF calls to submit search reads. Grouping submits all ready reads together.
Hash and Redis serve the same keys and values without an LSM. The all-miss cases omit payload I/O.</p>""")
    html.append("""<footer>AMD Ryzen 9 5900HX · 16 pinned vCPUs · five server cores · six generators on three
other cores · warm ext4 · guest loopback · 4,096 keys · 4 KiB values · 5% target misses unless specified ·
2 ms client deadline · 700 µs server admission target. All data is embedded in this file.</footer></main></html>""")
    (out/"index.html").write_text("\n".join(html))


if __name__ == "__main__":
    render(Path(sys.argv[1]))
