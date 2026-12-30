"""Offline plots for the three-way KVM comparison. The HTML embeds every number."""
from collections import defaultdict
from math import ceil
from statistics import median

from report import CSS, METRICS, table

MODES = {"rust": "Rust", "checkpoint": "Old eBPF", "group": "New eBPF"}
CONNECTIONS = (8, 128, 1024, 4000)
LAYOUTS = {1: "One table", 8: "Eight tables"}
FIELDS = [
    ("timely_s", "On time", "Verified GETs per second within the 2 ms deadline", "{:,.0f}", "Higher is better"),
    *METRICS[1:5],
    ("late_pct", "Late", "Replies past the deadline as a share of sends", "{:.2f}%", "Lower is better"),
    ("answered_s", "All replies", "Verified replies per second, including late ones", "{:,.0f}", "Higher is better"),
]
EXTRA = """
th{text-transform:none;letter-spacing:.025em;font-size:13px}
.work{display:none}.work h2{font-size:18px;margin-top:18px}
#wcycles:checked~.cycles,#winstructions:checked~.instructions,#wl2_misses:checked~.l2_misses,#wns:checked~.ns{display:block}
@media print{.work{display:block!important;break-inside:avoid}}
main{max-width:1100px}h1{max-width:950px}.pair{margin:15px 0 10px}
.row{grid-template-columns:78px auto 74px}.mrust{background:#516886}.mcheckpoint{background:#c96734}
.mgroup{background:#007565}.highlight{font-size:30px;font-weight:700;letter-spacing:-.03em;
font-variant-numeric:tabular-nums;margin-top:6px}
.up{color:#006b5e}.down{color:#9c411c}article strong{font-variant-numeric:tabular-nums}
.fine{font-size:14px;color:#466064;max-width:910px}table{margin:4px 0}
.dots{display:block;position:relative;margin:auto;width:180px;height:23px;background:#f2f4f3;border-radius:4px}
.dots:before{content:"";position:absolute;left:50%;height:100%;border-left:1px solid #718484}
.dots i{position:absolute;width:7px;height:7px;transform:translateX(-50%);border-radius:50%;background:currentColor}
header p{max-width:920px}.group{padding-bottom:13px}.metric strong{font-size:17px}
@media(max-width:750px){.row{grid-template-columns:74px auto 66px}label{padding:7px 9px}th,td{padding:7px 9px}
.highlight{font-size:26px}.scroll{padding:4px 6px}}"""


def delta(value, lower=False):
    gain = -value if lower else value
    color = "up" if gain > 0 else "down" if gain < 0 else ""
    return f'<b class="{color}">{value:+.1f}%</b>'


def spread(values, scale):
    text = ", ".join(f"{v:+.2f}%" for v in values)
    dots = [f'<span class="dots" role="img" aria-label="{text}" title="{text}">']
    for n, v in enumerate(values):
        color = "up" if v > 0 else "down"
        dots.append(f'<i class="{color}" style="left:{50+50*v/scale:.2f}%;top:{1+7*(n%3)}px"></i>')
    return "".join(dots) + "</span>"


def fixed_work(lookups):
    samples = defaultdict(dict)
    for r in lookups:
        key = (r["tables"], r["width"], r["comparisons"], r["scope"], r["mode"])
        samples[key][r["seed"]] = r

    def cost(key, metric):
        by_path = {m: {s: r[metric] for s, r in samples[(*key, m)].items()} for m in MODES}
        def change(base):
            return median(100 * (v / by_path[base][s] - 1) for s, v in by_path["group"].items())
        fmt = "{:.1f}" if metric == "l2_misses" else "{:,.0f}"
        return [*(fmt.format(median(values.values())) for values in by_path.values()),
                delta(change("checkpoint"), lower=True), delta(change("rust"), lower=True)]

    metrics = [("cycles", "Cycles"), ("instructions", "Instructions"), ("l2_misses", "L2 misses"),
               ("ns", "Time in ns, counters off")]
    html = ["""<h2>What did the lookup itself cost?</h2>
<p>These separate tests replay identical keys and read requests on CPU 2. Each trial checks
40,960 results after warm-up. The interval ends at the value offset or miss and excludes TCP,
payload reads and client pacing. A batch holds independent lookups. Lower cost is better.</p>"""]
    headings = [*MODES.values(), "New vs old", "New vs Rust"]
    for metric, label in metrics:
        checked = "checked" if metric == "cycles" else ""
        html.append(f'<input type="radio" name="cost" id="w{metric}" class="toggle" {checked}>'
                    f'<label for="w{metric}">{label}</label>')
    for metric, label in metrics:
        scope = "off" if metric == "ns" else "task"
        data = [(w == 1, [t, w, *cost((t, w, None, scope), metric)])
                for t in LAYOUTS for w in (1, 2, 4, 8, 16)]
        title = "Nanoseconds per lookup with counters off" if metric == "ns" else label + " per lookup"
        html.append(f'<section class="work {metric}">' +
                    table(title, ["Tables", "Batch", *headings], data) + "</section>")
    html.append("""<p class="fine">The CPU counters include user and kernel execution. L2 misses combine
instruction and data requests. Time comes from a separate run with counters disabled.</p>
<h2>Same two reads, different search depth</h2>
<p>Each key below needs one index page and one candidate read. Changing its position changes
the number of comparisons. Each batch contains 16 lookups.</p>""")
    rows = [(False, [n, *cost((1, 16, n, "task"), "instructions")]) for n in (1, 3, 6, 8, 10)]
    html.append(table("Instructions per lookup", ["Comparisons", *headings], rows))
    def slope(mode):
        def midpoint(n):
            values = samples[1, 16, n, "task", mode].values()
            return median(v["instructions"] for v in values)
        return (midpoint(10) - midpoint(1)) / 9
    html.append(f"""<p>The increase between one comparison and ten averages
<strong>{slope("checkpoint"):.0f} instructions per extra comparison</strong> in the old eBPF code,
<strong>{slope("group"):.0f}</strong> with unrolling and <strong>{slope("rust"):.0f}</strong> in Rust.
The new code no longer saves and restores the cursor between probes on the same page.</p>""")
    return "".join(html)


def render(rows, pairs, lookups):
    data = defaultdict(dict)
    for row in rows:
        data[row["case"], row["mode"]][row["seed"]] = row

    def mid(name, mode, key):
        return median(r[key] for r in data[name, mode].values())

    def changes(name, base):
        return [100 * (r["timely_s"] / data[name, base][seed]["timely_s"] - 1)
                for seed, r in sorted(data[name, "group"].items())]

    grouped = {(r["case"], r["baseline"]): r for r in pairs}
    css = CSS + EXTRA + "".join(f'#t{i}:checked~.p{i}{{display:block}}' for i in range(len(FIELDS)))
    html = [f"""<!doctype html><html lang="en"><meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>Unrolling the eBPF page search · KVM TCP results</title><style>{css}</style><main>
<header><div class="eyebrow">uring-kv &nbsp; / &nbsp; KVM &nbsp; / &nbsp; end-to-end TCP</div>
<h1>Unrolling the eBPF page search</h1>
<p>The old eBPF program saved its position between comparisons. The new one checks
up to ten entries on the same page in one call. Both process up to 16 independent
lookups per kernel entry. The Rust baseline makes search decisions in the server thread.</p></header>
<h2>Change in on-time GETs per second</h2><div class="pair">"""]
    groups = {t: [f"t{t}-c{c}" for c in CONNECTIONS] for t in LAYOUTS}
    prev = {case: changes(case, "checkpoint") for cases in groups.values() for case in cases}
    scale = 5 * ceil((1 + max(abs(v) for vals in prev.values() for v in vals)) / 5)
    for t, cases in groups.items():
        vs_old = [v for name in cases for v in prev[name]]
        vs_rust = [v for name in cases for v in changes(name, "rust")]
        html.append(f"""<article><div class="small">{LAYOUTS[t]} · new vs old eBPF</div>
<div class="highlight">{delta(median(vs_old))}</div>
New eBPF was faster in <strong>{sum(v > 0 for v in vs_old)} of {len(vs_old)}</strong> pairs.
<br>Compared with Rust, the median change was <strong>{median(vs_rust):+.1f}%</strong>.</article>""")
    html.append("""</div><p class="fine">Each pair shares a file layout, connection count and seed. Percentages
are medians of the individual changes across four connection counts and six seeds.</p>
<h2>Compare the three search paths</h2>
<p>Each file contains 4,096 records with 4 KiB values. The clients request 5% misses and share
a 700,000 GET/s ceiling. Each bar starts at zero and shows the median of six runs.</p>""")
    for i, (_, label, *_) in enumerate(FIELDS):
        html.append(f'<input type="radio" name="metric" id="t{i}" class="toggle" {"checked" if not i else ""}>'
                    f'<label for="t{i}">{label}</label>')
    for i, (key, _, title, fmt, hint) in enumerate(FIELDS):
        maxval = max(mid(c, m, key) for c in prev for m in MODES) or 1
        html.append(f'<section class="panel p{i}"><div class="metric"><strong>{title}</strong>'
                    f'<span class="small">{hint}</span></div><div class="pair">')
        for t, cases in groups.items():
            html.append(f"<article><h3>{LAYOUTS[t]}</h3>")
            for connections, name in zip(CONNECTIONS, cases, strict=True):
                html.append(f'<div class="group"><span class="small">{connections:,} connections</span>')
                for mode, label in MODES.items():
                    v = mid(name, mode, key)
                    html.append(f'<div class="row"><span>{label}</span><div class="track">'
                                f'<div class="bar m{mode}" style="width:{100*v/maxval:.3f}%"></div></div>'
                                f'<b>{fmt.format(v)}</b></div>')
                html.append("</div>")
            html.append("</article>")
        html.append("</div></section>")
    html.append("""<p class="fine">Answer p99 includes pacing before the first write. Wire p99 starts
at the first write. Both include verified late replies. Unanswered requests are shown separately.
Query CPU includes polling and the value read.</p>""")

    observations = []
    for t, cases in groups.items():
        for count, case in zip(CONNECTIONS, cases, strict=True):
            old, rust = (grouped[case, m] for m in ("checkpoint", "rust"))
            observations.append((count == 8, [
                LAYOUTS[t], f"{count:,}", delta(old["paired_pct"]), spread(prev[case], scale),
                f'{old["faster"]}/6', delta(rust["paired_pct"]), f'{rust["faster"]}/6']))
    html.append(table("Consistency across seeds",
                      ["File", "Connections", "vs old", "Six changes vs old", "Wins", "vs Rust", "Wins"],
                      observations))
    html.append(f"""<p class="fine">Each dot is one paired change in on-time GETs/s. The center line marks zero.
The scale spans −{scale}% to +{scale}%. Hover over the dots to see the six changes in seed order.</p>""")
    controls = []
    for scenario, label in (("light", "50k/s, mixed"), ("misses", "700k/s, all misses")):
        for t, name in LAYOUTS.items():
            case = f"{scenario}-t{t}"
            for mode, engine in MODES.items():
                controls.append((mode == "rust", [f"{label} · {name.lower()}" if mode == "rust" else "",
                                 engine, *(fmt.format(mid(case, mode, key))
                                           for key, _, _, fmt, _ in FIELDS[:5])]))
    html.append(table("Controls at 128 connections",
                      ["Ceiling and workload", "Path", "On time/s", "Answer p99 µs", "Wire p99 µs", "No reply", "CPU µs"],
                      controls))
    html.append(fixed_work(lookups))
    html.append("""<footer>AMD Ryzen 9 5900HX · Linux 7.3.0-27-generic · warm ext4 in KVM · loopback TCP<br>
TCP used one receiver, one query thread, three writers and six generators. Each TCP run warmed
up for 1.2 s and measured for 1.2 s with a 2 ms deadline and counters disabled. This file embeds its data.</footer></main></html>""")
    return "\n".join(html)
