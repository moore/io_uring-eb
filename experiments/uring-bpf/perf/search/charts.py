#!/usr/bin/env python3
"""Generate an offline comparison from the six checked sweeps."""
import csv
from pathlib import Path
import sys

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from report import CSS, table

WIDTHS = (1, 2, 4, 8, 16)
DRIVERS = {"rust": ("Rust", "#405b88"), "base": ("eBPF control", "#ba571d"),
           "tuned": ("Tuned eBPF", "#007365")}
METRICS = {"ns": ("Time", "µs", 1000, 2), "cycles": ("Cycles", "cycles", 1, 0),
           "instructions": ("Instructions", "retired instructions", 1, 0),
           "l2_misses": ("L2 misses", "demand L2 misses", 1, 1),
           "entries": ("Kernel entries", "io_uring_enter calls", 1, 3)}
STYLE = """
header p{font-size:17px}.legend{display:flex;gap:18px;flex-wrap:wrap;font-weight:600;font-size:14px}
.legend span:before{content:'■';margin-right:6px}svg{display:block;width:100%;height:auto}
text{fill:#486366;font-size:13px;font-variant-numeric:tabular-nums}
th{text-transform:none;font-size:13px;letter-spacing:0}td b{color:#00695d}
article{padding:17px 14px 10px}article h3{margin-left:6px}
.panel h2{font-size:20px;margin:16px 0 8px}.panel{margin-top:16px}
label{padding:7px 11px}.fine{font-size:14px;color:#466064}
@media(max-width:750px){td,th{padding:7px 9px}.scroll{padding:4px}.legend{gap:10px}}
"""


def read(out, name):
    with (out / f"{name}.csv").open() as f:
        for r in csv.DictReader(f):
            yield (r["suite"].rsplit("-", 1)[-1], int(r["tables"]), int(r["width"]),
                   int(r["probes"] or 0), r["variant"]), r


def plot(data, tables, unit):
    high = max(v for vals in data.values() for v in vals)
    step = next(y for x in [.01, .1, 1, 10, 100, 1000, 10000] for y in (x, 2*x, 3*x, 5*x, 8*x)
                if y * 4 >= high)
    name = "One table" if tables == 1 else "Eight tables"
    tags = [f'<article><h3>{name}</h3><svg role="img" viewBox="0 0 460 245" '
            f'aria-label="{name}, {unit} per lookup by batch width. Exact numbers follow.">']
    for i in range(5):
        y = 201 - 45*i
        tags.append(f'<path d="M61 {y}H437" stroke="#dce5e5"/>'
                    f'<text x="52" y="{y+4}" text-anchor="end">{i*step:,g}</text>')
    for i, w in enumerate(WIDTHS):
        tags.append(f'<text x="{61+94*i}" y="222" text-anchor="middle">{w}</text>')
    tags.append('<text x="249" y="242" text-anchor="middle">Lookups per batch</text>')
    for driver, (label, color) in DRIVERS.items():
        points = [(61 + 94*i, 201 - 45*v/step) for i, v in enumerate(data[driver])]
        line = " ".join(f"{x},{y:.2f}" for x, y in points)
        tags.append(f'<polyline points="{line}" fill="none" stroke="{color}" stroke-width="2.8" '
                    f'stroke-dasharray="{"6 4" if driver=="base" else "none"}"/>')
        for (x, y), val, w in zip(points, data[driver], WIDTHS):
            tags.append(f'<circle cx="{x}" cy="{y:.2f}" r="4" fill="{color}" stroke="white">'
                        f'<title>{label}, width {w}, {val:,.3f} {unit}</title></circle>')
    return "".join(tags) + "</svg></article>"


def switches(name, options):
    return "".join(f'<input class="toggle" type="radio" name="{name}" id="{k}" '
                   f'{"checked" if i==0 else ""}><label for="{k}">{label}</label>'
                   for i, (k, label) in enumerate(options.items()))


def render(out):
    rows = dict(read(out, "summary"))
    pairs = {(*k, r["baseline"], r["metric"]): r for k, r in read(out, "paired")}
    style = STYLE + "".join(f"#{cfg}:checked~#{k}:checked~.panel.{cfg}.{k}{{display:block}}"
                            for cfg in ("file", "ring") for k in METRICS)
    parts = [f"""<!doctype html><html lang="en"><meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>Rust and eBPF · LSM search cost</title><style>{CSS}{style}</style><main>
<header><div class="eyebrow">KVM · UKVLSM1 · Cache-hot reads</div><h1>Cost per lookup</h1>
<p>Both paths read index pages through io_uring and confirm candidate keys.
Rust chooses the next read in userspace. The eBPF control handles one start or completion
per callback. Tuned eBPF handles up to 16, including reads that finish immediately.</p></header>
<div class="small">Registered descriptors on both sides</div>""",
             switches("config", {"ring": "File and ring", "file": "File only"}),
             '<div style="margin-top:12px" class="small">Measure per lookup</div>',
             switches("metric", {k: v[0] for k, v in METRICS.items()}),
             '<p class="legend">' + "".join(f'<span style="color:{c}">{label}</span>'
                                            for label, c in DRIVERS.values()) + '</p>']
    for config, suffix in [("ring", "-file-ring"), ("file", "-file")]:
        for col, (_, unit, divisor, precision) in METRICS.items():
            parts.append(f'<section class="panel {config} {col}"><strong>{unit} per lookup</strong>'
                         '<div class="pair">')
            records = []
            for t in (1, 8):
                data = {name: [float(rows["main", t, w, 0, name+suffix][col])/divisor
                               for w in WIDTHS] for name in DRIVERS}
                parts.append(plot(data, t, unit))
                for i, w in enumerate(WIDTHS):
                    def change(ref):
                        p = pairs["main", t, w, 0, "tuned"+suffix, ref+suffix, col]
                        val = float(p["median_pct"])
                        label = f"{val:+.1f}%" if abs(val) >= .05 else "0.0%"
                        return f"<b>{label}</b>" if val < -.05 else label
                    records.append((i == 0, [t, w, *(f"{data[d][i]:,.{precision}f}" for d in DRIVERS),
                                             change("rust"), change("base")]))
            parts.append("</div>" + table("Medians and paired changes",
                         ["Tables", "Width", "Rust", "Control", "Tuned", "Tuned vs Rust",
                          "Tuned vs control"], records) + "</section>")
    parts.append("""<p class="fine">Each chart has its own vertical scale. Changes are medians of
six matched pairs. A negative value means tuned eBPF used less of the selected measure.
Each trial ran 40,960 searches, including 5% misses. At widths above one, time per lookup
measures amortized batch cost. All eBPF variants enter the kernel once per batch.</p>""")

    def us(suite, t, w, variant):
        return f'{float(rows[suite, t, w, 0, variant]["ns"])/1000:.3f}'

    records = []
    for t in (1, 8):
        for w in (1, 16):
            for engine, title in [("rust", "Rust"), ("tuned", "Tuned eBPF")]:
                records.append((engine == "rust", [t, w, title, *[
                    us("register", t, w, engine+suffix) for suffix in ("", "-file", "-buf", "-both")]]))
    parts.append(table("File and buffer registration · µs per lookup",
                       ["Tables", "Width", "Driver", "Neither", "File", "Buffers", "Both"], records))
    parts.append('<p class="fine">Eight repeats with the ordinary ring descriptor. Buffers are '
                 'the 4 KiB index page and 264-byte candidate area for each lane.</p>')
    records = []
    for t in (1, 8):
        for w in (1, 16):
            for suite in ("main", "repeat", "misses"):
                delta = pairs[suite, t, w, 0, "tuned-file-ring", "rust-file-ring", "ns"]
                records.append((suite == "main", [t, w, {"main": "Main", "repeat": "Longer repeat",
                    "misses": "All misses"}[suite], us(suite, t, w, "rust-file-ring"),
                    us(suite, t, w, "tuned-file-ring"), f'{float(delta["median_pct"]):+.1f}%',
                    f'{delta["lower"]} / {delta["repeats"]}']))
    parts.append(table("Across boots · µs per lookup",
                       ["Tables", "Width", "Sweep", "Rust", "Tuned", "Change", "Tuned faster"], records))
    parts.append("""<footer>Each sweep ran in its own VM. The repeat used 65,536 lookups per trial.
The main, repeat and all-miss comparisons here register the file and ring on both sides.
Timing excludes VM and driver setup, fixture construction, warmup and verification.
Counters include guest kernel and userspace work on the issuing thread.
The search stops at a value offset or a miss. No payload transfer, server or network traffic.
All chart data is embedded in this file.</footer></main></html>""")
    (out / "index.html").write_text("".join(parts))


if __name__ == "__main__":
    render(Path(sys.argv[1]))
