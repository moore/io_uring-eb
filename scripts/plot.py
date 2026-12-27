#!/usr/bin/env python3
"""Draw the initial rate sweep and recovery from the measured CSVs (stdlib)."""
import argparse
from html import escape
from pathlib import Path
from statistics import median

from summarize import group, nearest, read

INK, MUTED, LINE = "#142938", "#485f6c", "#d5e1e6"
COLORS = {"wide":"#b3441f", "tight":"#007570"}
LEFT, RIGHT = 114, 1028
WIDTH = RIGHT - LEFT


def text(x, y, label, size=17, weight=400, color=MUTED, align="start"):
    return (f'<text x="{x:.1f}" y="{y:.1f}" font-size="{size}" font-weight="{weight}" '
            f'fill="{color}" text-anchor="{align}">{escape(str(label))}</text>')


def line(x1, y1, x2, y2, color=LINE, size=1, dash=""):
    style = f' stroke-dasharray="{dash}"' if dash else ""
    return (f'<line x1="{x1:.1f}" y1="{y1:.1f}" x2="{x2:.1f}" y2="{y2:.1f}" '
            f'stroke="{color}" stroke-width="{size}"{style}/>')


def series(points, color, marker=None, width=3.5):
    coords = " ".join(f"{x:.1f},{y:.1f}" for x,y in points)
    yield (f'<polyline points="{coords}" stroke="{color}" stroke-width="{width}" '
           'stroke-linejoin="round" fill="none"/>')
    if marker:
        for x,y in points:
            style = f'fill="white" stroke="{color}" stroke-width="3"'
            if marker == "tight":
                yield f'<circle cx="{x:.1f}" cy="{y:.1f}" r="5" {style}/>'
            else:
                yield f'<rect x="{x-5:.1f}" y="{y-5:.1f}" width="10" height="10" {style}/>'


def chart(title, height, repeats):
    sample = f"Median of {repeats} runs" if repeats > 1 else "Single run"
    c = [f'<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 1080 {height}" '
         f'width="1080" height="{height}" font-family="DejaVu Sans, sans-serif">',
         f'<title>{escape(title)}</title>',
         '<rect width="100%" height="100%" fill="white"/>',
         text(36,52,title,32,700,INK),
         text(38,87,f"Eight TCP streams on loopback   ·   4 KiB records   ·   2 ms deadline   ·   {sample}",18)]
    for case,x,n in [("tight",40,4),("wide",366,16)]:
        c.extend(series([(x,126),(x+37,126)],COLORS[case],case))
        c.append(text(x+51,132,f"Limit of {n} per stream",18,700,COLORS[case]))
    return c


def axes(c, title, top, height, ticks, label, xs):
    c.append(text(36,top-20,title,20,700,INK))
    def y(v):
        return top + height - height*v/ticks[-1]
    for v in ticks:
        c.append(line(LEFT,y(v),RIGHT,y(v)))
        c.append(text(LEFT-16,y(v)+6,label(v),16,400,MUTED,"end"))
    for x in xs:
        c.append(line(x,top,x,top+height,"#e9eef0"))
    return y


def write(c, path):
    path.write_text("\n".join(c+["</svg>",""]))


def sweep(folder, reps):
    rows = read(folder/"summary.csv")
    points = [r for r in rows if r["case"] in COLORS and 1 <= r["phase"] <= 7]
    ceiling = 60000 if max(r["high"] for r in points) <= 60000 else 100000
    c = chart("On-time lookups under increasing load", 998, reps)
    x = lambda v: LEFT + WIDTH*(v-20000)/80000
    ticks = [20,35,45,50,60,80,100]
    for name,title,top,h,levels,labels in [
        ("goodput","Correct on-time GETs per second",206,246,range(0,ceiling+1,10000 if ceiling==60000 else 20000),lambda v:f"{v//1000}k" if v else 0),
        ("p99_us","p99 latency of on-time GETs",530,132,range(0,2001,500),lambda v:f"{v/1000:g} ms"),
        ("timeout_pct","Share of GETs that timed out",739,132,range(0,101,25),lambda v:f"{v}%"),
    ]:
        y = axes(c,title,top,h,levels,labels,[x(v*1000) for v in ticks])
        for case,color in COLORS.items():
            data = [r for r in points if r["case"]==case]
            if name == "goodput":
                for r in data:
                    xx = x(r["load"])
                    c.append(line(xx,y(r["low"]),xx,y(r["high"]),color,2))
                    for v in (r["low"],r["high"]):
                        c.append(line(xx-6,y(v),xx+6,y(v),color,2))
            c.extend(series([(x(r["load"]),y(r[name])) for r in data if r[name] is not None],
                            color,case))
    for v in ticks:
        c.append(text(x(v*1000),900,f"{v}k",16,400,MUTED,"middle"))
    c.append(text((LEFT+RIGHT)/2,937,"Scheduled GETs per second",18,700,INK,"middle"))
    c.append(text(36,976,"Whiskers span the observed goodput range. Lines connect measured loads.",16))
    write(c,folder/"sweep.svg")


def recovery_plot(folder, reps):
    clients = group(read(folder/"client.csv"), "case", "rep")
    servers = group(read(folder/"server.csv"), "case", "rep")
    c = chart("Goodput and backlog through overload and recovery", 831, reps)
    c += [line(706,126,754,126,MUTED,3,"7 5"),text(768,132,"Scheduled rate",18,700)]
    x = lambda t: LEFT + WIDTH*t/20000
    ys = axes(c,"GETs per second",208,211,range(0,100001,25000),
              lambda v:f"{v//1000}k" if v else 0,[x(i*1000) for i in range(0,21,2)])
    yb = axes(c,"Queued and active requests at the server",504,190,range(0,129,32),
              str,[x(i*1000) for i in range(0,21,2)])
    previous = None
    for p in read(folder/"phases.csv"):
        if p["case"] != "wide" or p["rep"] != 1:
            continue
        xx = x(p["start_ms"])
        yy = ys(p["load"])
        if previous is not None:
            c.append(line(xx,previous,xx,yy,MUTED,2,"7 5"))
        c.append(line(xx,yy,x(p["start_ms"]+p["ms"]),yy,MUTED,2,"7 5"))
        previous = yy
    for case,color in COLORS.items():
        rates,backlog = [],[]
        for i in range(200):
            end = 100*(i+1)
            rate = median(clients[case,rep][i]["goodput"] for rep in range(1,reps+1))
            points = [nearest(servers[case,rep],end) for rep in range(1,reps+1)]
            count = median(p["queued"]+p["active"] for p in points)
            rates.append((x(end-50),ys(rate)))
            backlog.append((x(end),yb(count)))
        c.extend(series(rates,color,width=3))
        c.extend(series(backlog,color,width=3))
    for i in range(0,21,2):
        c.append(text(x(i*1000),724,i,16,400,MUTED,"middle"))
    c += [text((LEFT+RIGHT)/2,762,"Elapsed seconds",18,700,INK,"middle"),
          text(36,806,"100 ms intervals. The first 2 seconds are warmup. Offered load returns to 20k/s at 18 seconds.",16)]
    write(c,folder/"recovery.svg")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("folder", type=Path)
    opts = parser.parse_args()
    reps = len([r for r in read(opts.folder/"runs.csv") if r["case"]=="wide"])
    sweep(opts.folder,reps)
    recovery_plot(opts.folder,reps)
