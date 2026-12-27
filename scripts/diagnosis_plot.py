#!/usr/bin/env python3
"""Draw the two clock interventions from a verified clock/summary.csv."""
import argparse
from math import ceil
from pathlib import Path

from plot import INK, MUTED, line, series, text, write
from summarize import read
from diagnosis_report import clock_cost

TEAL, BLUE, RED = "#007570", "#345b98", "#b3441f"


def draw(folder):
    data = {r["mode"]: r for r in read(folder/"summary.csv")}
    probe = [data["probe-poll"]] + [data[f"probe-{n}-clocks"] for n in (2,4,6)]
    title = "The cost of checking time on this host"
    c = ['<svg xmlns="http://www.w3.org/2000/svg" width="1080" height="935" '
         'viewBox="0 0 1080 935" font-family="DejaVu Sans, sans-serif">',
         f"<title>{title}</title>", '<rect width="100%" height="100%" fill="white"/>',
         text(36,48,title,32,700,INK),
         text(38,83, f"Resident 4 KiB values   ·   300k scheduled GETs/s   ·   2 ms deadline   ·   Median of {probe[0]['repeats']} runs",18),
         text(36,135,"1   Add unused clock reads to a simple in-memory TCP server",22,700,INK)]
    for left, metric, caption, color in [
        (106,"cpu_us_per_reply","Server CPU per completed reply",BLUE),
        (632,"goodput","Correct on-time GETs per second",TEAL),
    ]:
        cpu = metric.startswith("cpu")
        step = 5 if cpu else 30000
        maximum = max(step, ceil(max(r[metric] for r in probe)/step)*step)
        c.append(text(left-14,177,caption,17,700,INK))
        def y(v):
            return 372 - 150*v/maximum
        for i in range(5):
            v = maximum*i/4
            c.append(line(left,y(v),left+380,y(v)))
            label = f"{v:g} µs" if cpu else f"{v/1000:g}k"
            c.append(text(left-10,y(v)+5,label if v else "0",14,400,MUTED,"end"))
        pts = [(left+38+i*101,y(r[metric])) for i,r in enumerate(probe)]
        c.extend(series(pts,color,"tight"))
        for i,((x,yy),r) in enumerate(zip(pts,probe)):
            label = f"{r[metric]:.2f} µs" if cpu else f"{r[metric]:,.0f}"
            c.append(text(x,yy-15,label,15,700,color,"middle"))
            c.append(text(x,397,2*i,16,400,INK,"middle"))
        c.append(text(left+190,427,"Extra time reads per GET",16,400,MUTED,"middle"))

    c.append(text(36,488,"2   Reduce clock reads in the prototype",22,700,INK))
    c.append(text(38,523,"Correct on-time GETs/s under the same client limit of four live requests per stream",17))
    colors = [("",BLUE,"All timestamps"), ("-policy",TEAL,"Deadline checks only"),
              ("-turn",RED,"One time per poll cycle*")]
    for i,(_,color,label) in enumerate(colors):
        x = [40,331,675][i]
        c.extend([line(x,564,x+29,564,color,15), text(x+41,570,label,16,700,color)])
    names = [("splice","Original splices"), ("buffer","Buffered send"),
             ("ram-writev","RAM + writev"), ("batch-no-probe","Buffered batch")]
    maximum = max(data[key+s]["high"] for key,_ in names for s,_,_ in colors)
    for i,(key,label) in enumerate(names):
        middle = 622+68*i
        c.append(text(40,middle+6,label,17,700,INK))
        for j,(suffix,color,_) in enumerate(colors):
            y0 = middle+18*(j-1)
            rate = data[key+suffix]["goodput"]
            end = 230+693*rate/maximum
            c.append(line(230,y0,end,y0,color,13))
            c.append(text(end+10,y0+5,f"{rate:,.0f}",15,700,color))
    c.append(text(36,879,"* Diagnostic only. A timestamp reused across the poll cycle can miss a deadline that expires during I/O.",16))
    c.append(text(36,907,"The client keeps its own precise deadline in every run. Skipped, dropped and late requests earn no credit.",16))
    write(c,folder/"clock.svg")


def prediction(clock, holdout):
    baseline = next(r["cpu_us_per_reply"] for r in read(clock/"summary.csv") if r["mode"] == "lmdb")
    cost = next(r["median_ns"] for r in clock_cost(read(clock.parent/"clock-cost.csv"))
                if r["readers"] == 5) / 1000
    data = {r["mode"]: r for r in read(holdout/"summary.csv")}
    title = "How six extra time reads affect LMDB over TCP"
    c = ['<svg xmlns="http://www.w3.org/2000/svg" width="1000" height="428" '
         'viewBox="0 0 1000 428" font-family="DejaVu Sans, sans-serif">',
         f"<title>{title}</title>", '<rect width="100%" height="100%" fill="white"/>',
         text(34,48,title,30,700,INK),
         text(35,81,"Same LMDB adapter and 4 KiB values. Only the number of unused time reads changes.",18),
         text(35,129,"Extra reads per GET",16,700,INK),
         text(250,129,"On-time GETs/s",16,700,TEAL),
         text(788,129,"Measured",16,700,TEAL,"end"),
         text(958,129,"Predicted",16,700,BLUE,"end")]
    maximum = max(r["goodput"] for name,r in data.items() if name.startswith("lmdb"))
    for i, n in enumerate((0, 2, 4, 6)):
        r = data[f"lmdb-{n}-clocks" if n else "lmdb"]
        y = 169 + 50*i
        value = r["goodput"]
        end = 250 + 421*value/maximum
        predicted = 1e6/(baseline+n*cost)
        c += [text(44,y+6,"0   (baseline)" if not n else n,19,600,INK),
              line(250,y,end,y,TEAL,22), text(788,y+7,f"{value:,.0f}",20,700,TEAL,"end"),
              text(958,y+7,f"{predicted:,.0f}",20,600,BLUE,"end")]
    c.append(text(35,376,f"Prediction uses the earlier {baseline:.2f} µs of CPU per reply plus {cost:.2f} µs per added clock read.",17))
    c.append(text(35,404,f"Median of {data['lmdb']['repeats']} all-hit trials per row   ·   2 ms deadline   ·   8 streams   ·   4 live GETs per stream",16))
    write(c,holdout/"prediction.svg")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("folder", type=Path)
    parser.add_argument("--holdout", type=Path)
    opts = parser.parse_args()
    draw(opts.folder)
    if opts.holdout:
        prediction(opts.folder, opts.holdout)
