#!/usr/bin/env python3
"""Plot verified 100 ms start cohorts and concurrent control observations."""
import argparse
from pathlib import Path
from statistics import median

from admission_report import audit
from plot import INK, MUTED, LEFT, RIGHT, WIDTH, line, series, text, write

GREEN = "#00796b"
BLUE = "#315995"
ORANGE = "#ad451c"
GREY = "#688197"


def rollup(trial):
    """Match each control window to the bin containing its midpoint."""
    bins = trial["bins"]
    windows = [[] for _ in bins]
    for w in trial["server"]["control_windows"]:
        i = (w["end_us"] - w["elapsed_us"] // 2)//100000
        if 0 <= i < len(bins):
            windows[i].append(w)
    for b, rows in zip(bins,windows):
        duration = sum(w["elapsed_us"] for w in rows)
        exits = sum(w["exits"] for w in rows)
        occupancy = sum(w["area_twice_us"] for w in rows)/2
        yield dict(ms=b["start_ms"], offered=b["load"], goodput=b["goodput"],
                   limit=sum(w["elapsed_us"]*w["limit"] for w in rows)/duration if duration else None,
                   estimate=occupancy/exits if exits else None)


def curves(folder):
    data = {"splice":[], "batch":[]}
    target = None
    for t in audit(folder):
        if t["mode"] == "adaptive" and t["case"] == "sweep":
            value = t["server"]["controller"]["target_us"]
            if target is not None and value != target:
                raise ValueError("different latency targets")
            target = value
            data[t["path"]].append(list(rollup(t)))
    counts = [len(v) for v in data.values()]
    if not target or counts[0] != counts[1]:
        raise ValueError("expected paired sweep trials")
    def typical(rows):
        return {k:median(v for r in rows if (v:=r[k]) is not None) for k in rows[0]}
    return {k:[typical(rs) for rs in zip(*vs)] for k,vs in data.items()}, target, counts[0]


def draw(folder):
    data, target, n = curves(folder)
    title = "One latency target, two different limits"
    c = ['<svg xmlns="http://www.w3.org/2000/svg" width="1080" height="984" '
         'viewBox="0 0 1080 984" font-family="DejaVu Sans, sans-serif">',
         f"<title>{title}</title>", '<rect width="100%" height="100%" fill="white"/>',
         text(36,52,title,33,700,INK),
         text(38,88,f"{target} µs mean server target   ·   2 ms client deadline   ·   Median of {n} trials per path   ·   One shared CPU",18)]
    modes = (("splice",BLUE,"Splices"), ("batch",GREEN,"Buffered and grouped"))
    for x,(_,color,label) in zip((40,226),modes):
        c += [line(x,127,x+37,127,color,5), text(x+49,133,label,18,650,color)]
    c += [line(575,127,615,127,GREY,3,"9,5"),text(626,133,"Scheduled rate",18,500,GREY),
          line(831,127,871,127,ORANGE,3,"9,5"),text(881,133,"Target",18,500,ORANGE)]
    def x(ms):
        return LEFT + ms/4000*WIDTH
    for title,top,key,ticks in [
        ("Correct on-time GETs per second",198,"goodput",(0,50000,100000,150000)),
        ("Global limit for queued and active GETs",442,"limit",(0,32,64,96,128)),
        ("Estimated mean time from admission to exit",682,"estimate",(0,250,500,750,1000)),
    ]:
        def y(v):
            return top+158*(1-v/ticks[-1])
        c.append(text(36,top-22,title,20,700,INK))
        c.append(f'<rect x="{x(2000)}" y="{top}" width="{WIDTH/4}" height="158" fill="#f1f5f9"/>')
        for v in ticks:
            label = f"{v//1000}k" if key=="goodput" and v else f"{v} µs" if key=="estimate" and v else v
            c += [line(LEFT,y(v),RIGHT,y(v)),text(LEFT-13,y(v)+6,label,15,400,MUTED,"end")]
        for ms in range(0,4001,500):
            c.append(line(x(ms),top,x(ms),top+158,"#e5eaef"))
            if key == "estimate":
                c.append(text(x(ms),top+186,f"{ms/1000:g}",15,400,MUTED,"middle"))
        if key == "goodput":
            for b in data["batch"]:
                rate = b["offered"]
                if b["ms"] % 500 == 0:
                    c.append(line(x(b["ms"]),y(rate),x(b["ms"]+500),y(rate),GREY,3,"8,5"))
                    if b["ms"]:
                        prev = data["batch"][b["ms"]//100-1]["offered"]
                        c.append(line(x(b["ms"]),y(prev),x(b["ms"]),y(rate),GREY,2,"8,5"))
        if key == "estimate":
            c.append(line(LEFT,y(target),RIGHT,y(target),ORANGE,2.5,"9,5"))
        for mode,color,_ in modes:
            pts = [(x(b["ms"]+50),y(b[key])) for b in data[mode]]
            c.extend(series(pts,color,width=3.3))
            for px,py in pts[::5]:
                c.append(f'<circle cx="{px:.1f}" cy="{py:.1f}" r="3" fill="{color}"/>')
    c += [text(570,897,"Elapsed seconds",17,600,INK,"middle"),
          text(36,937,"Shaded interval shows the 150k/s peak. Each point spans 100 ms. Under light demand, the limit can stay high.",16),
          text(36,964,"Occupancy sampling can miss very short jobs. The client independently times and verifies every reply.",16)]
    write(c,folder/"feedback.svg")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("sweep", type=Path)
    draw(parser.parse_args().sweep)
