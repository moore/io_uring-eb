"""Render a portable report. All tables are real HTML, even without JavaScript."""
import csv
from decimal import Decimal, ROUND_HALF_UP
from html import escape
from pathlib import Path
from statistics import median
import sys

NAMES = {
    "checkpoint": "Checkpoint", "buffered": "Buffered Rust",
    "first": "First pages locked", "locked": "Full index locked",
    "buffered+fences": "Directory", "locked+fences": "Directory + lock",
    "hash": "Hash index", "redis": "Redis 8.0.5", "ebpf": "eBPF",
    "fences": "Directory", "random-96": "Random · 96", "forget-96": "Forget · 96",
    "advisory-96": "Hints · 96", "random-96+fences": "Directory + random · 96",
    "advisory-96+fences": "Directory + hints · 96",
    "advisory-24+fences": "Directory + hints · 24"
}
PATTERNS = {
    "uniform": ("Uniform", "Hits are distributed over all 65,536 keys."),
    "skew": ("Skewed", "15 of every 16 hits on average come from a band of 4,096 keys. The rest sample the whole file."),
    "stable": ("Stable", "All hits come from the same band of 4,096 keys in both phases."),
    "shift": ("Changing", "Hits move to a disjoint band of 4,096 keys just as measurement starts."),
}
NAV = {
    "warm": "Warm TCP", "cache": "Cache policy", "disk": "Storage",
    "pair": "Two clients", "cores": "CPU & memory", "early": "Earlier builds"
}


def csv_rows(folder, name):
    with (folder / f"{name}.csv").open() as f:
        return list(csv.DictReader(f))


def num(x, digits=0):
    if x in ("", None):
        return "—"
    rounded = Decimal(str(x)).quantize(Decimal(1).scaleb(-digits), rounding=ROUND_HALF_UP)
    return f"{rounded:,.{digits}f}"


def pct(x):
    if 0 < float(x) < .01:
        return "&lt;0.01%"
    return num(x, 2) + "%"


def per_get(x):
    if 0 < float(x) < .001:
        return "&lt;0.001"
    return num(x, 3)


def delay(x):
    accent = "late" if float(x) > 2000 else ""
    return f'<span class="{accent}">{num(x)}</span>'


def bar(n, ceiling, kind):
    ratio = 100 * float(n) / ceiling if ceiling else 0
    return (f'<div class="bar {kind}"><span style="width:{ratio:.3f}%"></span>'
            f'<b>{num(n,1 if float(n)<100 else 0)}</b></div>')


def table(headers, rows):
    assert rows and all(len(r) == len(headers) for r in rows)
    head = "".join(f'<th scope="col">{h}</th>' for h in headers)
    body = ""
    for title, *cells in rows:
        td = "".join(f"<td>{c}</td>" for c in cells)
        body += f'<tr><th scope="row">{escape(title)}</th>{td}</tr>\n'
    return (f'<div class="scroll" tabindex="0"><table><thead><tr>{head}</tr></thead>'
            f'<tbody>{body}</tbody></table></div>')


def page(view, label, title, note, data, footer):
    return (f'<section data-view="{view}" data-label="{escape(label)}">'
            f'<div class="eyebrow">{escape(label)}</div><h2>{escape(title)}</h2>'
            f'<p>{escape(note)}</p>{data}<p class="note">{escape(footer)}</p></section>')


def spread(trials, group, suite, size, rate):
    records = [r for r in trials if r["suite"]==suite and int(r["rate"])==rate and int(r["records"])==size]
    paired = {r["seed"]: r for r in records if r["variant"]=="redis"}
    header = ["Reader","Timely range/s","p99 range µs","vs Redis¹","More timely","Lower p99"]
    rows = []
    for row in group:
        name = row["variant"]
        ours = [r for r in records if r["variant"]==name]
        assert len(ours) == len(paired) == int(row["runs"])
        diffs = [float(r["timely_s"])/float(paired[r["seed"]]["timely_s"])-1 for r in ours]
        lower = sum(float(r["p99_us"]) < float(paired[r["seed"]]["p99_us"]) for r in ours)
        metrics = ["—"]*3 if name=="redis" else [
            f"{100*median(diffs):+.1f}%", f"{sum(d>0 for d in diffs)} / {len(ours)}", f"{lower} / {len(ours)}"]
        rows.append([NAMES[name],num(row["timely_low"])+" – "+num(row["timely_high"]),
                     num(row["p99_low"])+" – "+num(row["p99_high"]), *metrics])
    return ('<details><summary>Run ranges and paired comparisons with Redis</summary>' +
            table(header,rows) + '<p class="note">¹ Median throughput difference within matched seeds. '
            'The final two columns count paired wins. Ranges show the lowest and highest runs.</p></details>')


def compare(folder):
    warm = csv_rows(folder, "summary")
    trials = csv_rows(folder, "trials")
    cold = csv_rows(folder, "cold")
    flash = csv_rows(folder, "flash")
    def matches(**filters):
        rows = [r for r in warm if all(r[k] == str(v) for k,v in filters.items())]
        return sorted(rows, key=lambda d: -float(d["timely_s"]))

    for view, suite in [("warm","release"), ("cores","release"), ("early","main")]:
        for size in (65536,4096):
            for rate in (700000,20000):
                group = matches(suite=suite,records=size,rate=rate)
                assert group
                prefix = "Initial build · " if suite == "main" else ""
                label = f"{prefix}{size:,} keys · {rate:,}/s ceiling"
                runs = int(group[0]["runs"])
                note = (f"128 connections, {runs} matched {'run' if runs==1 else 'runs'} per reader. "
                        "The client backs off independently on each connection.")
                if view == "cores":
                    header = ["Reader","Cores","Receive %","Query %","Writer %","Locked KiB","Index RSS KiB","Directory B"]
                    rows = []
                    for r in group:
                        rows.append([NAMES[r["variant"]],num(r["service_cpus"],2),
                                     *[num(r[k],1) for k in ("rx_cpu","query_cpu","writer_cpu")],
                                     *[num(r[k]) for k in ("locked_kib","index_rss_kib","directory_bytes")]])
                    yield page(view,label,"Where did the work run?",note,table(header,rows),
                               "Core equivalents include idle polling. Writer is the mean of three writers. "
                               "Index RSS covers only mappings of the snapshot. Directory bytes exclude allocator overhead. "
                               "Redis uses five threads with different roles. The 96-page hint limit is capped at "
                               "the number of index pages, 24 on the smaller fixture.")
                    continue
                header = ["Reader","Timely GET/s ↑","p99 µs","p50 µs","Sent/s","Late","No reply"]
                best = max(float(r["timely_s"]) for r in group)
                rows = []
                for r in group:
                    name = r["variant"]
                    kind = "ref" if name in ("redis","hash") else "positive"
                    rows.append([NAMES[name],bar(r["timely_s"],best,kind),delay(r["p99_us"]),
                                 num(r["p50_us"]),num(r["sent_s"]),pct(r["late_pct"]),pct(r["silent_pct"])])
                title = "Timely answers under load" if rate > 20000 else "Latency at a lower request rate"
                yield page(view,label,title,note,table(header,rows)+spread(trials,group,suite,size,rate),
                           "Medians of run statistics. Timely means answered within 2 ms. p99 covers all verified replies, including late ones. "
                           "Late and unanswered fractions use sent requests. Client refusals are excluded. "
                           "The hash and Redis controls use resident indexes.")

    controls = matches(suite="polling")
    if controls:
        header = ["Reader","Idle polling","Timely GET/s","p99 µs","Receive %","Query %","W1 %","W2 %","W3 %"]
        rows = []
        for r in sorted(controls,key=lambda x:x["variant"]):
            name = r["variant"]
            polling = "Off" if name.endswith("-parked") else "Auto"
            rows.append([NAMES[name.removesuffix("-parked")],polling,num(r["timely_s"]),delay(r["p99_us"]),
                         *[num(r[k],1) for k in ("rx_cpu","query_cpu","writer0_cpu","writer1_cpu","writer2_cpu")]])
        yield page("cores","Idle polling · 65,536 keys","How busy are the five threads?",
                   "The same lab binary ran with adaptive idle polling and with all idle polls disabled. "
                   "Both use 128 connections and a 700,000/s ceiling.",table(header,rows),
                   "Off means zero idle polls in every server thread. Percentages measure scheduled CPU time "
                   "including useful work, kernel calls and wakeups. W1 through W3 are individual response writers.")

    for suite, view in [("guard","cache"), ("policy","early")]:
        for code, (label, desc) in PATTERNS.items():
            group = matches(suite=suite, pattern=code)
            best = max(float(r["timely_s"]) for r in group)
            header = ["Reader","Timely GET/s ↑","p99 µs","Pages","Mapped","Advice","Swaps","First 100 ms¹"]
            rows = []
            for r in group:
                name = r["variant"]
                if suite=="policy":
                    name=name.replace("advisory-", "random-")
                kind = "ref" if "random-" in name else "positive"
                rows.append([NAMES[name],bar(r["timely_s"],best,kind),delay(r["p99_us"]),
                             *[per_get(r[k]) for k in ("pages","mapped","per_get_advice","per_get_replacements")],
                             num(r["first_100ms_s"])])
            prefix = "Initial policy · " if suite=="policy" else ""
            yield page(view,prefix+label,"Can the cache keep up?",desc+" 128 connections and a 700,000 GET/s ceiling.",
                       table(header,rows),"Page visits, mapped accesses, advice and replacements per completed GET include warmup. "
                       "Numbers after a name are eligibility limits in pages. Random replaces without comparing popularity. "
                       "Hints require twice the victim’s recent visits. ¹ Timely GET/s in the first measured 100 ms.")

    for state in ("cold","warm"):
        for w in (16,1,64):
            group = [r for r in flash if r["state"] == state and int(r["width"])==w]
            header = ["Reader","p99 µs ↓","p50 µs","Late","Boot p99 range µs","GETs","Pages/GET","Reads¹","KiB¹"]
            ceiling = max(float(r["p99_us"]) for r in group)
            rows = []
            for r in sorted(group,key=lambda x:float(x["p99_us"])):
                kind = "over" if float(r["p99_us"])>2000 else "positive"
                rows.append([NAMES[r["mode"]],bar(r["p99_us"],ceiling,kind),num(r["p50_us"]),
                             pct(r["late_pct"]),num(r["boot_p99_min_us"])+" – "+num(r["boot_p99_max_us"]),
                             num(r["gets"]),num(r["pages_per_get"],2),
                             num(r["ops_per_burst"],1),num(r["kib_per_burst"],1)])
            label = f"{state.title()} · {w} in flight"
            note = f"{group[0]['bursts']} bursts per reader across three KVM boots. Each connection sends one GET. "
            note += ("All record pages start cold. Only the locked reader keeps its index resident."
                     if state=="cold" else "All file pages start warm. No guest device reads occurred during these bursts.")
            yield page("disk",label,"TCP latency with a storage-backed snapshot",note,table(header,rows),
                       "Pooled send-to-reply timing. All queries hit. The server mean target was raised to 50 ms "
                       "to measure completion cost. The client still counts replies beyond 2 ms as late. "
                       "¹ Mean guest block reads and KiB per burst, including readahead.")

    names = {
        ("known","buffered"):"Buffered Rust",
        ("known","advisory"):"Hints · known cold",
        ("known","ebpf"):"eBPF",
        ("stale","advisory"):"Hints · stale",
        ("ready","advisory"):"Hints · warm control",
    }
    group = [r for r in flash if (r["state"],r["mode"]) in names]
    ceiling = max(float(r["p99_us"]) for r in group)
    rows = []
    for r in sorted(group,key=lambda x:float(x["p99_us"])):
        kind = "over" if int(r["late"]) else "positive"
        rows.append([names[r["state"],r["mode"]],bar(r["p99_us"],ceiling,kind),
                     num(r["p50_us"]),f'{r["late"]} / {r["gets"]}',num(r["miss_us"]),
                     num(r["kib_per_burst"]),num(r["q_major"])])
    header = ["Reader","Hot p99 µs ↓","Hot p50 µs","Hot late","Miss p50 µs","KiB/pair","Faults¹"]
    yield page("pair","KVM · stale hints","Can the hot client finish first?",
               "One client searches all eight tables. About 19 µs later a second connection requests an already-hot key. "
               "Each cold trial starts with 231 index pages absent.",table(header,rows),
               "Reclaim was deliberate. The natural rate of stale hints remains unknown. "
               "¹ Total major faults on the query thread across the trials in each row.")

    group = [r for r in flash if r["state"].startswith("gap")]
    if group:
        header = ["Reader","Gap µs","Hot p99 µs","Hot p50 µs","Hot late","Same call¹","Miss p50 µs","KiB/pair"]
        rows = []
        for r in sorted(group,key=lambda x:(int(x["state"][3:]),x["mode"])):
            shared = f'{r["together"]} / {r["gets"]}' if r["mode"]=="ebpf" else "—"
            rows.append([NAMES[r["mode"]],num(r["issue_us"],1),delay(r["p99_us"]),num(r["p50_us"]),
                         f'{r["late"]} / {r["gets"]}',shared,num(r["miss_us"]),num(r["kib_per_burst"])])
        yield page("pair","KVM · arrival gap","Does sharing a batch explain the delay?",
                   "The second connection asks for a hot key either 19 or 500 µs after the cold search starts. "
                   "The table shows the actual median send gap.",table(header,rows),
                   "¹ Pairs where the two searches used a single eBPF enter. Each sequential warmup request "
                   "used its own call, so the measured count excludes these primers.")

    header = ["Reader · start state","Hot p99 µs ↓","Hot p50 µs","Hot late","Miss p50 µs","Cold pages","KiB/pair"]
    rows = []
    ceiling = max(float(r["hot_p99_us"]) for r in cold)
    for r in sorted(cold,key=lambda x:float(x["hot_p99_us"])):
        state = {"interior":"interior cold","seven":"seven cold","warm":"warm"}[r["state"]]
        rows.append([NAMES[r["variant"]]+" · "+state,bar(r["hot_p99_us"],ceiling,"positive"),
                     num(r["hot_us"]),f'{r["hot_late"]} / {r["pairs"]}',num(r["miss_us"]),
                     num(r["absent"]),num(float(r["read_bytes"])/1024)])
    yield page("pair","Native · fixed pages","What happens with a fixed locked set?",
               "Same two-client sequence on the host. Interior trials keep each first page warm. "
               "Seven cold means all index pages in the seven later tables were absent.",
               table(header,rows),"The warm fully locked control cannot exercise index reclaim. "
               "KiB/pair is the median process storage read volume.")

def render(folder):
    panels = "\n".join(compare(folder))
    nav = "\n".join(f'<button type="button" value="{k}">{v}</button>' for k,v in NAV.items())
    template = Path(__file__).with_name("report.html").read_text()
    text = template.replace("%%NAV%%",nav).replace("%%PANELS%%",panels)
    assert "%%" not in text and "NaN" not in text
    (folder/"index.html").write_text(text)


if __name__=="__main__":
    render(Path(sys.argv[1]))
