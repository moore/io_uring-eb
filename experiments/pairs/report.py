#!/usr/bin/env python3
"""Build the archived worker comparison from the main and SMT placement CSVs."""
import argparse
import csv
import json
from pathlib import Path

HERE = Path(__file__).resolve().parent
RATES = (100000, 200000, 400000, 700000, 1000000)
ARMS = ("classic", "two", "paired")
FIELDS = ("goodput", "answer_p99_us", "timely_offered_pct", "generator_late_pct",
          "client_gated_pct", "send_rate", "unanswered_pct")


def collect(source):
    data = {}
    for profile in ("uniform", "rotating"):
        for variant in ("reuse", "read"):
            name = f"{profile}-{variant}"
            folder = source / name
            with (folder / "summary.csv").open() as f:
                rows = list(csv.DictReader(f))
            with (folder / "pairs.csv").open() as f:
                pairs = list(csv.DictReader(f))
            if (len(rows) != 15 or len(pairs) != 15
                    or any(r["profile"] != profile or r["variant"] != variant
                           or int(r.get("schedules", r.get("pairs"))) != 12 for r in rows + pairs)):
                raise ValueError(f"Expected a complete main suite in {folder}")
            stats = {(int(r["load"]), r["arm"]): r for r in rows}
            compare = {(int(r["load"]), r["second"]): r for r in pairs if r["first"] == "paired"}
            data[name] = []
            for rate in RATES:
                arms = [{k: float(stats[rate, a][k]) for k in FIELDS} for a in ARMS]
                differences = []
                for other in ARMS[:2]:
                    c = compare[rate, other]
                    differences.append(dict(gain=100 * (float(c["median_goodput_ratio"]) - 1),
                                            tail=float(c["median_p99_delta_us"]),
                                            wins=int(c["first_higher_goodput"])))
                data[name].append(dict(rate=rate, arms=arms, differences=differences))
    return data


def placement(source):
    """Measure using a query's own writer as its SMT sibling, at fixed worker count."""
    with (source / "placement" / "pairs.csv").open() as f:
        rows = [r for r in csv.DictReader(f) if r["first"] == "paired"]
    comparisons = {(int(r["load"]), r["second"]): r for r in rows}
    if len(rows) != 4 or any((r["profile"], r["variant"], r["pairs"]) != ("uniform", "reuse", "6")
                             for r in rows):
        raise ValueError("Expected six matched schedules per SMT placement comparison")
    table = []
    for rate in (200000, 700000):
        for other in ("rotated", "split"):
            row = comparisons[rate, other]
            change = 100 * (float(row["median_goodput_ratio"]) - 1)
            tail = float(row["median_p99_delta_us"])
            table.append(f'<tr><th scope="row">{rate // 1000}k</th><td>{other.title()}</td>'
                         f'<td>{change:+.2f}%</td><td>{tail:+.1f} µs</td></tr>')
    return "\n".join(table)


PAGE = r"""<!doctype html>
<html lang="en">
<meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>Four cores for search and replies · uring-kv archive</title>
<style>
:root{color-scheme:light dark;--bg:#f3f6f5;--paper:#fff;--ink:#173137;--sub:#52656a;
  --line:#d9e2e1;--wash:#e9f1ef;--classic:#00756b;--two:#ac4b1b;--paired:#5f50ad}
@media(prefers-color-scheme:dark){
  :root{--bg:#10191c;--paper:#182428;--ink:#eff8f8;--sub:#b1c4c7;--line:#354b50;
    --wash:#293a3f;--classic:#55d5c3;--two:#ffae80;--paired:#bdabff}}
*{box-sizing:border-box}
body{margin:0;background:var(--bg);color:var(--ink);font:15px/1.45 system-ui,sans-serif;
  font-variant-numeric:tabular-nums}
main{max-width:1060px;margin:auto;padding:30px 24px}
h1,h2,p,figure{margin:0}
h1{font:500 clamp(32px,4.4vw,46px)/1.12 Georgia,serif;letter-spacing:-.035em;margin:6px 0 10px}
h2{font-size:18px;letter-spacing:-.015em}
p,footer,figcaption{color:var(--sub);font-size:14px}
.kicker{text-transform:uppercase;letter-spacing:.11em;font-size:12px;font-weight:700;color:var(--classic)}
section{margin:16px 0;background:var(--paper);padding:18px 22px;border:1px solid var(--line);border-radius:14px}
.row,.legend{display:flex;gap:10px 22px;align-items:center;flex-wrap:wrap}
.legend{margin:14px 0;font-size:14px;font-weight:600}
.legend span:before{content:"";display:inline-block;background:currentColor;width:11px;height:11px;margin-right:6px}
.classic{color:var(--classic)}.two{color:var(--two)}.paired{color:var(--paired)}
label{font-size:14px;font-weight:600}
select{font:400 16px system-ui;color:inherit;background:var(--paper);border:1px solid var(--line);
  padding:7px 9px;border-radius:7px;margin-left:6px}
.plots,.detail{display:grid;grid-template-columns:repeat(2,minmax(0,1fr));gap:24px}
svg{display:block;width:100%;margin-top:8px}
text{fill:var(--sub);font:11px system-ui,sans-serif}
g[data-rate]{cursor:pointer}
g[data-rate]:hover .focus{fill:var(--wash)}
figcaption{text-align:center;font-size:13px}
.detail{grid-template-columns:1.2fr 1fr;align-items:start;margin-top:10px}
table{border-collapse:collapse;width:100%;text-align:right;font-size:14px}
td,th{padding:6px 2px;border-bottom:1px solid var(--line)}
th:first-child{text-align:left}
th[scope=row]{color:var(--sub);font-weight:500}
.detail p,footer p+p,#context{margin-top:9px}
@media(max-width:820px){.plots,.detail{grid-template-columns:1fr;gap:16px}
  main{max-width:610px;padding:18px 10px}section{padding:14px 10px}.legend{gap:6px 18px}}
@media(max-width:480px){table{font-size:clamp(12px,3.45vw,14px)}.legend{display:grid}}
</style>
<main>
<header>
  <p class="kicker">uring-kv archive · Linux KVM · 2 ms deadline</p>
  <h1>Four cores for search and replies</h1>
  <p><b>The paired-worker prototype has been retired.</b> In 720 main trials across 20 settings,
  four pairs’ largest median gain over two query workers was <b>__GAIN__%</b>
  in timely GETs/s on matched schedules. Two workers had lower answer p99 in every setting.
  With record reuse, Classic had the lowest median p99 in nine of ten settings.</p>
</header>
<section>
  <div class="row">
    <label>Traffic <select id="traffic"><option value="uniform">Uniform</option><option value="rotating">Rotating</option></select></label>
    <label>Records <select id="records"><option value="reuse">Reuse mapping</option><option value="read">Separate reads</option></select></label>
  </div>
  <p id="context"></p>
  <div class="legend">
    <span class="classic">Classic · 1 query + 3 writers</span>
    <span class="two">Two · 2 queries + 2 writers</span>
    <span class="paired">Paired · 4 queries + 4 sibling writers</span>
  </div>
  <p>Classic and Two used one thread per core. Paired put each query worker and its writer on the same core.
  Bars show medians of 12 schedules. Select a group of bars to inspect that rate.</p>
  <div class="plots">
    <figure><h2>Timely GETs/s</h2><svg id="good" viewBox="0 0 360 200" role="img"></svg>
      <figcaption>Nominal offers/s · higher bars are better</figcaption></figure>
    <figure><h2>Answer p99 in µs</h2><svg id="tail" viewBox="0 0 360 200" role="img"></svg>
      <figcaption>Nominal offers/s · lower bars are better</figcaption></figure>
  </div>
</section>
<section>
  <label>Nominal offers/s <select id="rate"></select></label>
  <div class="detail" aria-live="polite">
    <table aria-label="Median of 12 schedules">
      <thead><tr><th>Median</th><th class="classic">Classic</th><th class="two">Two</th><th class="paired">Paired</th></tr></thead>
      <tbody id="metrics"></tbody>
    </table>
    <div>
      <h2>What did four pairs change?</h2>
      <table aria-label="Four pairs compared within each schedule">
        <thead><tr><th>Against</th><th>Timely GETs/s</th><th>Wins</th><th>p99</th></tr></thead>
        <tbody id="delta"></tbody>
      </table>
      <p>Changes are medians of 12 matched comparisons. A win means four pairs delivered more timely GETs on the same schedule.</p>
      <p id="warning"></p>
    </div>
  </div>
</section>
<section>
  <h2>Did sharing a core with the query’s own writer help?</h2>
  <div class="detail">
    <div>
      <p>Throughput barely changed. In 36 separate trials with uniform traffic and record reuse, all layouts ran
      four query workers and four writers on four cores using simultaneous multithreading (SMT).</p>
      <p><b>Rotated</b> put each query worker beside a different worker’s writer.
      <b>Split</b> put all query workers on two cores and all writers on the other two.</p>
    </div>
    <div>
      <table aria-label="Effect of placing each query and its own writer on the same core">
        <thead><tr><th>Offers/s</th><th>Paired vs.</th><th>Timely GETs/s</th><th>Answer p99</th></tr></thead>
        <tbody>__PLACEMENT__</tbody>
      </table>
      <p>Median changes across six matched schedules. SMT stayed enabled throughout, so this comparison only tests placement.</p>
    </div>
  </div>
</section>
<footer>
  <p><b>Coverage</b> counts verified hits and misses within 2 ms of scheduled arrival, divided by all offers.
  Answer p99 includes late replies and excludes unanswered GETs. Generator late, client gated and unanswered also use all offers.
  Client gating includes backoff, window limits and local refusals. Each metric has its own median.</p>
  <p><b>Setup</b> · All layouts reserve a fifth core for receiving requests. Ryzen 9 5900HX, Linux KVM,
  128 loopback connections, eight warm tables, locked indexes,
  4 KiB values and one scheduled miss in twenty. Bursty Poisson traffic alternates between 0.5× and 2.5×
  the nominal rate. Each trial measures two seconds after two seconds of warmup.</p>
</footer>
</main>
<script type="application/json" id="data">__DATA__</script>
<script>
const byId=id=>document.getElementById(id);
const data=JSON.parse(byId('data').textContent);
const traffic=byId('traffic'), records=byId('records'), rate=byId('rate');
const labels=['Classic','Two','Paired'];
const number=v=>Math.round(v).toLocaleString('en-US');
const short=v=>v===1000000?'1M':v===0?'0':v/1000+'k';
const pct=v=>v.toFixed(2)+'%';
const signed=(v,n)=> Math.abs(v)<0.5*10**(-n)?'0':(v>0?'+':'')+v.toFixed(n);
const rows=()=>data[traffic.value+'-'+records.value];
rate.innerHTML=rows().map(r=>'<option value="'+r.rate+'">'+number(r.rate)+'</option>').join('');
rate.value='400000';

function chart(id,key,top,title){
  const svg=byId(id);
  svg.setAttribute('aria-label',title+' by nominal offers per second. Select a rate for exact values.');
  let out='';
  for(let i=0;i<=5;i++){
    const y=174-32*i, tick=top*i/5;
    out+='<line x1="36" x2="358" y1="'+y+'" y2="'+y+'" stroke="var(--line)"/>'+
         '<text x="32" y="'+(y+4)+'" text-anchor="end">'+(id==='good'?short(tick):tick)+'</text>';
  }
  rows().forEach((r,i)=>{
    const x=69+64*i, selected=+rate.value===r.rate;
    out+='<g data-rate="'+r.rate+'"><rect class="focus" x="'+(x-30)+'" y="6" width="60" height="193" rx="5" fill="'+
         (selected?'var(--wash)':'transparent')+'"/>';
    r.arms.forEach((a,j)=>{
      const h=160*a[key]/top;
      out+='<rect x="'+(x+16*j-23)+'" y="'+(174-h)+'" width="14" height="'+h+'" rx="1" fill="var(--'+
           labels[j].toLowerCase()+')"><title>'+labels[j]+' · '+number(a[key])+' '+title+'</title></rect>';
    });
    out+='<text x="'+x+'" y="191" text-anchor="middle" style="font-weight:'+(selected?750:450)+'">'+short(r.rate)+'</text></g>';
  });
  svg.innerHTML=out;
}
const line=(label,values)=>'<tr><th scope="row">'+label+'</th>'+values.map(v=>'<td>'+v+'</td>').join('')+'</tr>';
function render(){
  byId('context').textContent=(traffic.value==='uniform'?'Offers spread across all 128 connections. ':
    'Every 250 ms, 80% of offers switch between two groups of 12 connections. ')+
    (records.value==='reuse'?'First access populates a record for later mapped reads.':'The server reads the key and value separately through io_uring.');
  chart('good','goodput',500000,'timely GETs/s');
  chart('tail','answer_p99_us',1000,'µs p99');
  const r=rows().find(d=>d.rate===+rate.value);
  const metrics=[['Timely GETs/s','goodput',number],['Answer p99, µs','answer_p99_us',v=>v.toFixed(1)],
    ['Coverage','timely_offered_pct',pct],['Sent GETs/s','send_rate',number],
    ['Generator late','generator_late_pct',pct],['Client gated','client_gated_pct',pct],['Unanswered','unanswered_pct',pct]];
  byId('metrics').innerHTML=metrics.map(([label,key,fmt])=>line(label,r.arms.map(a=>fmt(a[key])))).join('');
  byId('delta').innerHTML=r.differences.map((d,i)=>line(labels[i],[signed(d.gain,2)+'%',d.wins+'/12',signed(d.tail,1)+' µs'])).join('');
  byId('warning').textContent='The generator skips offers when it falls over 50 µs behind schedule. '+
    'At high loads, generator delays can hide spare server capacity.';
}
for(const input of [traffic,records,rate]) input.addEventListener('change',render);
for(const id of ['good','tail']) byId(id).addEventListener('click',event=>{
  const group=event.target.closest('[data-rate]');
  if(group){rate.value=group.dataset.rate;render()}
});
render();
</script>
</html>
"""


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("source", nargs="?", type=Path, default=HERE / "results")
    parser.add_argument("output", nargs="?", type=Path, default=HERE / "report.html")
    args = parser.parse_args()
    data = collect(args.source)
    gain = max(r["differences"][1]["gain"] for rows in data.values() for r in rows)
    payload = json.dumps(data, separators=(",", ":"), allow_nan=False)
    page = PAGE.replace("__GAIN__", f"{gain:.2f}").replace("__DATA__", payload)
    args.output.write_text(page.replace("__PLACEMENT__", placement(args.source)), encoding="utf-8")


if __name__ == "__main__":
    main()
