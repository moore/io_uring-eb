// Check the saved benchmark and all interactive views without a network or browser.
import assert from "node:assert/strict";
import {readFileSync} from "node:fs";
import {runInNewContext} from "node:vm";

const html = readFileSync(process.argv[2] || new URL("report.html", import.meta.url), "utf8");
assert.doesNotMatch(html, /<script[^>]*\bsrc=|\bfetch\(|XMLHttpRequest/);
const [payload, script] = Array.from(html.matchAll(/<script\b[^>]*>([\s\S]*?)<\/script>/g), m => m[1]);
const raw = JSON.parse(payload), elements = {};
for (const [, id] of html.matchAll(/\sid="([\w-]+)"/g)) {
    assert(!Object.hasOwn(elements, id));
    elements[id] = {innerHTML:"", textContent:"", value:"", clientWidth:898};
}
elements.data.textContent = payload;
const choices = [...html.matchAll(/<option value="(\w+)">([^<]+)<\/option>/g)];
function metric([_, name, label]) {
    elements.metric.value = name;
    elements.metric.selectedOptions = [{textContent:label}];
}
metric(choices[0]);
let resize;
runInNewContext(script, {
    document:{getElementById:id=>elements[id]},
    window:{addEventListener(event, listener){ assert.equal(event, "resize"); resize=listener; }}
});
const rates = [...new Set(raw.trials.map(d=>d.load))];
assert.equal(raw.summary.length, rates.length*3);
assert.equal(raw.pairs.length, rates.length*3);
assert.equal(raw.periods.length, rates.length*9);
const count=(id, pattern)=>[...elements[id].innerHTML.matchAll(pattern)].length;
let views=0;
for (const width of [276, 650, 938]) {
    elements.chart.clientWidth=width;
    resize();
    for(const choice of choices) {
        metric(choice);
        elements.metric.onchange();
        for (const load of rates) {
            elements.chart.onclick({target:{dataset:{rate:String(load)}}});
            assert.equal(elements.load.value,String(load));
            const rows = raw.summary.filter(r=>r.load===load);
            assert.equal(count("chart",/data-rate=/g),rates.length);
            assert.equal(count("chart",/<polyline /g),3);
            assert.equal(count("numbers",/<tr>/g),4);
            assert.equal(count("pairs",/<tr>/g),rows[0].schedules+1);
            assert.equal(count("states",/<tr>/g),5);
            assert.equal(count("loss",/<tr>/g),4);
            assert.equal(count("cpu",/<tr>/g),4);
            for (const row of rows) {
                for(const key of ["answer_p99_us","goodput"]) {
                    assert(elements.numbers.innerHTML.includes(Math.round(row[key]).toLocaleString("en-US")));
                }
                const cells=raw.trials.filter(r=>r.load===load&&r.backend===row.backend);
                assert.equal(cells.length,row.schedules);
                for(const key of ["answer_p99_us","goodput"]) {
                    const sorted=cells.map(d=>d[key]).sort((a,b)=>a-b);
                    const mid=sorted.length/2;
                    const med=(sorted[Math.floor(mid)]+sorted[Math.ceil(mid)-1])/2;
                    assert(Math.abs(row[key]-med)<0.00001);
                }
            }
            for(const id of ["chart","numbers","loss","lossbar","pair","states","cpu","pairs"]) {
                assert.doesNotMatch(elements[id].innerHTML,/NaN|undefined|Infinity|\bnull\b/);
            }
            views++;
        }
    }
}
console.log("Verified",raw.trials.length,"trials and",views,"offline views");
