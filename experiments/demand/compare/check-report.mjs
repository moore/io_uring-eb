// Exercise the local report without network access or a browser dependency.
import assert from "node:assert/strict";
import {readFileSync} from "node:fs";
import {runInNewContext} from "node:vm";

const file = process.argv[2] ?? new URL("report.html", import.meta.url);
const html = readFileSync(file, "utf8");
assert.doesNotMatch(html, /<script[^>]*src=|\bfetch\(|https?:\/\//);
const script = html.match(/<script>([\s\S]*?)<\/script>/)[1];
const payload = html.match(/id="data">([\s\S]*?)<\/script>/)[1];
const {summary, traces, periods} = JSON.parse(payload);
const rates = Object.keys(traces);
assert.equal(summary.length, rates.length * 3);
if (periods) assert.equal(periods.length, rates.length * 9);

const nodes = {};
function create(id) {
    return nodes[id] = {
        clientWidth: 300, value: "0", options: [],
        setAttribute(name, value) { this[name] = value; },
        add(option) {
            this.options.push(option);
            if (this.options.length === 1) this.value = option.value;
        },
        addEventListener(type, fn) { this[type] = fn; }
    };
}
for (const [, id] of html.matchAll(/ id="([\w-]+)"/g)) create(id);
const arms = ["mmap", "eBPF", "Redis"];
for (const arm of arms) create("bars-" + arm);
nodes.data.textContent = payload;
runInNewContext(script, {
    document: {getElementById: id => nodes[id]},
    window: create("window"),
    Option: function(text, value) { this.value = value; }
});
assert.equal(nodes.rate.options.length, rates.length);
assert.equal(nodes.seed.options.length, 12);
const bad = /undefined|NaN|Infinity/;
for (const [rate, seeds] of Object.entries(traces)) {
    nodes.rate.value = rate;
    nodes.rate.change();
    if (periods) {
        assert.equal(nodes.periods.hidden, false);
        assert.equal(nodes.stateRows.innerHTML.match(/<tr>/g).length, 3);
        assert.doesNotMatch(nodes.stateRows.innerHTML, bad);
    }
    assert.equal(Object.keys(seeds).length, 12);
    assert.equal(nodes.summary.innerHTML.match(/<tr>/g).length, 3);
    assert.doesNotMatch(nodes.summary.innerHTML + nodes.throughput.innerHTML + nodes.latency.innerHTML, bad);
    for (const [seed, g] of Object.entries(seeds)) {
        nodes.seed.value = seed;
        nodes.seed.change();
        const sum = a => a.reduce((x, y) => x + y, 0);
        assert.equal(g.offered.length, 2000);
        for (const arm of arms) {
            assert.equal(g[arm].length, 2000);
            assert(g[arm].every((v, i) => v >= 0 && v <= g.offered[i]));
            assert.equal(sum(g[arm]), 2 * g.values[arm].goodput);
            assert.equal(sum(g.offered), 2 * g.values[arm].offered_rate);
            assert(nodes.samples.innerHTML.includes('id="bars-' + arm + '"'));
        }
        for (const start of [0, 940, 1800]) {
            nodes.time.value = start;
            nodes.time.input();
            assert.equal(nodes.range.textContent, `${start}–${start + 200} ms`);
            for (const arm of arms) assert.doesNotMatch(nodes["bars-" + arm].innerHTML, bad);
        }
    }
}
nodes.window.resize();
console.log(`All ${rates.length * 12} schedules, both chart axes, ${rates.length * 36} trace windows and reply totals passed.`);
