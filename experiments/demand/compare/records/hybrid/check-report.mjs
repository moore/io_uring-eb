// Render every combination with the embedded data and no browser dependencies.
import assert from "node:assert/strict";
import {readFileSync} from "node:fs";
import {runInNewContext} from "node:vm";

const file = process.argv[2] ?? new URL("report.html", import.meta.url);
const html = readFileSync(file, "utf8");
assert.doesNotMatch(html, /https?:|src=|fetch\(|EMBEDDED_JSON/);
const [payload, script] = [...html.matchAll(/<script[^>]*>([\s\S]*?)<\/script>/g)].map(m => m[1]);
const data = JSON.parse(payload);
const nodes = {};
for (const [, id] of html.matchAll(/ id="([\w-]+)"/g)) {
    nodes[id] = {value: "", querySelectorAll() { return []; }};
}
nodes.data.textContent = payload;
nodes.seed.value = "all";
nodes.index.value = "locked";
nodes.batch.value = "8";
nodes.state.value = "cold";
nodes.ahead.value = "storage";
const window = {innerWidth: 1000, addEventListener(event, fn) { this[event] = fn; }};
runInNewContext(script, {document: {getElementById: id => nodes[id]}, window});
const bad = /NaN|Infinity|undefined/;
let charts = 0;
for (const width of [390, 1000]) {
    window.innerWidth = width;
    for (const index of ["locked", "buffered"]) {
        nodes.index.value = index;
        nodes.index.onchange();
        for (const [rate, records] of Object.entries(data[index])) {
            nodes.rate.value = rate;
            assert.equal(Object.keys(records).length, 12);
            for (const seed of ["all", ...Object.keys(records)]) {
                nodes.seed.value = seed;
                nodes.seed.onchange();
                charts++;
                for (const k of ["start", "later", "plot", "tcp"]) {
                    assert.doesNotMatch(nodes[k].innerHTML, bad);
                }
                assert.equal([...nodes.plot.innerHTML.matchAll(/class="bar"/g)].length, 40);
                assert.equal([...nodes.tcp.innerHTML.matchAll(/data-mode=/g)].length, index === "locked" ? 3 : 2);
                if (seed === "all") continue;
                const trial = records[seed];
                for (const arm of ["hybrid", "reuse"]) {
                    const timely = trial[arm][1][0].toLocaleString("en-US", {maximumFractionDigits: 0});
                    assert(nodes.tcp.innerHTML.includes(timely));
                    assert(trial[arm][2].every((n, i) => n >= 0 && n <= trial.n[i]));
                }
            }
        }
    }
}
for (const ahead of ["storage", "virtio"]) {
    nodes.ahead.value = ahead;
    for (const batch of ["1", "8", "32"]) {
        nodes.batch.value = batch;
        for (const state of ["warm", "cold"]) {
            nodes.state.value = state;
            nodes.state.onchange();
            for (const k of ["storage", "path"]) {
                assert.doesNotMatch(nodes[k].innerHTML, bad);
                assert.equal([...nodes[k].innerHTML.matchAll(/data-mode=/g)].length, 4);
            }
            const repeat = nodes.replica.innerHTML;
            assert.doesNotMatch(repeat, bad);
            assert.equal(repeat.includes("Hybrid had"), ahead === "storage" && batch === "32");
        }
    }
}
console.log("Checked", charts, "traffic views and 12 sweep combinations.");
