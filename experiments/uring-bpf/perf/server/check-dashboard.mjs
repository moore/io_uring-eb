// Optional offline smoke test. Exercise the chart controls using Node's
// standard library so missing embedded results fail during report generation.
import assert from "node:assert/strict";
import {readFileSync} from "node:fs";
import {runInNewContext} from "node:vm";

const html = readFileSync(process.argv[2] ?? new URL("results/index.html", import.meta.url), "utf8");
assert.doesNotMatch(html, /%%\w+%%|<script[^>]*src=|\bfetch\(/);
const payload = html.match(/type="application\/json">([\s\S]*?)<\/script>/)[1];
const script = html.match(/<script>([\s\S]*?)<\/script>/)[1];
const result = {addEventListener() {}};
const rate = {value: "700000"}, depth = {value: "1"}, connections = {};
const nodes = {
    "#measurements": {textContent: payload}, "#result": result, "#rate": rate,
    "#tables": depth, "#connections": connections, "#loadLabel": {}, "#condition": {}
};
const buttons = [...html.matchAll(/<button value="(\w+)"/g)].map(([, value]) => ({
    value, setAttribute(name, v) { this[name] = v; }
}));
runInNewContext(script, {document: {
    querySelector: s => nodes[s],
    querySelectorAll: s => { assert.equal(s, "nav button"); return buttons; }
}});
const labels = {compare: "Timely GETs/s", stages: "Writer 3", history: "Previous eBPF", windows: "Window cap"};
assert.deepEqual(buttons.map(b => b.value), Object.keys(labels));
let selections = 0;
for (const button of buttons) {
    button.onclick();
    assert.equal(button["aria-pressed"], "true");
    const compare = button.value === "compare";
    assert.equal(nodes["#loadLabel"].hidden, !compare);
    for (const r of compare ? ["50000", "150000", "700000", "long", "miss"] : ["700000"]) {
        rate.value = r;
        rate.onchange();
        for (const t of ["1", "8"]) {
            depth.value = t;
            depth.onchange();
            const choices = [...connections.innerHTML.matchAll(/value="(\d+)"/g)].map(m => m[1]);
            for (const value of choices) {
                connections.onchange({target: {value}});
                assert.ok(connections.innerHTML.includes('value="' + value + '" selected'));
                const content = result.innerHTML;
                assert.doesNotMatch(content, /undefined|NaN|Infinity|null/);
                assert.ok(content.includes("<table>") && content.includes(labels[button.value]));
                if (compare) assert.equal(content.match(/<svg/g).length, 2);
                selections++;
            }
        }
    }
}
assert.equal(selections, 58);
console.log(`${selections} distinct offline dashboard selections passed.`);
