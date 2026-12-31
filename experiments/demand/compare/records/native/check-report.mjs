// Offline JS and data checks. This report has no external files to fetch.
import assert from "node:assert/strict";
import {readFileSync} from "node:fs";
import {runInNewContext} from "node:vm";

const html = readFileSync(process.argv[2] ?? new URL("report.html", import.meta.url), "utf8");
assert.doesNotMatch(html, /<script[^>]*src=|\bfetch\(|https?:\/\//);
const [payload, code] = [...html.matchAll(/<script[^>]*>([\s\S]*?)<\/script>/g)].map(m => m[1]);
const data = JSON.parse(payload), nodes = {};
for (const [, id] of html.matchAll(/ id="([\w-]+)"/g)) {
    nodes[id] = {value: "", querySelectorAll() { return []; }};
}
const change = (id, value) => {
    nodes[id].value = value;
    nodes[id].onchange?.();
};
nodes.data.textContent = payload;
for (const [key, value] of Object.entries({
    seed: "all", index: "buffered", metric: "hot_p99_us", kind: "repeat", width: "32", state: "1024"
})) change(key, value);
runInNewContext(code, {document: {getElementById: id => nodes[id]}});
const valid = (id, count) => {
    const text = nodes[id].innerHTML;
    assert.doesNotMatch(text, /NaN|undefined|Infinity/);
    if (count) assert.equal([...text.matchAll(/<tr>/g)].length, count + 1);
};
valid("pair", 4);
valid("hero");
valid("rare", 6);
assert.match(nodes.overlap.textContent, /4 cold GETs per 1,024/);
assert.doesNotMatch(nodes.overlap.textContent, /NaN|undefined|—/);
for (const row of [...data.disk, ...data.rare]) {
    assert(+row.hot_during_cold_late <= +row.hot_during_cold);
    assert(+row.hot_during_cold_late <= +row.hot_late && +row.hot_late <= +row.late);
}
assert(data.confirm.every(x => x.pairs === "32" && x.reference === "hybrid"));
let mixes = 0;
for (const kind of ["first", "repeat"]) {
    change("kind", kind);
    for (const metric of ["hot_p99_us", "p99_us", "p50_us", "active_us_per_get", "late_pct"]) {
        change("metric", metric);
        const points = data.disk.filter(r => r.kind === kind && r.sweep === "1" &&
            r.width === "32" && r.reader === "direct" && r[metric] !== "");
        assert.equal(points.length, kind === "first" && metric !== "hot_p99_us" ? 11 : 10);
        for (const x of points) {
            change("fraction", x.cold);
            valid("mixed", 4);
            valid("chart");
            assert.equal([...nodes.chart.innerHTML.matchAll(/<circle /g)].length, 4 * points.length);
            assert(nodes.group.textContent.includes(Number(x.cold_gets).toLocaleString("en-US")+" cold"));
            assert.doesNotMatch(nodes.wins.textContent, /NaN|undefined/);
            mixes++;
        }
    }
}
for (const width of ["1", "8", "32"]) {
    change("width", width);
    for (const state of ["0", "1024"]) {
        change("state", state);
        valid("passes", 4);
        valid("halves", 4);
        assert.equal([...nodes.passes.innerHTML.matchAll(/<td>/g)].length, 20);
    }
}
let offers = 0;
for (const index of ["buffered", "locked"]) {
    change("index", index);
    for (const rate of new Set(data.warm.filter(x => x.index === index).map(x => x.load))) {
        change("rate", rate);
        const seeds = new Set(data.trials.map(r => r.seed));
        assert.equal(seeds.size, 12);
        for (const seed of ["all", ...seeds]) {
            change("seed", seed);
            valid("throughput", 3);
            offers++;
        }
    }
}
console.log("Verified", mixes, "mixed cases,", offers, "workload views, six repeat tables and the paired control.");
