// Exercise every embedded table using Node alone, including remembering
// the selected workload when switching to a different experiment.
import {readFileSync} from "node:fs";
import {runInNewContext} from "node:vm";
import assert from "node:assert/strict";

const html = readFileSync(process.argv[2] ?? new URL("results/index.html", import.meta.url),"utf8");
assert.doesNotMatch(html, /%%\w+%%|<script[^>]*src=|<link[^>]*href=|\bfetch\(|NaN|Infinity/);
const panels = [...html.matchAll(/<section data-view="(\w+)" data-label="([^"]+)">([\s\S]+?)<\/section>/g)]
  .map(([,view,label,body]) => ({
    dataset:{view,label}, body,
    querySelectorAll(selector) {
      assert.equal(selector,"tbody tr");
      return [...body.matchAll(/<th scope="row">/g)];
    }
  }));
const buttons = [...html.matchAll(/<button type="button" value="(\w+)"/g)].map(([,value]) => ({
  value, setAttribute(key,x) {this[key] = x;}
}));
const picker = {replaceChildren(...opts){this.options=opts;}};
const elements = {"#controls":{hidden:true},"#scenario":picker,"#count":{}};
const script = html.match(/<script>([\s\S]+?)<\/script>/)[1];
runInNewContext(script, {
  Option:class {constructor(text,value){Object.assign(this,{text,value});}},
  document:{
    querySelector(selector){return elements[selector];},
    querySelectorAll(selector) {
      if (selector === "section[data-view]") return panels;
      assert.equal(selector,"nav button");
      return buttons;
    }
  }
});
assert.equal(elements["#controls"].hidden,false);
const active=()=>panels.filter(p=>!p.hidden);
assert.equal(active().length,1);
assert.match(active()[0].body,/Redis 8\.0\.5/);
const groups={warm:4,cache:4,disk:6,pair:3,cores:5,early:8};
assert.deepEqual(buttons.map(b=>b.value),Object.keys(groups));
let seen=0;
for (const button of buttons) {
  button.onclick();
  assert.equal(button["aria-pressed"],"true");
  assert.equal(picker.options.length,groups[button.value]);
  for (const o of picker.options) {
    picker.value=o.value;
    picker.onchange();
    assert.equal(active().length,1);
    const p=active()[0];
    assert.equal(p.dataset.view,button.value);
    assert.equal(p.dataset.label,o.text);
    assert.ok(p.querySelectorAll("tbody tr").length>=4);
    assert.match(p.body,/<table>[\s\S]+<\/table>/);
    seen++;
  }
}
buttons[0].onclick();
assert.equal(picker.value,"3");
assert.equal(seen,panels.length);
console.log("Offline report verified across",seen,"workloads and",buttons.length,"views.");
