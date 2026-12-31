"""Rebuild the portable chart and verify the recorded client and server totals."""
import argparse
import gzip
import json
from pathlib import Path

from bench import MODELS, verify


def render(source, template, output):
    data = {}
    for log in sorted(source.glob("*.json.gz")):
        with gzip.open(log) as f:
            run = json.load(f)
        verify(run)
        p = run["phases"][1]
        assert p["ms"] == 2000
        phase = [s for s in run["samples"] if s["phase"] == 1][:200]
        assert [s["start_ms"] for s in phase] == list(range(2000, 2200))
        row = {k: p[k] for k in ("offered_rate", "goodput", "timely_offered_pct",
                                 "timely_sent_pct", "answer_p99_us")}
        row["late_pct"] = 100 * p["generator_late"] / p["offered"] if p["offered"] else None
        row["bins"] = [[s["hits"] + s["misses"], s["timeouts"],
                        s["suppressed"] + s["local_rejected"], s["generator_late"]] for s in phase]
        seed = run["client"]["arrival_seed"]
        group = data.setdefault(p["load"], {}).setdefault(seed, {})
        assert p["demand"] not in group
        group[p["demand"]] = row
    assert data and all(set(group) == set(MODELS) for cases in data.values() for group in cases.values())
    head, tail = template.read_text().split('<script type="application/json" id="traces">')
    tail = tail[tail.index("</script>"):]
    payload = json.dumps(data, separators=(",", ":"), allow_nan=False).replace("<", r"\u003c")
    output.write_text(head + '<script type="application/json" id="traces">' + payload + tail)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("logs", type=Path)
    parser.add_argument("--template", type=Path, default=Path(__file__).with_name("report.html"))
    args = parser.parse_args()
    render(args.logs, args.template, args.logs / "report.html")
