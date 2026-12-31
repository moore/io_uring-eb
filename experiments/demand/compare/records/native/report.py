"""Update the data embedded in the standalone native report."""
import argparse
import csv
import json
from pathlib import Path

HERE = Path(__file__).resolve().parent


def rows(path):
    with path.open() as f:
        return list(csv.DictReader(f))


def render(source, template, dest):
    data = {k: rows(source/name) for k, name in (
        ("warm", "warm/summary.csv"), ("trials", "warm/trials.csv"),
        ("disk", "storage/summary.csv"), ("pairs", "storage/pairs.csv"),
        ("rare", "rare/summary.csv"), ("confirm", "rare/pairs.csv"))}
    w, s, r = (json.loads((source/name/"machine.json").read_text()) for name in ("warm", "storage", "rare"))
    assert s == r
    for k in ("cpu", "kernel", "execution", "binary", "fixture", "read_ahead_kib", "device", "page_bytes"):
        assert w[k] == s[k]
    assert s["execution"] == "native"
    data["host"] = {k: s[k] for k in ("cpu", "kernel", "read_ahead_kib", "device", "filesystem")}
    head = '<script type="application/json" id="data">'
    top, tail = template.read_text().split(head)
    body = json.dumps(data, separators=(",", ":"), allow_nan=False).replace("<", r"\u003c")
    dest.write_text(top+head+body+tail[tail.index("</script>"):])


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("dest", type=Path)
    p.add_argument("--source", type=Path, default=HERE)
    p.add_argument("--template", type=Path, default=HERE/"report.html")
    args = p.parse_args()
    render(args.source, args.template, args.dest)
