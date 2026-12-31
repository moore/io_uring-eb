"""Reconcile the record sweeps on the private KVM disk and pool timed TCP replies."""
import argparse
import csv
import gzip
import json
from collections import Counter, defaultdict
from pathlib import Path
from statistics import median
from zipfile import ZIP_DEFLATED, ZipFile, ZipInfo

from verify_flash import WARM, boot_metadata, p99


def verify(d, cfg):
    assert d["config"] == cfg and cfg["mode"] == "locked" and cfg["target"] == 50000
    arm, width, state = cfg["record_mode"], cfg["width"], cfg["state"]
    if "guest_readahead_kib" in cfg:
        assert d["read_ahead_kib"] == cfg["guest_readahead_kib"]
    n = width * cfg["bursts"]
    assert n == len(d["keys"]) == len(set(d["keys"]))
    assert 0 <= min(d["keys"]) <= max(d["keys"]) < 65536
    assert len(d["passes"]) == 3 and d["primers"] == 24
    assert d["before"] == (WARM if state == "warm" else [264, 264, 33])
    h, srv = d["hello"], d["server"]
    idx = h["index"]
    assert h["lookup"] == "rust" and h["fixed_file"] and idx["records"] == arm
    assert idx["mode"] == "locked" and idx["locked_bytes"] == 264 * 4096 and idx["fence_bytes"] == 6976
    assert idx["record_bitmap_bytes"] == (0 if arm == "whole" else 8192)
    assert h["tuning"]["cpu_map"] == dict(receiver=0, query=2, writers=[4, 6, 8], automatic_writers=False)
    assert srv["admission"]["target_us"] == cfg["target"] and srv["threads"] == 5
    s = srv["stats"]
    assert 3*n + 24 == s["received"] == s["completed"] == s["admitted"] == srv["admission"]["retired"]
    assert not any(s[k] for k in ("io_errors", "framing_errors", "rejected_full", "canceled",
                                  "record_population_errors", "expired_on_arrival"))
    # The primer misses skip every table. A last-row key is also larger
    # than the maximum of each earlier table in this interleaved fixture.
    visits = 8 * d["primers"] + 3 * sum(1 + k % 8 for k in d["keys"])
    skipped = 8 * d["primers"] + 3 * sum(k % 8 for k in d["keys"] if k >= 65536 - 8)
    assert s["tables_visited"] == visits and s["range_skips"] == skipped
    assert s["index_pages"] == s["mapped_pages"] == visits - skipped
    assert s["key_reads"] == 3*n == s["file_reads"] + s["mapped_values"]
    assert s["file_reads"] == s["whole_values"] == {"whole": 3*n, "hybrid": n, "reuse": 0, "reuse-random": 0}[arm]
    assert s["record_reuses"] == (0 if arm == "whole" else 2*n)
    assert s["file_sqes"] == s["file_cqes"] == s["file_reads"]
    assert s["file_bytes"] == 4112*s["file_reads"]
    assert s["advice_sqes"] == s["advice_cqes"] == s["record_populates"] == (n if arm.startswith("reuse") else 0)
    for j, row in enumerate(d["passes"]):
        assert len(row["ns"]) == n and min(row["ns"]) > 0
        assert len(row["issue_span_ns"]) == cfg["bursts"]
        assert len(row["cached"]) == 3 and sum(row["cached"]) == n
        assert min(row[k] for k in ("ops", "sectors", "minor", "major", "process_minor", "process_major")) >= 0
        if j == 0 and state == "cold":
            assert row["ops"] > 0 and row["sectors"] > 0 and row["cached"][0] >= width
        else:
            assert row["cached"] == [0, 0, n] and row["ops"] == row["sectors"] == 0


def metrics(rows):
    times = [t for row in rows for t in row["ns"]]
    n = len(times)
    late = sum(t > 2_000_000 for t in times)
    return dict(trials=len(rows), hits=n, p50_us=median(times)/1e3, p99_us=p99(times)/1e3,
                max_us=max(times)/1e3, late=late, late_pct=100*late/n,
                both_pages_absent_pct=100*sum(r["cached"][0] for r in rows)/n,
                both_pages_present_pct=100*sum(r["cached"][2] for r in rows)/n,
                reads_per_hit=sum(r["ops"] for r in rows)/n,
                kib_per_hit=sum(r["sectors"] for r in rows)/(2*n),
                query_minor=sum(r["minor"] for r in rows), query_major=sum(r["major"] for r in rows),
                server_minor=sum(r["process_minor"] for r in rows), server_major=sum(r["process_major"] for r in rows),
                issue_span_p50_us=median(t for r in rows for t in r["issue_span_ns"])/1e3)


def check(read, out):
    plan, meta, io = boot_metadata(read)
    keys, groups, positions, trials = {}, defaultdict(list), Counter(), []
    counts = Counter()
    for i, cfg in enumerate(plan):
        d = json.loads(gzip.decompress(read(f"trial-{i:03d}.json.gz")))
        verify(d, cfg)
        seed, state, width, arm = (cfg[k] for k in ("seed", "state", "width", "record_mode"))
        assert keys.setdefault(seed, d["keys"]) == d["keys"]
        positions[state, width, arm, i % 4] += 1
        counts[seed, state, width, arm] += 1
        for j, row in enumerate(d["passes"], 1):
            groups[state, width, arm, j].append(row)
            trials.append(dict(order=i+1, seed=seed, state=state, width=width, arm=arm,
                               read_ahead_kib=d["read_ahead_kib"], sweep=j, **metrics([row])))
    widths = {c["width"] for c in plan}
    assert counts == Counter((seed, state, width, arm) for seed in keys for state in ("warm", "cold")
                             for width in widths for arm in ("hybrid", "reuse", "whole", "reuse-random"))
    assert len({t["read_ahead_kib"] for t in trials}) == 1
    if len(keys) % 4 == 0:
        assert len(positions) == 32 * len(widths) and set(positions.values()) == {len(keys)//4}
    guest = sum(row["sectors"]*512 for values in groups.values() for row in values)
    assert io[-1][1] >= guest > 0
    summary = [dict(state=s, width=w, arm=a, sweep=j, **metrics(rows))
               for (s, w, a, j), rows in sorted(groups.items())]
    out.mkdir(parents=True)
    for name, rows in (("trials", trials), ("summary", summary)):
        with (out / (name + ".csv")).open("w") as f:
            writer = csv.DictWriter(f, fieldnames=rows[0], lineterminator="\n")
            writer.writeheader()
            for row in rows:
                writer.writerow({k: round(v, 6) if isinstance(v, float) else v for k, v in row.items()})
    print(f"Checked {len(plan)} servers, {sum(r['hits'] for r in trials):,} timed replies, "
          f"{guest:,} guest read bytes and {io[-1][1]:,} host read bytes including setup.")
    return plan, meta


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("source", type=Path)
    parser.add_argument("out", type=Path)
    parser.add_argument("--archive", action="store_true")
    args = parser.parse_args()
    if not __debug__:
        parser.error("Enable assertions")
    if args.source.is_dir():
        def read(name):
            return (args.source / name).read_bytes()
        assert "UKV_PERF PASS" in read("console.log").decode()
        plan, meta = check(read, args.out)
        if args.archive:
            meta.pop("uid", None)
            with ZipFile(args.out / "measurements.zip", "x") as z:
                z.writestr(ZipInfo("meta.json"), json.dumps(meta, indent=2), ZIP_DEFLATED)
                for name in ["plan.json", "host-io.csv", *(f"trial-{i:03d}.json.gz" for i in range(len(plan)))]:
                    z.writestr(ZipInfo(name), read(name))
    else:
        with ZipFile(args.source) as z:
            check(z.read, args.out)
