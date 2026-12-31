"""Check each KVM server result and retain device counters and per-burst timing."""
import gzip
import json
import math
import os
from collections import defaultdict
from hashlib import sha256
from statistics import median

PAGES = 1 + 8 * (33 + 8192 + 32)
WARM = [PAGES, 264, 35]
MISS = 65536


def verify(d):
    c, h, srv, rows = (d[k] for k in ("config", "hello", "server", "bursts"))
    s = srv["stats"]
    mode, state, w = c["mode"], c["state"], c["width"]
    pair = state not in ("warm", "cold")
    ebpf = mode == "ebpf"
    primers = 27 if state in ("stale", "ready") else 24
    assert d["primers"] == primers and len(rows) == c["bursts"]
    assert h["lookup"] == ("ebpf" if ebpf else "rust") and h["fixed_file"]
    assert h["tuning"]["cpu_map"] == dict(receiver=0, query=2, writers=[4,6,8], automatic_writers=False)
    assert srv["threads"] == 5
    assert h["index"]["mode"] == (mode if mode in ("locked", "advisory") else "buffered")
    assert h["index"]["locked_bytes"] == (264*4096 if mode == "locked" else 0)
    assert bool(h["index"].get("fence_bytes", 0)) == (mode == "fences")
    assert srv["admission"]["target_us"] == c["target"] == (700 if pair else 50000)
    total = primers + len(rows) * w
    assert total == s["completed"] == s["searches"] == s["admitted"] == s["received"]
    assert not any(s[k] for k in ("framing_errors","io_errors","rejected_full","canceled","tombstones"))
    assert s["key_reads"] == s["file_reads"] == 24 + (1 if pair else w * len(rows))
    assert s["file_sqes"] == s["file_cqes"] and s["advice_sqes"] == s["advice_cqes"]
    if ebpf:
        assert s["bpf_jit_bytes"] > 0 and 1 <= total/s["bpf_enters"] <= 16
    else:
        assert not s["population_errors"] and not s["discard_errors"]
        assert s["file_sqes"] >= s["file_reads"] + s["key_reads"] + s["index_pages"] - s["mapped_pages"]
    if mode == "advisory":
        assert h["index"]["eligible_limit"] == 96 and s["replacements"] == 0
        assert s["promotions"] == (1 if state == "known" else 48)
    seen = set()
    tables = 24 + (primers-24)*8
    for b in rows:
        assert len(b["keys"]) == len(b["issued"]) == len(b["ns"]) == w
        assert sorted(b["issued"]) == b["issued"] and min(b["ns"]) > 0
        assert min(b[k] for k in ("major", "minor", "sectors", "ops")) >= 0
        if pair:
            assert len(rows) == 1 and b["keys"] == [MISS,0]
            assert b["issued"][1] - b["issued"][0] >= (500000 if state == "gap500" else 19000)
            if ebpf:
                # All primers were issued serially and awaited individually.
                assert s["bpf_enters"] - primers in (1,2)
                assert s["max_searches"] == 3 - (s["bpf_enters"] - primers)
            tables += 9
        else:
            assert all(0 <= k < MISS for k in b["keys"])
            seen.update(b["keys"])
            tables += sum(1+k%8 for k in b["keys"])
        if state in ("warm", "ready"):
            assert b["before"] == b["after"] == WARM and b["sectors"] == b["ops"] == 0
        else:
            if state == "cold":
                assert b["before"] == ([264,264,33] if mode == "locked" else [0,0,0])
            else:
                assert b["before"] == [PAGES-7*33,33,35] and b["after"][1] >= 33 + 7 * 6
            assert b["sectors"] > 0 and b["ops"] > 0 and b["after"][0] > b["before"][0]
    assert pair or len(seen) == w * len(rows)
    assert s["tables_visited"] == tables
    if mode == "fences":
        assert s["index_pages"] + s["range_skips"] == tables
    if mode == "locked":
        assert s["mapped_pages"] == s["index_pages"]
    if pair:
        assert s["index_pages"] == 25 + 48 * (primers - 23)


def boot_metadata(read):
    raw = read("plan.json")
    plan, meta = json.loads(raw), json.loads(read("meta.json"))
    io = [list(map(int,row.split(","))) for row in read("host-io.csv").decode().splitlines()]
    assert len(io) == len(plan) and [x[0] for x in io] == list(range(len(plan)))
    assert all(b[1] >= a[1] for a,b in zip(io,io[1:]))
    assert meta["files"]["/ukv-plan.json"] == sha256(raw).hexdigest()
    assert "ext4 vda=" in meta["fs"] and "ro=1" in meta["fs"]
    assert "online=0-15" in meta["boot"] and set(map(int,meta["vcpus"])) == set(range(16))
    assert meta["args"][:2] == ["-accel","kvm"]
    disk = meta["test_disk"]
    assert disk["read_only"] and disk["cache"] == "none" and disk["aio"] == "native"
    assert disk["flags"] and all(f & os.O_DIRECT and f & os.O_ACCMODE == os.O_RDONLY for f in disk["flags"])
    return plan, meta, io


def boot(name, read):
    plan, meta, io = boot_metadata(read)
    layout = {}
    subsets = defaultdict(set)
    data = []
    for i, cfg in enumerate(plan):
        d = json.loads(gzip.decompress(read(f"trial-{i:03d}.json.gz")))
        assert cfg == d["config"]
        verify(d)
        seed, mode, state, w = (cfg[k] for k in ("seed","mode","state","width"))
        burst = state in ("warm","cold")
        s = d["server"]["stats"]
        n = cfg["bursts"] * w
        if burst:
            keys = [b["keys"] for b in d["bursts"]]
            assert layout.setdefault((seed,w),keys) == keys
        group = "arrival" if state.startswith("gap") else ("burst" if burst else "pair")
        key = seed, group, w
        assert (mode,state) not in subsets[key]
        subsets[key].add((mode,state))
        for j, b in enumerate(d["bursts"]):
            data.append(dict(boot=name, trial=i, seed=seed, mode=mode, state=state, width=w, burst=j,
                             ops=b["ops"], sectors=b["sectors"], minor=b["minor"], major=b["major"],
                             elapsed=max(a+t for a,t in zip(b["issued"],b["ns"]))-b["issued"][0],
                             issue=b["issued"][-1]-b["issued"][0], ns=b["ns"],
                             index=(s["index_pages"]-d["primers"])/n if burst else None,
                             enters=(s["bpf_enters"]-24)/n if mode=="ebpf" else None))
    for (_,group,_), cells in subsets.items():
        if group == "arrival":
            assert cells == {(m,s) for m in ("ebpf","buffered") for s in ("gap19","gap500")}
        elif group == "burst":
            assert cells == {(m,s) for m in ("ebpf","buffered","locked","fences") for s in ("warm","cold")}
        else:
            assert cells == {("buffered","known"), ("ebpf","known"), ("advisory","known"),
                             ("advisory","stale"), ("advisory","ready")}
    sectors = sum(r["sectors"] for r in data)
    # Host samples include startup, unlike the bracketed guest sector deltas.
    assert io[-1][1] >= sectors*512 > 0
    details = dict(boot=name, trials=len(plan), bursts=len(data), guest_read_bytes=sectors*512,
                   host_read_bytes=io[-1][1], kernel_sha256=meta["kernel_sha256"],
                   db_sha256=meta["files"]["/tmp/db"], rust_sha256=meta["files"]["/uring-kv"],
                   ebpf_sha256=meta["files"]["/uring-ebpf"])
    return details, data


def p99(xs):
    return sorted(xs)[math.ceil(.99*len(xs))-1]


def aggregate(data):
    groups = defaultdict(list)
    for r in data:
        groups[r["state"],r["width"],r["mode"]].append(r)
    for (state,width,mode),rows in sorted(groups.items()):
        paired = state not in ("warm","cold")
        by_boot = defaultdict(list)
        for r in rows:
            by_boot[r["boot"]].extend(r["ns"][1:] if paired else r["ns"])
        ns = [t for samples in by_boot.values() for t in samples]
        tails = [p99(samples)/1000 for samples in by_boot.values()]
        cold = [r["ns"][0] for r in rows] if paired else []
        n = len(rows)
        yield dict(state=state,width=width,mode=mode,boots=len(by_boot),
                   bursts=n, gets=len(ns),p50_us=median(ns)/1000,p99_us=p99(ns)/1000,
                   boot_p99_min_us=min(tails), boot_p99_max_us=max(tails),
                   late=sum(t>2_000_000 for t in ns), late_pct=100*sum(t>2_000_000 for t in ns)/len(ns),
                   miss_us=median(cold)/1000 if paired else None,
                   miss_p99_us=p99(cold)/1000 if paired else None,
                   miss_late=sum(t>2_000_000 for t in cold) if paired else None,
                   hot_first=sum(r["ns"][1]+r["issue"] < r["ns"][0] for r in rows) if paired else None,
                   span_us=median(r["elapsed"] for r in rows)/1000, issue_us=median(r["issue"] for r in rows)/1000,
                   ops_per_burst=sum(r["ops"] for r in rows)/n,
                   kib_per_burst=sum(r["sectors"] for r in rows)/2/n,
                   q_major=sum(r["major"] for r in rows),q_minor=sum(r["minor"] for r in rows),
                   pages_per_get=sum(r["index"] for r in rows)/n if not paired else None,
                   bpf_gets_per_enter=n/sum(r["enters"] for r in rows) if rows[0]["enters"] else None,
                   together=sum(r["enters"]==0.5 for r in rows) if paired and mode=="ebpf" else None)
