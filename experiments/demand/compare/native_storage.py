"""Native cold-record intervention on an isolated benchmark file and loopback TCP."""
import argparse
import gzip
import json
import os
from pathlib import Path
import random
import struct
import subprocess
import tempfile

from native_warm import (BIN, MAP, PAGE, PAGES, SERVER, WORK, fault_counts, fixture, machine, sha, tune, warm)

BURSTS = BIN.with_name("native-bursts")
READERS = ("direct", "hybrid", "reuse", "direct-random")
N = 1024
FRACTIONS = (0, 1, 4, 8, 16, 32, 64, 128, 256, 512, N)
GAP = 20_000
RARE = (0, 1, 2, 4, 8, 16)


def cases(reps, smoke=False, rare=False):
    # Cold counts are exact. Use the same query order for every mix within a seed.
    if rare:
        # Independent key orders to resolve the low-miss region. For each point
        # both readers go first in exactly half the paired experiments.
        for i in range(reps):
            seed = 65000+i
            for cold in random.Random(seed).sample(RARE, len(RARE)):
                readers = ("direct", "hybrid")
                if (i + RARE.index(cold)) % 2:
                    readers = readers[::-1]
                for reader in readers:
                    yield dict(kind="repeat", width=32, seed=seed, cold=cold, reader=reader)
        return
    groups = [("first", 32, k) for k in FRACTIONS]
    groups += [("repeat", 32, k) for k in FRACTIONS[:-1]]
    groups += [("first", w, k) for w in (1, 8) for k in (0, N)]
    groups += [("pair", 2, k) for k in (0, N)]
    if smoke:
        groups = [("first", 32, N), ("first", 32, 1), ("repeat", 32, 32), ("pair", 2, N)]
    for i in range(reps):
        seed = 64000+i
        for kind, width, cold in random.Random(seed).sample(groups, len(groups)):
            # Balanced positions and preceding reader in each block of four seeds.
            start = i + groups.index((kind, width, cold))
            for j in (0, 1, -1, 2):
                yield dict(kind=kind, width=width, seed=seed, cold=cold, reader=READERS[(start+j) % 4])


def page(key):
    # Fixture has eight interleaved tables, 33 index pages each, 4,112 bytes per row.
    return 1 + key % 8 * (33 + 8192 + 32) + 33 + (key//8)*4112//PAGE


def order(cfg):
    rng = random.Random(cfg["seed"])
    # One row per 64-row region. Vary offset and table, and shuffle globally.
    # The 40-page eviction windows stay disjoint, away from indexes and key zero.
    keys = [8*(region*64 + rng.randrange(24, 40)) + t for t in range(8) for region in range(128)]
    rng.shuffle(keys)
    pages = sorted(map(page, keys))
    assert len(set(keys)) == N and min(b-a for a, b in zip(pages, pages[1:])) >= 49
    ranked = rng.sample(keys, N)
    return keys, set(ranked[:cfg["cold"]])


def pte_count(pid, base, keys):
    """Present pages in the server's record view. No physical addresses are needed."""
    with open(f"/proc/{pid}/pagemap", "rb") as f:
        buf = os.pread(f.fileno(), 8*PAGES, (base//PAGE)*8)
    assert len(buf) == 8*PAGES
    return sum(struct.unpack_from("=Q", buf, 8*(page(key)+j))[0] >> 63 for key in keys for j in (0, 1))


def record_mapping(pid, db):
    matches = []
    for line in Path(f"/proc/{pid}/maps").read_text().splitlines():
        entry = line.split(maxsplit=5)
        if len(entry) != 6 or entry[5] != str(db) or int(entry[2], 16) != 0:
            continue
        a,b = [int(x, 16) for x in entry[0].split("-")]
        if b-a == PAGES*PAGE and entry[1] == "r--p":
            matches.append(a)
    base, = matches
    return base


def send(client, keys, gap=0):
    client.stdin.write(json.dumps(dict(keys=keys, gap_ns=gap)) + "\n")
    client.stdin.flush()
    result = json.loads(client.stdout.readline())
    assert len(result["ns"]) == len(keys)
    return result


def run_client(client, cfg, db, server, query):
    pid = server.pid
    width = cfg["width"]
    keys, cold = order(cfg)
    # Cache and map a sacrificial row outside the test. All connections receive
    # two full responses before timing. Every timed target remains untouched.
    send(client, [0])
    send(client, [0]*(2*width))
    base = record_mapping(pid, db)
    assert pte_count(pid, base, keys) == 0
    # Only our private regular file. No global cache drop, mmap writes or sysctls.
    with db.open("rb") as f:
        for key in sorted(cold):
            os.posix_fadvise(f.fileno(), (page(key)-19)*PAGE, 40*PAGE, os.POSIX_FADV_DONTNEED)
    if cfg["kind"] == "repeat":
        hot = [key for key in keys if key not in cold]
        for _ in range(2):
            assert send(client, hot)["resident"] == [2]*len(hot)
    pair = cfg["kind"] == "pair"
    timed = [k for key in keys for k in (key, 0)] if pair else keys
    ptes = [pte_count(pid, base, keys)]
    passes = []
    process = Path(f"/proc/{pid}")
    # Endpoint sweeps keep the exact same key order on the next two visits.
    count = 3 if cfg["kind"] == "first" and cfg["cold"] in (0, N) else 1
    for _ in range(count):
        start = tune.read_bytes(pid), *fault_counts(query), *fault_counts(process)
        row = send(client, timed, GAP if pair else 0)
        end = tune.read_bytes(pid), *fault_counts(query), *fault_counts(process)
        fields = ("read_bytes", "query_minor", "query_major", "process_minor", "process_major")
        row.update({k: b-a for k, a, b in zip(fields, start, end, strict=True)})
        ptes.append(pte_count(pid, base, keys))
        passes.append(row)
    return ptes, passes


def trial(db, cfg):
    width = str(cfg["width"])
    args = [BIN, "serve", db, "--addr", "127.0.0.1:0", "--clients", width, "--cpu-map", MAP,
            "--target-us", "50000", "--lsm-index", "locked", "--lsm-fences",
            "--lsm-records", cfg["reader"]]
    with tune.run(SERVER, args) as server:
        hello = json.loads(server.stdout.readline())
        tasks = tune.ready(server, 5, server=True)
        affinity = [sorted(os.sched_getaffinity(int(t.name))) for t in tasks]
        warm(db)
        with subprocess.Popen(["taskset", "-c", "10,12", BURSTS, hello["listen"], width, db],
                              stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True) as client:
            try:
                ptes, passes = run_client(client, cfg, db, server, tasks[1])
                client.stdin.close()
                assert client.wait(timeout=5) == 0
            finally:
                if client.poll() is None:
                    client.kill()
        result = json.loads(server.communicate(timeout=5)[0])
        assert server.returncode == 0
    return dict(config=cfg, hello=hello, server=result, affinity=affinity, ptes=ptes, passes=passes)


def validate(d, cfg):
    assert d["config"] == cfg and d["affinity"] == [[c] for c in SERVER]
    h, srv = d["hello"], d["server"]
    kind, reader, width, cold = (cfg[k] for k in ("kind", "reader", "width", "cold"))
    direct = reader.startswith("direct")
    assert h["lookup"] == "rust" and h["fixed_file"] and h["tuning"]["lsm_tables"] == 8
    idx = h["index"]
    assert idx["mode"] == "locked" and idx["fence_bytes"] == 6976 and idx["records"] == reader
    assert idx["locked_bytes"] == 264 * PAGE and idx["record_bitmap_bytes"] == (0 if direct else 8192)
    assert srv["admission"]["target_us"] == 50000 and srv["threads"] == 5
    s = srv["stats"]
    assert not any(s[k] for k in ("io_errors", "framing_errors", "rejected_full", "canceled",
                                 "record_population_errors", "expired_on_arrival", "tombstones"))
    keys, dropped = order(cfg)
    timed = [k for key in keys for k in (key, 0)] if kind == "pair" else keys
    seen = [key for key in keys if key not in dropped] if kind == "repeat" else []
    passes = d["passes"]
    assert len(passes) == (3 if kind == "first" and cold in (0, N) else 1)
    sent = 1 + 2*width + 2*len(seen) + len(passes)*len(timed)
    assert s["received"] == sent == s["admitted"] == s["completed"] == srv["admission"]["retired"]
    assert s["key_reads"] == s["searches"] == sent == s["file_reads"] + s["mapped_values"]
    visits = 1 + 2*width + sum(1+k%8 for k in seen)*2 + sum(1+k%8 for k in timed)*len(passes)
    assert s["tables_visited"] == s["index_pages"] == s["mapped_pages"] == visits
    assert s["file_sqes"] == s["file_cqes"] == s["file_reads"] == s["whole_values"] == (
        N+1 if reader == "hybrid" else 0)
    assert s["file_bytes"] == 4112*s["file_reads"]
    assert s["advice_sqes"] == s["advice_cqes"] == s["record_populates"] == (N+1 if reader == "reuse" else 0)
    assert s["direct_candidates"] == (sent if direct else 0)
    assert s["record_reuses"] == (0 if direct else sent-N-1)
    assert d["ptes"][0] == len(seen)*2 and len(d["ptes"]) == len(passes)+1
    for i, row in enumerate(passes):
        assert len(row["issued"]) == len(row["resident"]) == len(row["ns"]) == len(timed)
        assert min(row["ns"]) > 0 and len(timed) % width == 0
        assert min(row[k] for k in ("query_major", "query_minor", "process_major",
                                     "process_minor", "read_bytes")) >= 0
        for j in range(0, len(timed), width):
            offsets = row["issued"][j:j+width]
            assert offsets[0] == 0 and sorted(offsets) == offsets
            if kind == "pair":
                assert offsets[1] >= GAP
        expect = [0 if i == 0 and k in dropped else 2 for k in timed]
        assert row["resident"] == expect, (i, sum(a!=b for a,b in zip(row["resident"], expect)), cfg)
        assert d["ptes"][i+1] == (2*len(seen) if i == 0 and reader == "hybrid" else 2*N), d["ptes"]
        assert (row["read_bytes"] > 0) == (i == 0 and cold > 0), row["read_bytes"]
        if not direct or i or not cold:
            assert row["query_major"] == 0, row["query_major"]


def run(out, reps, smoke, rare):
    plan = list(cases(reps, smoke, rare))
    out.mkdir(parents=True)
    os.sched_setaffinity(0, {1})
    with tempfile.TemporaryDirectory(dir=out) as tmp:
        db = Path(tmp)/"private.lsm"
        fixture(db)
        host = machine(db)
        host.update(client=sha(BURSTS), generator_cpus=[10,12])
        meta = dict(machine=host, plan=plan, reps=reps, smoke=smoke, rare=rare)
        (out/"meta.json").write_text(json.dumps(meta, indent=2))
        for i, cfg in enumerate(plan):
            d = trial(db, cfg)
            with gzip.open(out/f"trial-{i:04d}.gz", "wt", compresslevel=2) as f:
                json.dump(d, f, separators=(",", ":"))
            validate(d, cfg)
            t = d["passes"][0]
            times = sorted(t["ns"])
            print(f"{i+1}/{len(plan)} {cfg['seed']} {cfg['kind']} w={cfg['width']} cold={cfg['cold']} "
                  f"{cfg['reader']} p50={times[len(times)//2]/1000:.1f} p99={times[len(times)*99//100]/1000:.1f} "
                  f"major={t['query_major']} KiB={t['read_bytes']//1024}", flush=True)


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("tag")
    p.add_argument("--reps", type=int, default=12)
    variant = p.add_mutually_exclusive_group()
    variant.add_argument("--smoke", action="store_true")
    variant.add_argument("--rare", action="store_true", help="New key orders for sparse misses at width 32")
    args = p.parse_args()
    if not __debug__ or not args.tag.isidentifier() or args.reps < 1:
        p.error("Use a fresh tag and keep assertions enabled")
    run(WORK/args.tag, 1 if args.smoke else args.reps, args.smoke, args.rare)
