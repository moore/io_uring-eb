"""Two independent TCP clients on a disposable copy of the 65,536-key file."""
import argparse
import contextlib
import ctypes
import gzip
import json
import mmap
import os
from pathlib import Path
import random
import socket
import tempfile
import time

from bench import WORK, SERVER, CLIENT, MAP, now, fixture, sha, status, tune
from cold import (PAGE, RECORDS, WARM, layout, observe, resident, counters,
                  req, replies, timed)


def expected(state):
    # These are residency requirements, checked independently of the request.
    if state in ("warm", "stale-warm"):
        return ["1" * 33] * 8
    if state in ("seven", "stale"):
        return ["1" * 33] + ["0" * 33] * 7
    if state == "interior":
        return ["1" * 33] + ["1" + "0" * 32] * 7
    raise ValueError(state)


def cool(fd, addr, extents, state):
    if state in ("warm", "stale-warm"):
        return observe(addr, extents)
    # Never flush system caches. Only advise the private test file.
    keep = int(state == "interior")
    for _ in range(10):
        for offset, count in extents[1:]:
            os.posix_fadvise(fd, offset + keep * PAGE, (count - keep) * PAGE, os.POSIX_FADV_DONTNEED)
        before = observe(addr, extents)
        if before == expected(state):
            return before
        time.sleep(.003)
    raise RuntimeError(f"cannot reproduce {state}: {before}")


def measure(binary, db, fd, addr, extents, body, mode, state, seed, options):
    with tune.run(SERVER, [binary, "serve", db, "--addr", "127.0.0.1:0",
                           "--clients", "2", "--cpu-map", MAP, *options,
                           *tune.buffered_record_args(binary)]) as proc:
        hello = json.loads(proc.stdout.readline())
        host, port = hello["listen"].rsplit(":", 1)
        threads = tune.ready(proc, len(SERVER), server=True)
        affinity = [sorted(os.sched_getaffinity(int(t.name))) for t in threads]
        with contextlib.ExitStack() as conns:
            sockets = [conns.enter_context(socket.create_connection((host, int(port)), timeout=4))
                       for _ in range(2)]
            for sock in sockets:
                sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
            for seq in range(1, WARM + 1):
                sock = sockets[(seq - 1) % 2]
                sock.sendall(req(seq, 0))
                replies([sock], {seq: (sock, 0, body)})
            for off, pages in extents:
                assert len(os.pread(fd, PAGE * pages, off)) == PAGE * pages
            before = cool(fd, addr, extents, state)
            assert before == expected(state)
            assert resident(addr, extents[0][0] + 33 * PAGE, 2) == "11"
            memory = status(proc.pid)
            start = counters(proc.pid, threads[1])
            assert observe(addr, extents) == before
            timing = timed(sockets, body)
            end = counters(proc.pid, threads[1])
            after = observe(addr, extents)
            delta = {k: end[k] - v for k, v in start.items()}
        srv = json.loads(proc.communicate(timeout=6)[0])
        assert proc.returncode == 0
    return dict(mode=mode, state=state, seed=seed, before=before, after=after, timing=timing,
                delta=delta, hello=hello, memory=memory, affinity=affinity, server=srv)


def verify(d):
    assert d["affinity"] == [[c] for c in SERVER]
    assert d["before"] == expected(d["state"])
    assert d["memory"]["VmLck"] == d["hello"]["index"]["locked_bytes"]
    assert len(d["after"]) == 8
    for b in d["after"]:
        assert len(b) == 33 and all(b[i] == "1" for i in [0, 17, 25, 29, 31, 32])
    s = d["server"]["stats"]
    assert s["completed"] == s["admitted"] == s["received"] == s["searches"] == WARM + 2
    assert s["key_reads"] == s["file_reads"] == WARM + 1
    assert s["tables_visited"] == WARM + 1 + 8
    assert s["index_pages"] == WARM + 1 + 8 * 6
    assert not any(s[k] for k in ("framing_errors", "canceled", "io_errors", "rejected_full"))
    cfg = dict(case=[2, 5, 1, 4096, 20, 700, []], lsm_index=d["mode"], lsm_tables=8, records=RECORDS)
    tune.check_file_reads(cfg, d["hello"]["tuning"], s, WARM + 1)
    t = d["timing"]
    assert min(t["hit_ns"], t["miss_ns"], t["offset_ns"]) > 0
    assert sorted(t["order"]) == [WARM + 1, WARM + 2]
    assert all(x >= 0 for x in d["delta"].values())


def plan(args):
    for i in range(args.reps):
        seed = args.seed + i
        cases = [("buffered", "warm"), ("first", "warm"), ("locked", "warm"),
                 ("buffered", "seven"), ("first", "interior"), ("buffered", "interior")]
        random.Random(seed).shuffle(cases)
        for mode, state in cases:
            yield mode, state, seed, ["--lsm-index", mode]


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("tag")
    p.add_argument("--binary", type=Path, default=WORK / "fixed/uring-kv")
    p.add_argument("--seed", type=int, default=55000)
    p.add_argument("--reps", type=int, default=100)
    args = p.parse_args()
    if not __debug__ or not args.tag.isidentifier():
        p.error("use a fresh output tag with assertions enabled")
    out = WORK / args.tag
    out.mkdir(parents=True)
    jobs = list(plan(args))
    (out / "plan.json").write_text(json.dumps(jobs, indent=2))
    os.sched_setaffinity(0, {CLIENT[0]})
    src = fixture(args.binary, RECORDS, 8)
    with (fixture(args.binary, RECORDS, 0) / "records.bin").open("rb") as f:
        body = f.read(PAGE)
    with tempfile.TemporaryDirectory(dir=out) as tmp:
        db = Path(tmp) / "private"
        with src.open("rb") as inp, db.open("xb", buffering=0) as dst:
            while buf := inp.read(PAGE):
                assert len(buf) == PAGE and dst.write(buf) == PAGE
            os.fsync(dst.fileno())
        assert sha(db) == sha(src)
        meta = dict(server=sha(args.binary), fixture=sha(src), kernel=os.uname().release)
        (out / "meta.json").write_text(json.dumps(meta))
        with db.open("rb") as f, mmap.mmap(f.fileno(), 0, access=mmap.ACCESS_COPY) as observer:
            fd = f.fileno()
            os.posix_fadvise(fd, 0, 0, os.POSIX_FADV_RANDOM)
            extents = layout(fd)
            assert os.pread(fd, PAGE, extents[0][0] + 33 * PAGE + 16) == body
            addr = ctypes.addressof(ctypes.c_char.from_buffer(observer))
            for i, job in enumerate(jobs):
                d = measure(args.binary, db, fd, addr, extents, body, *job)
                with gzip.open(out / f"trial-{i:04d}.json.gz", "wt") as f:
                    json.dump(d, f, separators=(",", ":"))
                verify(d)
                print(f"{i+1}/{len(jobs)}", *job[:3], d["timing"]["hit_ns"] / 1000,
                      d["delta"]["majflt"], d["delta"]["read_bytes"], flush=True)


if __name__ == "__main__":
    main()
