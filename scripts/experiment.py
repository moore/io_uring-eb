#!/usr/bin/env python3
"""Run the local experiment using the release binary. Only touches its own fixtures."""
import argparse
import csv
import ctypes
import hashlib
import json
import mmap
import os
from pathlib import Path
import platform
import subprocess as sp
import tempfile
from dataclasses import dataclass
from datetime import datetime, timezone

ROOT = Path(__file__).resolve().parents[1]
BIN = ROOT / "target/release/uring-kv"
RATES = (20000, 20000, 35000, 45000, 50000, 60000, 80000, 100000, 100000, 20000)
WINDOWS = (1, 1, 2, 4, 8, 16, 32, 32, 1)
SHORT = (20000, 20000, 40000, 60000, 100000, 20000)
STORAGE = (5000, 15000, 30000, 60000, 60000, 5000)
CONNS = 8


@dataclass(frozen=True)
class Case:
    suite: str
    name: str
    loads: tuple
    cap: int = 4
    ms: int = 1000
    deadline: int = 2000
    size: int = 4096
    records: int = 4096
    hot: int = 0
    warm: int = 100
    linked: bool = False

    @property
    def model(self):
        return "windows" if self.suite in ("window", "link") else "rates"


CASES = [
    Case("smoke", "smoke", (10000, 50000, 10000), ms=200),
    Case("rate", "wide", RATES, cap=16, ms=2000),
    Case("rate", "tight", RATES, ms=2000),
    Case("window", "window16", WINDOWS, cap=16),
    Case("window", "window4", WINDOWS),
    Case("link", "staged", (1, 1, 1)),
    Case("link", "linked", (1, 1, 1), linked=True),
    Case("sensitivity", "reference", SHORT),
    Case("sensitivity", "short", SHORT, deadline=500),
    Case("sensitivity", "long", SHORT, deadline=10000),
    Case("sensitivity", "small", SHORT, size=512),
    Case("sensitivity", "large", SHORT, size=16384),
    Case("sensitivity", "skew", SHORT, hot=80),
    Case("storage", "cold", STORAGE, ms=500, records=131072, warm=0),
    Case("storage", "mixed", STORAGE, ms=500, records=131072, warm=50),
    Case("storage", "resident", STORAGE, ms=500, records=131072),
]


def select(suite):
    if suite == "limits":
        # Supplemental comparison, kept separate from the original sweep.
        return [Case("limits", f"us{budget}-cap{cap}", (20000, 40000, 60000, 100000, 20000),
                     cap=cap, deadline=budget)
                for budget in (500, 2000, 10000) for cap in (1, 2, 4, 8, 16)]
    return [c for c in CASES if c.suite == suite or (suite == "all" and c.suite != "smoke")]


def residency(path):
    """mincore looks at residency without faulting the file into the page cache."""
    with path.open("rb") as f, mmap.mmap(f.fileno(), 0, access=mmap.ACCESS_COPY) as mapping:
        size = len(mapping)
        pages = (size + mmap.PAGESIZE - 1) // mmap.PAGESIZE
        result = (ctypes.c_ubyte * pages)()
        address = ctypes.addressof(ctypes.c_char.from_buffer(mapping))
        libc = ctypes.CDLL(None, use_errno=True)
        if libc.mincore(ctypes.c_void_p(address), ctypes.c_size_t(size), result):
            raise OSError(ctypes.get_errno(), "mincore")
        return round(100 * sum(v & 1 for v in result) / pages, 3)


def prepare(path, pct):
    # This is a newly built private fixture. Never drop the host's global caches.
    with path.open("rb") as f:
        if pct < 100:
            os.posix_fadvise(f.fileno(), 0, 0, os.POSIX_FADV_DONTNEED)
        os.posix_fadvise(f.fileno(), 0, 0, os.POSIX_FADV_RANDOM)
        remaining = path.stat().st_size * pct // 100
        while remaining:
            part = f.read(min(remaining, 1 << 20))
            if not part:
                raise EOFError(path)
            remaining -= len(part)
    return residency(path)


def counters(path):
    """Partition and loopback deltas include other activity on the host."""
    dev = path.stat().st_dev
    stat = Path(f"/sys/dev/block/{os.major(dev)}:{os.minor(dev)}/stat")
    values = {}
    if stat.exists():
        fields = [int(n) for n in stat.read_text().split()]
        values.update(disk_reads=fields[0], disk_read_bytes=fields[2] * 512,
                      disk_busy_ms=fields[9])
    lo = Path("/sys/class/net/lo/statistics/rx_bytes")
    if lo.exists():
        values["loopback_bytes"] = int(lo.read_text())
    return values


def save(path, rows):
    new = not path.exists()
    with path.open("a", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=rows[0].keys(), lineterminator="\n")
        if new:
            writer.writeheader()
        writer.writerows(rows)


def validate(case, samples, phases, final):
    assert len(phases) == len(case.loads)
    assert len(samples) == len(phases) * case.ms // 100
    for i, row in enumerate(phases):
        bins = [b for b in samples if b["phase"] == i]
        for key in ("offered", "sent", "timeouts", "hits", "misses", "rejected",
                    "late", "unsent", "useful_bytes"):
            assert row[key] == sum(b[key] for b in bins)
        # The matched database comparison can skip starts at the client cap.
        attempted = row["offered"] - row.get("limited", 0)
        assert row["hits"] + row["misses"] + row["timeouts"] + row["rejected"] == attempted
        assert row["sent"] + row["unsent"] == attempted
        assert row["late"] + row["unsent"] <= row["timeouts"]
        if case.model == "rates":
            assert row["offered"] == (case.loads[i] * case.ms + 999) // 1000
    stats = final["stats"]
    assert stats["received"] == sum(p["sent"] for p in phases)
    assert stats["io_errors"] == stats["framing_errors"] == 0
    assert stats["max_reads"] <= 32 and stats["max_pipes"] <= 64
    assert stats["max_queued"] <= 128 and stats["max_active"] <= CONNS * case.cap
    assert stats["max_outbound"] <= 64 << 20
    assert final["queued"] == final["active"] == final["reads"] == final["outbound"] == 0
    assert final["free_pipes"] == 64
    if case.linked:
        assert stats["full_chains"] > 0


def run(opts, case, rep, scratch):
    tag = {"case": case.name, "rep": rep}
    db = scratch / f"db-{case.records}-{case.size}"
    dims = ["--records", str(case.records), "--bytes", str(case.size)]
    if not db.exists():
        sp.run([BIN, "build", db, *dims], check=True)
    data = db / "records.bin"
    before = prepare(data, case.warm)
    server_cmd = ["taskset", "-c", str(opts.cpus[0]), BIN, "serve", db,
                  "--addr", "127.0.0.1:0", "--clients", str(CONNS),
                  "--trace-ms", "100", "--per-connection", str(case.cap)]
    if case.linked:
        server_cmd.append("--linked")
    duration = case.ms * len(case.loads) / 1000
    print(f"{case.name:12} {rep}/{opts.repeats}   {duration:g}s   {before:g}% resident", flush=True)
    with sp.Popen(server_cmd, stdout=sp.PIPE, text=True) as server:
        try:
            greeting = server.stdout.readline()
            if not greeting:
                raise RuntimeError("server startup failed; check io_uring access")
            ready = json.loads(greeting)
            client_cmd = ["taskset", "-c", str(opts.cpus[1]), BIN, "bench",
                          "--addr", ready["listen"], "--connections", str(CONNS),
                          "--phase-ms", str(case.ms), "--deadline-us", str(case.deadline),
                          "--hot-pct", str(case.hot), "--seed", str(41+rep),
                          f"--{case.model}", ",".join(map(str, case.loads)), *dims]
            initial = counters(data)
            with tempfile.TemporaryFile(mode="w+") as output, sp.Popen(client_cmd, stdout=output) as client:
                try:
                    raw, _ = server.communicate(timeout=duration+12)
                    delta = {k: v-initial[k] for k, v in counters(data).items()}
                    if client.wait(timeout=10) or server.returncode:
                        raise RuntimeError("benchmark process failed")
                finally:
                    if client.poll() is None:
                        client.terminate()
                output.seek(0)
                rows = [json.loads(line) for line in output]
        finally:
            if server.poll() is None:
                server.terminate()
    trace = [json.loads(line) for line in raw.splitlines()]
    final = trace[-1]
    assert final["kind"] == "final"
    phases = [r for r in rows if r["kind"] == "phase"]
    samples = [r for r in rows if r["kind"] == "sample"]
    validate(case, samples, phases, final)
    save(opts.out / "phases.csv", [tag | p for p in phases])
    save(opts.out / "client.csv", [tag | p for p in samples])
    save(opts.out / "server.csv", [tag | {k:v for k,v in r.items() if k != "stats"} |
                                  r["stats"] for r in trace])
    save(opts.out / "runs.csv", [tag | dict(model=case.model, cap=case.cap,
         deadline_us=case.deadline, records=case.records, bytes=case.size, hot_pct=case.hot,
         seed=41+rep, linked=case.linked, pipe_bytes=ready["pipe_bytes"],
         client_cpu_us=rows[0]["cpu_us"], server_cpu_us=final["cpu_us"],
         elapsed_us=final["elapsed_us"], resident_before=before,
         resident_after=residency(data), **delta)])
    print("    goodput", " ".join(str(round(p["goodput"])) for p in phases), flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--out", type=Path, required=True, help="new directory for run data")
    parser.add_argument("--suite", choices=["all", "limits"] + sorted({c.suite for c in CASES}), default="smoke")
    parser.add_argument("--repeats", type=int, default=3)
    parser.add_argument("--cpus", type=int, nargs=2, default=[4, 8], metavar=("SERVER","CLIENT"))
    opts = parser.parse_args()
    if opts.repeats < 1 or len(set(opts.cpus)) < 2 or not set(opts.cpus) <= os.sched_getaffinity(0):
        parser.error("use at least one repetition and two distinct available CPUs")
    if not BIN.is_file():
        parser.error("cargo build --release --locked first")
    opts.out.mkdir(parents=True, exist_ok=False)
    cpu = next((s.split(":")[1].strip() for s in Path("/proc/cpuinfo").read_text().splitlines()
                if s.startswith("model name")), platform.machine())
    info = dict(utc=datetime.now(timezone.utc).isoformat(), cpu=cpu, cpus=opts.cpus,
                uid=os.getuid(), kernel=platform.release(), suite=opts.suite, repeats=opts.repeats,
                binary_sha256=hashlib.sha256(BIN.read_bytes()).hexdigest(),
                rustc=sp.check_output(["rustc","--version"],text=True).strip(),
                filesystem=sp.check_output(["findmnt","-no","FSTYPE","-T",BIN],text=True).strip(),
                connections=CONNS, sample_ms=100, miss_every=20)
    (opts.out / "environment.json").write_text(json.dumps(info, indent=2)+"\n")
    cases = select(opts.suite)
    with tempfile.TemporaryDirectory(dir=BIN.parents[1], prefix="fixtures-") as tmp:
        for rep in range(1, opts.repeats+1):
            for case in cases if rep % 2 else reversed(cases):
                run(opts, case, rep, Path(tmp))


if __name__ == "__main__":
    main()
