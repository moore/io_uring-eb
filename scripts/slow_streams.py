"""Exercise fragmented GETs on a private Linux loopback server."""

import argparse
from contextlib import ExitStack
from heapq import merge
import json
import os
from pathlib import Path
import select
import socket
import struct
import subprocess
import tempfile
import time

import tune


ROOT = Path(__file__).resolve().parents[1]
QUERY = struct.Struct("!QQHQ")
HEADER = struct.Struct("!QBI")


def read_exact(stream, length):
    data = bytearray()
    while len(data) < length:
        part = stream.recv(length - len(data))
        if not part:
            raise RuntimeError("unexpected EOF")
        data.extend(part)
    return data


def cpu_seconds(pid):
    # Linux process CPU, including kernel time. Measure only the timed part.
    fields = Path(f"/proc/{pid}/stat").read_text().rsplit(")", 1)[1].split()
    return (int(fields[11]) + int(fields[12])) / os.sysconf("SC_CLK_TCK")


def measure_idle(pid, duration_ms):
    """Measure a quiet interval with connected peers and no complete GETs."""
    if not duration_ms:
        return {}
    start = time.monotonic()
    cpu = cpu_seconds(pid)
    time.sleep(duration_ms / 1000)
    used = cpu_seconds(pid) - cpu
    elapsed = time.monotonic() - start
    return dict(idle_wall_ms=round(elapsed * 1000), idle_cpu_ms=round(used * 1000),
                idle_tick_ms=1000 / os.sysconf("SC_CLK_TCK"))


def events(count, duration_ms):
    # An ordered schedule without an event list per stream.
    def series(step, delay):
        for i in range(count):
            yield delay + (duration_ms - 800) * i / count, step, i
    return merge(*(series(step, delay)
                   for step, delay in enumerate((100, 230, 400, 460, 520, 680))))


def exercise(args, snapshot, server, addr):
    host, port = addr.split(":")
    count = args.connections - args.busy
    with (snapshot / "records.bin").open("rb") as data:
        expected = data.read(4096)
    queries = [QUERY.pack(i + 1, (args.ms + 5000) * 1000, 8, 0) for i in range(count)]
    with ExitStack() as stack:
        peers = []
        for query in queries:
            s = stack.enter_context(socket.socket())
            s.settimeout(5)
            s.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
            s.setsockopt(socket.IPPROTO_TCP, socket.TCP_MAXSEG, 1460)
            s.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 8192)
            s.connect((host, int(port)))
            s.sendall(query[:3])
            peers.append(s)

        # Exclude the connect backlog from the measured interval.
        fds = Path(f"/proc/{server.pid}/fd")
        end = time.monotonic() + 10
        while sum(os.readlink(fd).startswith("socket:") for fd in fds.iterdir()) < count + 1:
            if time.monotonic() >= end:
                raise RuntimeError("incomplete accept backlog, check the open-file limit")
            time.sleep(.01)

        # Each stream carries one GET. A refused GET will never become
        # readable, so no single quiet socket may hold up the schedule.
        hits = set()
        quiet = {}
        late = select.poll()

        def check_header(i):
            ident, status, length = HEADER.unpack(read_exact(peers[i], HEADER.size))
            if (ident, status, length) != (i + 1, 0, len(expected)):
                raise RuntimeError("incorrect slow response")
            hits.add(i)

        report = measure_idle(server.pid, args.idle_ms)
        start_cpu = cpu_seconds(server.pid)
        if args.busy:
            cmd = [args.binary, "bench", "--addr", addr, "--connections", "8",
                   "--rates", "700000", "--phase-ms", str(args.ms)]
            if not args.independent:
                cmd.extend(["--max-live-total", "64"])
            bench = stack.enter_context(subprocess.Popen(cmd, stdout=subprocess.PIPE, text=True))
            stack.callback(bench.kill)
        start = time.monotonic()
        for due, step, i in events(count, args.ms):
            delay = start + due / 1000 - time.monotonic()
            if delay > 0:
                time.sleep(delay)
            s = peers[i]
            if step < 3:
                bounds = (3, 17, 25, 26)
                s.sendall(queries[i][bounds[step]:bounds[step+1]])
            elif step == 3:
                ready = select.poll()
                ready.register(s, select.POLLIN)
                if ready.poll(0):
                    check_header(i)
                else:
                    quiet[s.fileno()] = i
                    late.register(s, select.POLLIN)
            elif i in hits:
                part = expected[:1024] if step == 4 else expected[1024:]
                if read_exact(s, len(part)) != part:
                    raise RuntimeError("incorrect slow payload")
        time.sleep(max(0, start + args.ms / 1000 - time.monotonic()))
        elapsed = time.monotonic() - start
        cpu = cpu_seconds(server.pid) - start_cpu
        report.update(slow=count, ms=round(elapsed * 1000), server_core_pct=100 * cpu / elapsed)
        if args.busy:
            stdout, _ = bench.communicate(timeout=15)
            if bench.returncode:
                raise RuntimeError("background benchmark failed")
            client, *_, phase = map(json.loads, stdout.splitlines())
            verified = client["verified_hits"] + client["verified_misses"]
            if (min(client["sent_per_stream"]) == 0 or not phase["goodput"]
                    or phase["sent"] != verified + client["unanswered"]):
                raise RuntimeError("incomplete background traffic")
            report.update(fast_live_limit=client["max_live_total"],
                          fast_sent=phase["sent"], fast_unanswered=client["unanswered"],
                          fast_goodput=phase["goodput"], fast_p99_us=phase["answer_p99_us"])
        # Give late frames one shared grace period, outside the timed run.
        until = time.monotonic() + .05
        while quiet:
            ready = late.poll(max(0, int((until - time.monotonic()) * 1000)))
            if not ready:
                break
            for fd, _ in ready:
                late.unregister(fd)
                i = quiet.pop(fd)
                check_header(i)
                if read_exact(peers[i], len(expected)) != expected:
                    raise RuntimeError("incorrect late payload")
        report.update(slow_hits=len(hits), slow_unanswered=len(quiet))
        return report


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--connections", type=int, default=4096, help="total TCP streams")
    parser.add_argument("--busy", type=int, choices=(0, 8), default=0,
                        help="streams running the continuous benchmark")
    parser.add_argument("--ms", type=int, default=4000)
    parser.add_argument("--idle-ms", type=int, default=0,
                        help="sample server CPU before completing any requests")
    parser.add_argument("--independent", action="store_true",
                        help="remove the shared 64 GET ceiling on the 8 busy streams")
    parser.add_argument("--binary", type=Path, default=ROOT / "target/release/uring-kv")
    tune.cpu_arguments(parser)
    args = parser.parse_args()
    roles = ("receiver_cpu", "query_cpus", "writer_cpus")
    placement = []
    if args.cpu_map is not None or any(getattr(args, key) is not None for key in roles):
        if args.cpu_map is None and "--query-cpus" in tune.serve_help(args.binary).split():
            # No separate server mask, so callers may pin just one role.
            for key in roles:
                if getattr(args, key) is not None:
                    placement.extend(["--" + key.replace("_", "-"), getattr(args, key)])
        else:
            spec, queries = tune.manual_map(parser, args)
            placement = tune.mapped_options(args.binary, spec,
                                            ["--queries", str(queries)] if queries > 1 else [])
    if args.idle_ms < 0 or (args.independent and not args.busy):
        parser.error("use a nonnegative idle duration and --independent only with --busy 8")
    if not args.busy < args.connections <= 65536 or not 1500 <= args.ms <= 14000 or args.ms % 100:
        parser.error("use 1..65536 streams including a slow one and 1500..14000 ms in 100 ms steps")
    with tempfile.TemporaryDirectory() as tmp:
        snapshot = Path(tmp) / "fixture"
        subprocess.run([args.binary, "build", snapshot], check=True)
        cmd = [args.binary, "serve", snapshot, "--addr", "127.0.0.1:0",
               "--clients", str(args.connections), "--max-connections", str(args.connections), *placement]
        with subprocess.Popen(cmd, stdout=subprocess.PIPE, text=True) as server:
            try:
                ready = server.stdout.readline()
                if not ready:
                    raise SystemExit("server failed to start")
                hello = json.loads(ready)
                result = exercise(args, snapshot, server, hello["listen"])
                if placement:
                    result["cpu_map"] = hello["tuning"]["cpu_map"]
                stdout, _ = server.communicate(timeout=15)
                if server.returncode:
                    raise RuntimeError("server failed")
                final = json.loads(stdout)
                stats = final["stats"]
                admission = final["admission"]
                if (admission["clock_reads"] != 2 * admission["drains"] + admission["count_windows"]
                        or admission["outstanding"] or admission["retired"] != stats["completed"]):
                    raise RuntimeError("retirement counters did not reconcile")
                if (stats["max_connections"] != args.connections
                        or stats["received"] != result["slow"] + result.get("fast_sent", 0)
                        or stats["rejected_full"] != result["slow_unanswered"] + result.get("fast_unanswered", 0)
                        or stats["received"] != stats["completed"] + stats["rejected_full"]
                        or stats["expired_on_arrival"] or stats["canceled"]
                        or stats["io_errors"] or stats["framing_errors"]):
                    raise RuntimeError("client and server results did not reconcile")
                print(json.dumps(result, indent=2))
            finally:
                if server.poll() is None:
                    server.kill()


if __name__ == "__main__":
    main()
