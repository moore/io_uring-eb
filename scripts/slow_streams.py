"""Exercise fragmented GETs on a private Linux loopback server."""

import argparse
from contextlib import ExitStack
from heapq import merge
import json
import os
from pathlib import Path
import socket
import struct
import subprocess
import tempfile
import time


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

        statuses = [None] * count
        start_cpu = cpu_seconds(server.pid)
        if args.busy:
            cmd = [args.binary, "bench", "--addr", addr, "--connections", "8",
                   "--rates", "700000", "--max-live-total", "64", "--phase-ms", str(args.ms)]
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
                ident, status, length = HEADER.unpack(read_exact(s, HEADER.size))
                if ident != i+1 or (status, length) not in ((0, 4096), (2, 0)):
                    raise RuntimeError("incorrect slow response")
                statuses[i] = status
            elif statuses[i] == 0:
                part = expected[:1024] if step == 4 else expected[1024:]
                if read_exact(s, len(part)) != part:
                    raise RuntimeError("incorrect slow payload")
        time.sleep(max(0, start + args.ms / 1000 - time.monotonic()))
        elapsed = time.monotonic() - start
        cpu = cpu_seconds(server.pid) - start_cpu
        report = {"slow": count, "ms": round(elapsed * 1000), "server_core_pct": 100 * cpu / elapsed,
                  "slow_hits": statuses.count(0), "slow_naks": statuses.count(2)}
        if args.busy:
            stdout, _ = bench.communicate(timeout=15)
            if bench.returncode:
                raise RuntimeError("background benchmark failed")
            client, *_, phase = map(json.loads, stdout.splitlines())
            if client["unanswered"] or min(client["sent_per_stream"]) == 0:
                raise RuntimeError("incomplete background traffic")
            report.update(fast_sent=phase["sent"], fast_naks=client["naks"],
                          fast_goodput=phase["goodput"], fast_p99_us=phase["answer_p99_us"])
        return report


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--connections", type=int, default=4096, help="total TCP streams")
    parser.add_argument("--busy", type=int, choices=(0, 8), default=0,
                        help="streams running the continuous benchmark")
    parser.add_argument("--ms", type=int, default=4000)
    parser.add_argument("--binary", type=Path, default=ROOT / "target/release/uring-kv")
    args = parser.parse_args()
    if not args.busy < args.connections <= 65536 or not 1500 <= args.ms <= 14000 or args.ms % 100:
        parser.error("use 1..65536 streams including a slow one and 1500..14000 ms in 100 ms steps")
    with tempfile.TemporaryDirectory() as tmp:
        snapshot = Path(tmp) / "fixture"
        subprocess.run([args.binary, "build", snapshot], check=True)
        cmd = [args.binary, "serve", snapshot, "--addr", "127.0.0.1:0",
               "--clients", str(args.connections), "--max-connections", str(args.connections)]
        with subprocess.Popen(cmd, stdout=subprocess.PIPE, text=True) as server:
            try:
                addr = json.loads(server.stdout.readline())["listen"]
                result = exercise(args, snapshot, server, addr)
                stdout, _ = server.communicate(timeout=15)
                if server.returncode:
                    raise RuntimeError("server failed")
                stats = json.loads(stdout)["stats"]
                if (stats["max_connections"] != args.connections
                        or stats["received"] != result["slow"] + result.get("fast_sent", 0)
                        or stats["naks_sent"] != result["slow_naks"] + result.get("fast_naks", 0)
                        or stats["received"] != stats["completed"] + stats["naks_sent"]
                        or stats["io_errors"] or stats["framing_errors"]):
                    raise RuntimeError("client and server results did not reconcile")
                print(json.dumps(result, indent=2))
            finally:
                if server.poll() is None:
                    server.kill()


if __name__ == "__main__":
    main()
