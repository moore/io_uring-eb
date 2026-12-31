"""Try retirement feedback on a private loopback port. Run from any directory."""

import argparse
import json
import os
from contextlib import contextmanager
from pathlib import Path
import socket
import struct
import subprocess
import tempfile
from time import monotonic_ns
from typing import NamedTuple, Optional


ROOT = Path(__file__).resolve().parents[1]
QUERY = struct.Struct("!QQHQ")  # request ID, remaining µs, key length, key
HEADER = struct.Struct("!QBI")  # request ID, status, body length
MAX_BODY = 16 * 1024 * 1024
MAX_WINDOW = 16


def write_snapshot(directory, records):
    """Build a fresh immutable directory from a mapping of u64 keys to bytes."""
    for key, value in records.items():
        if not isinstance(key, int) or not 0 <= key < 2**64:
            raise ValueError("keys must be unsigned 64-bit integers")
        if not isinstance(value, bytes) or len(value) > MAX_BODY:
            raise ValueError("values must be bytes up to 16 MiB")
    directory = Path(directory)
    directory.mkdir()
    index_path = directory / "index.bin"
    data_path = directory / "records.bin"
    with index_path.open("xb") as index, data_path.open("xb") as data:
        index.write(b"UKV1IDX\n")
        for key, value in records.items():
            index.write(struct.pack("!QQI", key, data.tell(), len(value)))
            data.write(value)


class Reply(NamedTuple):
    status: str
    value: Optional[bytes] = None


class Connection:
    """One synchronous caller, one persistent stream, one batch at a time."""

    def __init__(self, host="127.0.0.1", port=7070):
        self.stream = socket.create_connection((host, port), timeout=5)
        try:
            self.stream.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        except OSError:
            self.stream.close()
            raise
        self.next_id = 1

    def __enter__(self):
        return self

    def __exit__(self, *_):
        self.close()

    def close(self):
        self.stream.close()

    def get_many(self, keys, deadline_us=2000):
        """Return replies in input order. A timeout fails the batch and closes the stream."""
        start = monotonic_ns()
        if not isinstance(deadline_us, int) or not 1 <= deadline_us < 2**64:
            raise ValueError("expected a positive integer µs budget")
        end = start + deadline_us * 1000
        if not 1 <= len(keys) <= MAX_WINDOW:
            raise ValueError("expected 1–16 keys")
        keys = tuple(keys)
        if any(not isinstance(k, int) or not 0 <= k < 2**64 for k in keys):
            raise ValueError("keys must be unsigned 64-bit integers")

        def remaining():
            ns = end - monotonic_ns()
            if ns <= 0:
                raise TimeoutError("batch deadline elapsed, outcome unknown")
            return ns

        def read_exactly(size):
            buf = bytearray(size)
            tail = memoryview(buf)
            while tail:
                self.stream.settimeout(remaining() / 1e9)
                n = self.stream.recv_into(tail)
                if not n:
                    raise ConnectionError("stream ended before a complete reply")
                tail = tail[n:]
            return bytes(buf)

        first = self.next_id
        replies = [None] * len(keys)
        try:
            budget = remaining() // 1000
            if not budget:
                raise TimeoutError("insufficient time to send the batch")
            request = b"".join(QUERY.pack(first + i, budget, 8, key)
                               for i, key in enumerate(keys))
            self.next_id += len(keys)
            self.stream.settimeout(remaining() / 1e9)
            self.stream.sendall(request)
            # A missing ID may have been refused. Do not infer a miss or
            # extend the shared deadline as other answers arrive.
            for _ in keys:
                ident, status, size = HEADER.unpack(read_exactly(HEADER.size))
                i = ident - first
                if not 0 <= i < len(keys) or replies[i] is not None:
                    raise ValueError("unknown or duplicate reply ID")
                if status not in (0, 1) or size > MAX_BODY or (status != 0 and size):
                    raise ValueError("invalid reply status or length")
                replies[i] = Reply("hit", read_exactly(size)) if status == 0 else Reply("miss")
            remaining()  # A complete but late frame still fails the deadline.
            return replies
        except BaseException:
            # A partial frame or a late reply must never leak into the next call.
            self.close()
            raise


@contextmanager
def server(binary, snapshot, clients, target_us=None, retire_every=None, cpu_args=()):
    """Start a disposable server and collect its counters after the clients close."""
    args = [binary, "serve", snapshot,
            "--addr", "127.0.0.1:0", "--clients", str(clients)]
    if target_us is not None:
        args.extend(["--target-us", str(target_us)])
    if retire_every is not None:
        args.extend(["--retire-every", str(retire_every)])
    args.extend(cpu_args)
    with subprocess.Popen(args, stdout=subprocess.PIPE, text=True) as child:
        try:
            ready = child.stdout.readline()
            if not ready:
                raise RuntimeError(
                    "Server failed to start. Use a Linux environment that permits "
                    "io_uring and loopback TCP."
                )
            final = {}
            hello = json.loads(ready)
            if cpu_args:
                layout = hello["tuning"]["cpu_map"]
                queries = layout.get("queries", [layout["query"]])
                print(f"Server CPUs  receiver {layout['receiver']}  queries {queries}  "
                      f"writers {layout['writers']}")
            yield hello["listen"], final
            output, _ = child.communicate(timeout=10)
            if child.returncode:
                raise subprocess.CalledProcessError(child.returncode, args)
            final.update(json.loads(output))
        finally:
            if child.poll() is None:
                child.kill()


def demo(binary, path, target_us=None, retire_every=None, cpu_args=()):
    data = path / "data"
    write_snapshot(data, {7: b"coffee", 42: b"tea", 53: b""})
    with server(binary, data, 1, cpu_args=cpu_args) as (addr, final):
        host, port = addr.split(":")
        with Connection(host, int(port)) as db:
            # Give the correctness check extra scheduling room on a cold start.
            first = db.get_many([7, 99, 7], deadline_us=100_000)
            second = db.get_many([42, 53], deadline_us=100_000)
    if (first + second != [Reply("hit", b"coffee"), Reply("miss"), Reply("hit", b"coffee"),
                           Reply("hit", b"tea"), Reply("hit", b"")]
            or final["stats"]["received"] != 5):
        raise RuntimeError("incorrect application replies")
    print("One TCP connection, two batches, five verified GETs (100 ms check)")
    print("  [7, 99, 7] ", first)
    print("  [42, 53]   ", second)

    # The Rust benchmark verifies a deterministic pattern, so use its own fixture.
    fixture = path / "fixture"
    subprocess.run([binary, "build", fixture], check=True)
    with server(binary, fixture, 8, target_us, retire_every, cpu_args) as (addr, final):
        raw = subprocess.check_output([binary, "bench", "--addr", addr,
                                       "--rates", "20000,450000,20000"], text=True, timeout=30)
    rows = list(map(json.loads, raw.splitlines()))
    report([r for r in rows if r["kind"] == "phase"], final, rows[0])


def report(phases, final, client):
    ctrl, stats = final["admission"], final["stats"]
    refused = stats["rejected_full"] + stats["expired_on_arrival"]
    if (not stats["admitted"] or sum(p["sent"] for p in phases) != stats["received"]
            or sum(p["local_rejected"] for p in phases) != client["local_rejected"]
            or sum(p["rtt_rejected"] for p in phases) != client["rtt_rejected"]
            or stats["received"] != stats["admitted"] + refused
            or stats["completed"] != stats["admitted"]
            or sum(p["unanswered"] for p in phases) != client["unanswered"]
            or client["unanswered"] != refused
            or stats["admitted"] != client["verified_hits"] + client["verified_misses"]
            or ctrl["retired"] != stats["admitted"] or ctrl["outstanding"]
            or ctrl["clock_reads"] != 2 * ctrl["drains"] + ctrl["count_windows"]
            or stats["io_errors"] or stats["framing_errors"] or stats["canceled"]):
        raise RuntimeError("server counters did not reconcile")
    print("\n4 KiB values, 2 ms including backoff, one second per phase")
    print("  target     local      sent    timely    of sent      late   timeout   window wait    answer p99")
    for p in phases:
        good = p["hits"] + p["misses"]
        if (good + p["timeouts"] != p["sent"]
                or not 0 <= p["rtt_rejected"] <= p["local_rejected"] <= p["target"] - p["sent"]
                or p["late"] + p["unanswered"] != p["timeouts"]
                or not 0 <= p["window_wait_pct"] <= 100):
            raise RuntimeError("client counters did not reconcile")
        timely = f'{good / p["sent"]:.2%}' if p["sent"] else "—"
        p99 = "—" if p["answer_p99_us"] is None else f'{p["answer_p99_us"]:,.1f} µs'
        print(f'{p["target"]:8,d}  {p["local_rejected"]:8,d}  {p["sent"]:8,d}  {good:8,d}  {timely:>9}'
              f'  {p["late"]:8,d}  {p["timeouts"]:8,d}'
              f'  {p["window_wait_pct"]:10.2f}%  {p99:>12}')
    print(f'Local counts requests declined before sending. The RTT estimate accounted for '
          f'{client["rtt_rejected"]:,} of them.')
    print("Timeouts include late answers and requests that never got a reply.")
    print("Window wait is the share of client time waiting for capacity or backoff.")
    print("Answer p99 includes pacing and late hits and misses.")
    mean_us = ctrl["estimated_total_us"] / ctrl["retired"]
    print(f'Estimated mean server time across all phases {mean_us:,.1f} µs '
          f'(target {ctrl["target_us"]:,} µs).')
    print(f'Admission limit started at {ctrl["initial"]}, ranged from {ctrl["lowest"]} to '
          f'{ctrl["highest"]} and ended at {ctrl["limit"]} GETs '
          f'({ctrl["increases"]:,} increases, {ctrl["decreases"]:,} decreases).')
    print(f'{stats["received"]:,} received, {ctrl["retired"]:,} retired, '
          f'{refused:,} silently refused, {client["unanswered"]:,} unanswered.')
    print(f'Client windows shrank {client["window_cuts"]:,} times and '
          f'grew {client["window_increases"]:,} times. '
          f'Minimum final window {client["final_min_window"]:,}.')
    if client["timeout_delays"]:
        print(f'At one slot, clients slowed after {client["timeout_delays"]:,} timeouts. '
              f'Faster recovery followed '
              f'{client["probe_recoveries"]:,} fast probes and '
              f'{client["rtt_recoveries"]:,} low RTT estimates.')
    print(f'{ctrl["drains"]:,} drains, {ctrl["count_windows"]:,} windows of '
          f'{ctrl["retire_every"]:,} GETs while busy, '
          f'{ctrl["clock_reads"]:,} policy clock reads.')


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--target-us", type=int,
                        help="server mean target for the spike test (default 700 µs)")
    parser.add_argument("--retire-every", type=int,
                        help="retirements per busy measurement in the spike test (default 10000)")
    parser.add_argument("--receiver-cpu", metavar="ID", help="pin the receiver on both servers")
    parser.add_argument("--query-cpus", metavar="IDS", help="one query worker per CPU, e.g. 2,10")
    parser.add_argument("--writer-cpus", metavar="IDS", help="one writer per CPU or auto: followed by CPU IDs")
    parser.add_argument("--cpu-map", help=argparse.SUPPRESS)
    args = parser.parse_args()
    cpu_args = []
    for flag in ("receiver-cpu", "query-cpus", "writer-cpus"):
        value = getattr(args, flag.replace("-", "_"))
        if value is not None:
            cpu_args.extend(["--" + flag, value])
    if args.cpu_map is not None:
        if cpu_args:
            parser.error("--cpu-map conflicts with role CPU options")
        cpu_args = ["--cpu-map", args.cpu_map]
    if args.target_us is not None and not 1 <= args.target_us <= 60_000_000:
        parser.error("--target-us must be in 1..60000000")
    if args.retire_every is not None and not 1 <= args.retire_every < 2**32:
        parser.error("--retire-every must be in 1..4294967295")
    subprocess.run(["cargo", "build", "--locked", "--release"], cwd=ROOT, check=True)
    target = ROOT / os.environ.get("CARGO_TARGET_DIR", "target")
    with tempfile.TemporaryDirectory(dir=target) as scratch:
        demo(target / "release/uring-kv", Path(scratch), args.target_us, args.retire_every,
             cpu_args)


if __name__ == "__main__":
    try:
        main()
    except (OSError, RuntimeError, subprocess.SubprocessError) as error:
        raise SystemExit(str(error)) from None
