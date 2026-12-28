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
        self.window = MAX_WINDOW
        self._good = 0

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
            start_index = 0
            while start_index < len(keys):
                # Send only new IDs. All groups share the original deadline.
                stop = min(start_index + self.window, len(keys))
                group = range(start_index, stop)
                budget = remaining() // 1000
                if not budget:
                    raise TimeoutError("insufficient time to send another GET")
                request = b"".join(QUERY.pack(first + i, budget, 8, keys[i]) for i in group)
                self.next_id += len(group)
                self.stream.settimeout(remaining() / 1e9)
                self.stream.sendall(request)
                refused = False
                for _ in group:
                    ident, status, size = HEADER.unpack(read_exactly(HEADER.size))
                    i = ident - first
                    if i not in group or replies[i] is not None:
                        raise ValueError("unknown or duplicate reply ID")
                    if status > 2 or size > MAX_BODY or (status != 0 and size):
                        raise ValueError("invalid reply status or length")
                    if status == 0:
                        replies[i] = Reply("hit", read_exactly(size))
                    else:
                        refused |= status == 2
                        replies[i] = Reply("miss" if status == 1 else "rejected")
                remaining()  # A complete but late frame still fails the deadline.
                if refused:
                    self.window = max(1, len(group) - max(1, len(group) // 4))
                    self._good = 0
                elif self.window < MAX_WINDOW:
                    self._good += len(group)
                    if self._good >= MAX_WINDOW:
                        self._good -= MAX_WINDOW
                        self.window += 1
                start_index = stop
            return replies
        except BaseException:
            # A partial frame or a late reply must never leak into the next call.
            self.close()
            raise


@contextmanager
def server(binary, snapshot, clients, target_us=None):
    """Start a disposable server and collect its counters after the clients close."""
    args = [binary, "serve", snapshot,
            "--addr", "127.0.0.1:0", "--clients", str(clients)]
    if target_us is not None:
        args.extend(["--target-us", str(target_us)])
    with subprocess.Popen(args, stdout=subprocess.PIPE, text=True) as child:
        try:
            ready = child.stdout.readline()
            if not ready:
                raise RuntimeError(
                    "Server failed to start. Use a Linux environment that permits "
                    "io_uring and loopback TCP."
                )
            final = {}
            yield json.loads(ready)["listen"], final
            output, _ = child.communicate(timeout=10)
            if child.returncode:
                raise subprocess.CalledProcessError(child.returncode, args)
            final.update(json.loads(output))
        finally:
            if child.poll() is None:
                child.kill()


def demo(binary, path, target_us=None):
    data = path / "data"
    write_snapshot(data, {7: b"coffee", 42: b"tea", 53: b""})
    with server(binary, data, 1) as (addr, final):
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
    with server(binary, fixture, 8, target_us) as (addr, final):
        raw = subprocess.check_output([binary, "bench", "--addr", addr,
                                       "--rates", "20000,450000,20000"], text=True, timeout=30)
    rows = list(map(json.loads, raw.splitlines()))
    report([r for r in rows if r["kind"] == "phase"], final, rows[0])


def report(phases, final, client):
    ctrl, stats = final["admission"], final["stats"]
    if (not stats["admitted"] or sum(p["sent"] for p in phases) != stats["received"]
            or sum(p["local_rejected"] for p in phases) != client["local_rejected"]
            or sum(p["rtt_rejected"] for p in phases) != client["rtt_rejected"]
            or stats["received"] != stats["admitted"] + stats["rejected_full"]
            or stats["rejected_full"] != stats["naks_sent"] or stats["naks_canceled"]
            or stats["naks_sent"] != client["naks"] or client["unanswered"]
            or sum(p["rejected"] + p["late_naks"] for p in phases) != client["naks"]
            or stats["admitted"] != client["verified_hits"] + client["verified_misses"]
            or ctrl["retired"] != stats["admitted"] or ctrl["outstanding"]
            or ctrl["clock_reads"] != 2 * ctrl["drains"] + ctrl["count_windows"]
            or stats["io_errors"] or stats["framing_errors"] or stats["canceled"]):
        raise RuntimeError("server counters did not reconcile")
    print("\n4 KiB values, 2 ms including backoff, one second per phase")
    print("  target     local      sent    timely    of sent      NAKs   timeout   window wait    answer p99")
    for p in phases:
        good = p["hits"] + p["misses"]
        if (good + p["rejected"] + p["timeouts"] != p["sent"]
                or not 0 <= p["rtt_rejected"] <= p["local_rejected"] <= p["target"] - p["sent"]
                or p["late"] + p["unanswered"] != p["timeouts"]
                or p["late_naks"] > p["late"] or not 0 <= p["window_wait_pct"] <= 100):
            raise RuntimeError("client counters did not reconcile")
        timely = f'{good / p["sent"]:.2%}' if p["sent"] else "—"
        p99 = "—" if p["answer_p99_us"] is None else f'{p["answer_p99_us"]:,.1f} µs'
        print(f'{p["target"]:8,d}  {p["local_rejected"]:8,d}  {p["sent"]:8,d}  {good:8,d}  {timely:>9}'
              f'  {p["rejected"]:9,d}  {p["timeouts"]:8,d}'
              f'  {p["window_wait_pct"]:10.2f}%  {p99:>12}')
    print(f'Local counts requests declined before sending. The RTT estimate accounted for '
          f'{client["rtt_rejected"]:,} of them.')
    print("NAKs are timely server refusals.")
    print("Window wait is the share of client time waiting for capacity or backoff.")
    print("Answer p99 includes pacing and late hits and misses.")
    mean_us = ctrl["estimated_total_us"] / ctrl["retired"]
    print(f'Estimated mean server time across all phases {mean_us:,.1f} µs '
          f'(target {ctrl["target_us"]:,} µs).')
    print(f'Admission limit started at {ctrl["initial"]}, ranged from {ctrl["lowest"]} to '
          f'{ctrl["highest"]} and ended at {ctrl["limit"]} GETs '
          f'({ctrl["increases"]:,} increases, {ctrl["decreases"]:,} decreases).')
    print(f'{stats["received"]:,} received, {ctrl["retired"]:,} retired, '
          f'{client["naks"]:,} NAKs including late replies, {client["unanswered"]:,} unanswered.')
    print(f'Client windows shrank {client["window_cuts"]:,} times and '
          f'grew {client["window_increases"]:,} times. '
          f'The smallest ended at {client["final_min_window"]} GETs.')
    if client["nak_delays"] or client["timeout_delays"]:
        print(f'At one slot, clients slowed after {client["nak_delays"]:,} NAKs and '
              f'{client["timeout_delays"]:,} timeouts. Faster recovery followed '
              f'{client["probe_recoveries"]:,} fast probes and '
              f'{client["rtt_recoveries"]:,} low RTT estimates.')
    print(f'{ctrl["drains"]:,} drains, {ctrl["count_windows"]:,} windows of '
          f'10,000 GETs while busy, '
          f'{ctrl["clock_reads"]:,} policy clock reads.')


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--target-us", type=int,
                        help="server mean target for the spike test (default 700 µs)")
    args = parser.parse_args()
    if args.target_us is not None and not 1 <= args.target_us <= 60_000_000:
        parser.error("--target-us must be in 1..60000000")
    subprocess.run(["cargo", "build", "--locked", "--release"], cwd=ROOT, check=True)
    target = ROOT / os.environ.get("CARGO_TARGET_DIR", "target")
    with tempfile.TemporaryDirectory(dir=target) as scratch:
        demo(target / "release/uring-kv", Path(scratch), args.target_us)


if __name__ == "__main__":
    try:
        main()
    except (OSError, RuntimeError, subprocess.SubprocessError) as error:
        raise SystemExit(str(error)) from None
