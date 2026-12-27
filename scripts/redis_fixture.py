"""Isolated stock Redis process and fixture loader. Never targets an existing DB."""
import os
from pathlib import Path
import re
import shutil
import socket
import struct
import subprocess as sp
import tempfile
import time

from experiment import ROOT, CONNS

PRIVATE = ROOT / "target/redis-bin/extracted"
LOCAL_SERVER = PRIVATE / "usr/bin/redis-server"


def redis_binary(explicit):
    path = explicit or (LOCAL_SERVER if LOCAL_SERVER.exists() else shutil.which("redis-server"))
    if not path:
        raise RuntimeError("provide --redis-server or see COMPARISON.md for local extraction")
    # Preserve argv[0]. Ubuntu's redis-server is a symlink to a multi-call executable.
    exe = Path(path).absolute()
    env = os.environ.copy()
    if exe == LOCAL_SERVER:
        dirs = [str(p) for p in (PRIVATE / "usr/lib").glob("*-linux-*") if p.is_dir()]
        if dirs:
            env["LD_LIBRARY_PATH"] = ":".join(dirs)
    return exe, env


def command(*parts):
    return b"*%d\r\n" % len(parts) + b"".join(
        b"$%d\r\n" % len(p) + p + b"\r\n" for p in parts)


class Control:
    """Use only the new process's private Unix socket for SET and statistics."""
    def __init__(self, sock):
        self.sock = sock
        self.input = sock.makefile("rb")

    def read(self):
        line = self.input.readline(4096)
        if not line.endswith(b"\r\n"):
            raise RuntimeError("incomplete Redis control response")
        value = line[1:-2]
        if line.startswith(b"+"):
            return value
        if line.startswith(b":"):
            return int(value)
        if line.startswith(b"$"):
            n = int(value)
            if n < 0:
                return None
            payload = self.input.read(n)
            if len(payload) == n and self.input.read(2) == b"\r\n":
                return payload
        raise RuntimeError(f"unexpected Redis control response {line[:128]!r}")

    def ask(self, *parts):
        self.sock.sendall(command(*parts))
        return self.read()

    def info(self):
        raw = self.ask(b"INFO", b"all").decode()
        return dict(line.split(":", 1) for line in raw.splitlines()
                    if not line.startswith("#") and ":" in line)

    def load(self, fixture, count):
        if self.ask(b"DBSIZE") != 0:
            raise RuntimeError("expected a fresh, empty Redis")
        with (fixture / "records.bin").open("rb") as data, (fixture / "index.bin").open("rb") as index:
            if index.read(8) != b"UKV1IDX\n":
                raise ValueError("unknown fixture format")
            for base in range(0, count, 128):
                batch = bytearray()
                size = min(count - base, 128)
                for _ in range(size):
                    key, offset, length = struct.unpack(">8sQI", index.read(20))
                    data.seek(offset)
                    body = data.read(length)
                    if len(body) != length:
                        raise ValueError("truncated fixture")
                    batch.extend(command(b"SET", key, body))
                self.sock.sendall(batch)
                for _ in range(size):
                    if self.read() != b"OK":
                        raise RuntimeError("Redis SET failed")
            if index.read(1) or self.ask(b"DBSIZE") != count:
                raise ValueError("fixture key count mismatch")


def run_redis(opts, fixture, records, run_client, *, prefix=()):
    exe, env = redis_binary(opts.redis_server)
    with tempfile.TemporaryDirectory(dir=fixture.parent, prefix="redis-") as cwd, \
            tempfile.TemporaryFile(mode="w+") as log:
        with socket.socket() as probe:
            probe.bind(("127.0.0.1", 0))
            port = probe.getsockname()[1]
        argv = [*prefix, "taskset", "-c", str(opts.cpus[0]), exe, "--port", str(port),
                "--bind", "127.0.0.1", "--protected-mode", "yes", "--dir", cwd,
                "--unixsocket", "control.sock", "--unixsocketperm", "600",
                "--daemonize", "no", "--save", "", "--appendonly", "no",
                "--io-threads", "1", "--databases", "1", "--maxclients", str(CONNS+2)]
        with sp.Popen(argv, cwd=cwd, env=env, stdout=log, stderr=sp.STDOUT) as proc:
            try:
                with socket.socket(socket.AF_UNIX) as sock:
                    sock.settimeout(5)
                    for _ in range(300):
                        if proc.poll() is not None:
                            log.seek(0)
                            raise RuntimeError(log.read())
                        try:
                            sock.connect(str(Path(cwd) / "control.sock"))
                            break
                        except (FileNotFoundError, ConnectionRefusedError):
                            time.sleep(.01)
                    else:
                        raise RuntimeError("Redis startup timed out")
                    ctl = Control(sock)
                    with ctl.input:
                        info = ctl.info()
                        if int(info["process_id"]) != proc.pid or int(info["tcp_port"]) != port:
                            raise RuntimeError("unexpected Redis process")
                        ctl.load(fixture, records)
                        before = ctl.info()
                        rows = run_client(f"127.0.0.1:{port}")
                        after = ctl.info()
                if proc.poll() is not None:
                    raise RuntimeError("Redis exited during the measurement")
            finally:
                if proc.poll() is None:
                    proc.terminate()
                    try:
                        proc.wait(timeout=5)
                    except sp.TimeoutExpired:
                        proc.kill()
        def delta(key):
            return float(after[key]) - float(before[key])
        if delta("evicted_keys") or delta("total_error_replies"):
            raise RuntimeError("Redis evicted keys or returned errors")
        calls = int(re.search(r"calls=(\d+)", after["cmdstat_get"]).group(1))
        hits = int(delta("keyspace_hits"))
        misses = int(delta("keyspace_misses"))
        if calls != hits + misses:
            raise RuntimeError("Redis INFO counters disagree")
        # These include the small number of control and connection operations
        # between the two INFO snapshots. Older Redis releases can omit them.
        io = {}
        for op in ("reads", "writes"):
            key = f"total_{op}_processed"
            io[f"redis_{op}"] = int(delta(key)) if key in before and key in after else None
        return rows, dict(received=calls, completed=calls, db_hits=hits, db_misses=misses,
                          server_cpu_us=round(1e6 * (delta("used_cpu_user")+delta("used_cpu_sys"))),
                          version=after["redis_version"], **io)
