"""Run a local LSM server and a verified GET generator on a second Linux host."""
import argparse
import csv
import gzip
import hashlib
from ipaddress import IPv4Address
import json
from pathlib import Path
import re
import shlex
import subprocess
import tempfile
import time

import tune

# The remote shell sees only a hex digest as $1. Install atomically in the
# user's cache. No remote checkout, compiler, sudo or listening service.
INSTALL = r"""
set -eu
umask 077
mkdir -p "$HOME/.cache/uring-kv/$1"
cd "$HOME/.cache/uring-kv/$1"
tmp=$(mktemp ./client.XXXXXXXX)
trap 'rm -f "$tmp"' EXIT
cat >"$tmp"
printf '%s  %s\n' "$1" "$tmp" | sha256sum -c - >/dev/null
chmod 700 "$tmp"
mv -f "$tmp" uring-kv
./uring-kv bench --help >/dev/null
"""


def ssh(host, *args):
    return ["ssh", "-T", "-o", "BatchMode=yes", "-o", "StrictHostKeyChecking=yes",
            "-o", "ConnectTimeout=6", "--", host, shlex.join(args)]


def deploy(host, binary):
    payload = binary.read_bytes()
    digest = hashlib.sha256(payload).hexdigest()
    remote = f".cache/uring-kv/{digest}/uring-kv"
    check = ssh(host, "sha256sum", "--", remote)
    result = subprocess.run(check, capture_output=True, timeout=15)
    if result.returncode == 255:
        raise RuntimeError(result.stderr.decode())
    if result.returncode or result.stdout.split()[:1] != [digest.encode()]:
        subprocess.run(ssh(host, "sh", "-c", INSTALL, "sh", digest),
                       input=payload, check=True, timeout=30)
    return remote, digest


def measure(server, client, expected_fds, ms, tasks, interface):
    # The client builds the arrival trace before connecting. Approximate
    # its epoch by the last accept, then exclude both phase boundaries.
    fds = Path(f"/proc/{server.pid}/fd")
    start = time.monotonic()
    while len(list(fds.iterdir())) < expected_fds:
        if client.poll() is not None or server.poll() is not None:
            raise RuntimeError("client or server exited before connecting")
        if time.monotonic() - start > 20:
            raise TimeoutError("waiting for benchmark connections")
        time.sleep(.002)
    epoch = time.monotonic()
    samples = []
    for fraction in (1.1, 1.9):
        time.sleep(max(0, epoch + fraction * ms / 1000 - time.monotonic()))
        # Client JSON crosses SSH after the run. Sample inside the measured
        # phase, away from that transfer and connection setup.
        counters = {}
        if interface:
            root = Path("/sys/class/net") / interface / "statistics"
            counters = {key: int((root / key).read_text())
                        for key in ("tx_bytes", "tx_packets", "rx_bytes", "rx_packets")}
        samples.append((time.monotonic_ns(), [tune.schedstat(t)[0] for t in tasks], counters))
    (t0, a, first), (t1, b, last) = samples
    cpu = [100 * (y - x) / (t1 - t0) for x, y in zip(a, b)]
    link = {}
    if interface:
        deltas = {key: last[key] - first[key] for key in first}
        tune.check(min(deltas.values()) >= 0, "interface counters reset during measurement")
        link = dict(interface=interface, duration_ns=t1 - t0, **deltas)
    return cpu, link


def drive(args, server, tasks, address, remote, digest, rate, seed, secret=None):
    """Run the remote generator and sample the service during the second phase."""
    bench = ["bench", "--addr", address, "--connections", str(args.connections),
             "--generators", str(args.generators), "--rates", f"{rate},{rate}",
             "--phase-ms", str(args.ms), "--sample-ms", "100", "--records", str(args.records),
             "--bytes", str(args.bytes), "--miss-every", str(args.miss_every),
             "--demand", args.demand, "--arrival-seed", str(seed), "--deadline-us", "2000"]
    if args.generator_devices:
        bench.extend(["--bind-devices", args.generator_devices])
    limit = 30 + 2 * args.ms // 1000
    expected_fds = len(list(Path(f"/proc/{server.pid}/fd").iterdir())) + args.connections
    affinity = ["taskset", "-c", args.generator_cpus] if args.generator_cpus else []
    # Reserve descriptors for sockets, epoll and the standard streams. Only
    # the benchmark child needs a higher soft limit on a stock SSH login.
    limits = (["prlimit", f"--nofile={args.connections + 256}:", "--"]
              if args.connections + 256 > 1024 else [])
    command = ssh(args.generator, "timeout", str(limit), *limits, *affinity, remote, *bench)
    with subprocess.Popen(command, stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True) as client:
        try:
            if secret:
                client.stdin.write(secret + "\n")
            client.stdin.close()
            client.stdin = None
            cpu, link = measure(server, client, expected_fds, args.ms, tasks, args.interface)
            raw, _ = client.communicate(timeout=limit + 10)
            tune.check(client.returncode == 0, f"remote client exit {client.returncode}")
        finally:
            if client.poll() is None:
                client.kill()
    data = dict(generator_sha256=digest, generator_cpus=args.generator_cpus, bench=bench,
                cpu_pct=cpu, rows=[json.loads(line) for line in raw.splitlines()])
    if link:
        data["network"] = link
    return data


def kv_trial(args, db, remote, digest, rate, seed):
    server_args = [args.binary, "serve", db, "--table-policy", args.table_policy,
                   "--addr", f"{args.server_ip}:0", "--clients", str(args.connections)]
    if args.connections > 4096:
        server_args += ["--max-connections", str(args.connections)]
    for role in ("receiver-cpu", "query-cpus", "writer-cpus"):
        value = getattr(args, role.replace("-", "_"))
        if value is not None:
            server_args += ["--" + role, value]
    with tune.run(None, server_args) as server:
        line = server.stdout.readline()
        tune.check(line, "server exited before announcing its listening address")
        hello = json.loads(line)
        plan = hello["tuning"]
        tasks = tune.ready(server, 1 + plan["queries"] + plan["writers"], server=True)
        data = drive(args, server, tasks, hello["listen"], remote, digest, rate, seed)
        final = json.loads(server.communicate(timeout=10)[0])
        tune.check(server.returncode == 0, "server failed to drain")

    return dict(data, binary_sha256=args.server_digest, hello=hello, server=final)


def trial(args, db, remote, digest, rate, seed):
    data = kv_trial(args, db, remote, digest, rate, seed)
    with gzip.open(args.out / f"{rate}-{seed}.json.gz", "wt") as f:
        json.dump(data, f)
    return dict(table_policy=args.table_policy, records=args.records,
                **summarize(data, args.bytes, args.miss_every, rate, seed))


def summarize(data, value_bytes, miss_every, rate, seed):
    """Validate both phases and report only the measured phase."""
    c = data["rows"][0]
    phases = [r for r in data["rows"] if r["kind"] == "phase"]
    s = data["server"]["stats"]
    link = data.get("network")
    tune.check(len(phases) == 2 and c["timing"] == "scheduled_arrival_to_reply", "phase timing")
    for p in phases:
        tune.check(p["useful_bytes"] == value_bytes * p["hits"], "timely value bytes")
        tune.check(p["offered"] == p["sent"] + p["generator_late"] + p["suppressed"]
                   + p["local_rejected"], "unaccounted arrivals")
        tune.check(p["sent"] == p["hits"] + p["misses"] + p["late"] + p["unanswered"],
                   "unaccounted GETs")
    sent = sum(p["sent"] for p in phases)
    verified = c["verified_hits"] + c["verified_misses"]
    if not miss_every:
        tune.check(c["verified_misses"] == 0 and c["verified_hits"] > 0, "expected hits only")
    tune.check(s["io_errors"] == s["framing_errors"] == s["canceled"] == 0, "server errors")
    tune.check(s["received"] == sent == verified + c["unanswered"], "request count mismatch")
    tune.check(s["completed"] == s["admitted"] == s["sent_frames"] == verified,
               "server completions and verified answers differ, check the client drain interval")
    tune.check(s["sent_bytes"] == 13 * verified + c["verified_hits"] * value_bytes, "reply bytes")
    tune.check(s["rejected_full"] + s["expired_on_arrival"] == c["unanswered"], "refusal count")
    p = phases[1]
    tune.check(p["offered"] > 0, "no scheduled arrivals in measured phase, increase rate or duration")
    tune.check(p["sent"] > 0, "no GETs sent in measured phase, check client lag and gating")
    network = {}
    devices = c.get("devices", [])
    if devices:
        tune.check(sum(r["connections"] for r in devices) == c["virtual_clients"], "device connection count")
        tune.check(sum(r["sent"] for r in devices) == sent, "device send count")
        network["generator_devices"] = ",".join(r["device"] for r in devices)
        for i, dev in enumerate(devices):
            for key in ("connections", "sent", "rx_bytes", "tx_bytes"):
                network[f"run_device_{i}_{key}"] = dev[key]
    if link:
        network["tx_mbps"] = 8000 * link["tx_bytes"] / link["duration_ns"]
        network["rx_mbps"] = 8000 * link["rx_bytes"] / link["duration_ns"]
    # tune.ready returns receiver, query workers in order, then writers.
    first_writer = 1 + data["hello"]["tuning"]["queries"]
    cpu = data["cpu_pct"]
    return dict(demand=c["demand"], miss_every=miss_every, value_bytes=value_bytes,
                generators=len(c["sent_per_generator"]), generator_cpus=data.get("generator_cpus"),
                rate=rate, seed=seed, offered=p["offered_rate"], sent=p["send_rate"],
                timely=p["goodput"], p99_us=p["answer_p99_us"], wire_p99_us=p["wire_answer_p99_us"],
                late=p["late"], unanswered=p["unanswered"], verified_both_phases=verified,
                deadline_miss_pct=100 * (p["late"] + p["unanswered"]) / p["sent"],
                payload_mbps=p["useful_bytes"] * 8 / (1000 * p["ms"]),
                generator_late_pct=100 * p["generator_late"] / p["offered"],
                gated_pct=100 * (p["suppressed"] + p["local_rejected"]) / p["offered"],
                receiver_cpu_pct=cpu[0], busiest_query_pct=max(cpu[1:first_writer]),
                busiest_writer_pct=max(cpu[first_writer:]), client_cores=c["run_cpu_us"] / c["elapsed_us"],
                timely_hits=p["hits"], timely_misses=p["misses"], run_verified_hits=c["verified_hits"],
                run_verified_misses=c["verified_misses"], run_sent_bytes=s["sent_bytes"],
                run_min_generator_sends=min(c["sent_per_generator"]),
                run_max_generator_sends=max(c["sent_per_generator"]), schedule_id=c["schedule_id"],
                **network)


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--binary", type=Path, default=tune.ROOT / "target/release/uring-kv")
    p.add_argument("--generator-binary", type=Path, help="override only the client for a matched comparison")
    p.add_argument("--generator", required=True, help="SSH destination with a known host key")
    p.add_argument("--server-ip", type=IPv4Address, required=True, help="local wired IPv4 address")
    p.add_argument("--interface", help="also sample server interface byte and packet counters")
    p.add_argument("--out", type=Path, required=True, help="new directory for local observations")
    p.add_argument("--rates", nargs="+", type=int, required=True, help="separate trials in GETs/s")
    p.add_argument("--demand", choices=("poisson", "combined", "bursty"), default="combined")
    p.add_argument("--records", type=int, default=65536)
    p.add_argument("--table-policy", choices=("warm", "mlock"), default="warm")
    p.add_argument("--connections", type=int, default=128)
    p.add_argument("--generators", type=int, default=4)
    p.add_argument("--generator-cpus", help="restrict the remote client to a CPU list (taskset -c)")
    p.add_argument("--generator-devices", help="comma-separated wired interfaces on the generator")
    p.add_argument("--bytes", type=int, default=4096, help="value bytes per hit, excluding the 13-byte header")
    p.add_argument("--miss-every", type=int, default=20, help="one miss per N opportunities, zero for hits only")
    p.add_argument("--ms", type=int, default=1000, help="duration per phase, multiple of 100")
    p.add_argument("--repeats", type=int, default=1)
    p.add_argument("--seed", type=int, default=60100)
    p.add_argument("--receiver-cpu")
    p.add_argument("--query-cpus")
    p.add_argument("--writer-cpus")
    args = p.parse_args()
    if args.server_ip.is_unspecified or args.server_ip.is_loopback or args.server_ip.is_multicast:
        p.error("bind a specific local unicast address reachable from the generator")
    if args.records < 8:
        p.error("use at least one record per table")
    if not (1 <= args.connections <= 65536 and 1 <= args.generators <= 128):
        p.error("use 1 to 65536 connections and 1 to 128 generators")
    if args.generator_cpus is not None and not re.fullmatch(r"\d+(?:-\d+)?(?:,\d+(?:-\d+)?)*", args.generator_cpus):
        p.error("use CPU numbers and ranges for --generator-cpus, e.g. 1-3 or 1,2,3")
    if not 500 <= args.ms <= 60000 or args.ms % 100 or args.repeats < 1 or min(args.rates) < 1:
        p.error("use phases of 500 to 60000 ms in 100 ms increments and positive rates and repeats")
    if len(set(args.rates)) != len(args.rates):
        p.error("use --repeats for repeated rates")
    if args.interface is not None and (not args.interface or Path(args.interface).name != args.interface
                                       or not (Path("/sys/class/net") / args.interface / "statistics").is_dir()):
        p.error("specify the server network interface name, e.g. eth0")
    args.out.mkdir(parents=True)
    remote, digest = deploy(args.generator, args.generator_binary or args.binary)
    args.server_digest = hashlib.sha256(args.binary.read_bytes()).hexdigest() if args.generator_binary else digest
    with tempfile.TemporaryDirectory(dir=args.out) as tmp, (args.out / "summary.csv").open("w", newline="") as f:
        db = Path(tmp) / "snapshot"
        subprocess.run([args.binary, "lsm-build", db, "--records", str(args.records), "--tables", "8",
                        "--bytes", str(args.bytes)], check=True, stdout=subprocess.DEVNULL)
        writer = None
        for i in range(args.repeats):
            for rate in (args.rates if i % 2 == 0 else reversed(args.rates)):
                result = trial(args, db, remote, digest, rate, args.seed + i)
                if writer is None:
                    writer = csv.DictWriter(f, fieldnames=list(result), lineterminator="\n")
                    writer.writeheader()
                writer.writerow(result)
                f.flush()
                print(json.dumps(result), flush=True)


if __name__ == "__main__":
    main()
