#!/usr/bin/env python3
"""Build an in-memory root and run paired TCP trials on real KVM only."""
import argparse
import gzip
import hashlib
import json
import os
from pathlib import Path
import platform
import re
import selectors
import socket
import subprocess as sp
import time
import zlib

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[2]
CACHE = ROOT / "target/bpf-lab"
WORK = CACHE / "perf"
TOOLS = CACHE / "tools/usr"
KERNEL = CACHE / "ubuntu-packages/26.10-eval/7.3.0-27-generic/boot/vmlinuz-7.3.0-27-generic"


def matrix(suite, count, ms):
    # name, sockets, tables, rate ceiling, miss-every, modes
    pair = ["rust", "16"]
    grouped = ["rust", "16", "group"]
    reference = [*grouped, "redis", "hash"]
    page_search = ["rust", "checkpoint", "group"]
    cases = {
        "smoke": [
            ("tcp", 128, 1, 700000, 20, ["rust", "fixture", "16"]),
            ("deep", 128, 8, 700000, 20, pair),
            ("control", 128, 0, 700000, 20, ["hash"]),
        ],
        "check": [
            ("mixed", 128, 1, 700000, 20, ["group", "redis", "hash", "16", "rust"]),
            ("deep-misses", 128, 8, 700000, 1, ["group", "16", "rust"]),
        ],
        "extra": [
            ("few", 8, 1, 700000, 20, grouped),
            ("mixed", 128, 1, 700000, 20, reference),
            ("deep", 128, 8, 700000, 20, grouped),
            ("light", 128, 1, 50000, 20, grouped),
            ("light-deep", 128, 8, 50000, 20, grouped),
            ("misses", 128, 1, 700000, 1, grouped),
            ("deep-misses", 128, 8, 700000, 1, grouped),
            ("many", 4000, 1, 700000, 20, reference),
            ("many-deep", 4000, 8, 700000, 20, grouped),
        ],
        "unroll": [(f"t{t}-c{c}", c, t, 700000, 20, page_search)
                   for t in (1, 8) for c in (8, 128, 1024, 4000)],
        "unroll-control": [
            (f"{label}-t{t}", 128, t, rate, miss, page_search)
            for t in (1, 8) for label, rate, miss in [
                ("light", 50000, 20), ("misses", 700000, 1)]
        ],
        "perfcheck": [("pmu-smoke", 128, 1, 700000, 20, ["rust", "group"])],
        **{
            key: [
                (f"{variant}-t{t}-{kind}", 128, t, 700000, miss, modes)
                for t in (1, 8)
                for variant, kind, miss, modes in [
                    ("plain", "mixed", 20, ["rust", "group"]),
                    (prefix, "mixed", 20, grouped),
                    (prefix, "misses", 1, ["rust", "group"]),
                ]
            ]
            for key, prefix in [("pmu", "pmu"), ("pmucpu", "pmu-cpu")]
        },
        "scale": [
            (f"scale-{placement}-t{t}", 128, t, 700000, 20, ["rust", "group"])
            for t in [1, 8] for placement in ["solo", "swap", "smt", "dual", "park"]
        ],
        "saturation": [
            (f"t{t}-{rate}k", 128, t, rate * 1000, 20, ["rust", "group"])
            for t, rates in [(1, (50, 150, 185, 240, 700)), (8, (50, 85, 105, 135, 700))]
            for rate in rates
        ],
        "group": [(f"t{t}-c{c}", c, t, 700000, 20, grouped)
                  for t in [1, 8] for c in [8, 128, 1024, 4000]],
        "trace": [(f"trace-t{t}", 128, t, 700000, 20, pair) for t in [1, 8]],
        "main": [(f"t{t}-c{c}", c, t, 700000, 20, ["rust", "fixture", "16"])
                 for t in [1, 8] for c in [8, 128, 1024, 4000]],
        "width": [(f"width-t{t}", 128, t, 700000, 20,
                   ["rust", "fixture", "1", "2", "4", "8", "16"]) for t in [1, 8]],
        "control": [
            ("light", 128, 1, 50000, 20, pair),
            ("misses", 128, 1, 700000, 1, pair),
            ("deep-misses", 128, 8, 700000, 1, pair),
            ("hash", 128, 0, 700000, 20, ["hash"]),
        ]
    }[suite]
    trials = []
    for rep in range(count):
        for name, n, tables, rate, miss, modes in cases[::1 if rep % 2 == 0 else -1]:
            shift = (rep // 2) % len(modes)
            order = modes[shift:] + modes[:shift]
            for mode in order[::1 if rep % 2 == 0 else -1]:
                trials.append(dict(name=name, connections=n, records=4096, bytes=4096,
                                   tables=0 if mode in ("redis", "hash") else tables,
                                   rate=rate, miss=miss, mode=mode,
                                   ms=ms, seed=42+rep))
    return trials


def digest(p):
    return hashlib.sha256(p.read_bytes()).hexdigest()


def prepare(run, cases, fs, executables=WORK, group_object=None, *, previous=False):
    (run / "plan.json").write_text(json.dumps(cases, indent=2))
    files = {
        "/init": executables / "kvm-init",
        "/uring-kv": executables / "uring-kv",
        "/ukv-plan.json": run / "plan.json",
        "/lookup.bpf.o": WORK / "fixture/obj/lookup.bpf.o",
        "/wide.bpf.o": WORK / "wide/obj/lookup.bpf.o",
    }
    old = WORK / "cores/steps-1/obj"
    if previous:
        files["/lookup.bpf.o"] = old / "fixture.bpf.o"
        files["/wide.bpf.o"] = old / "wide.bpf.o"
        group_object = old / "lookup.bpf.o"
    if any(c["mode"] == "group" for c in cases):
        files["/group.bpf.o"] = group_object or WORK / "group/obj/lookup.bpf.o"
    if any(c["mode"] == "checkpoint" for c in cases):
        files["/checkpoint.bpf.o"] = old / "lookup.bpf.o"
        if files["/checkpoint.bpf.o"].read_bytes() == files["/group.bpf.o"].read_bytes():
            raise ValueError("control and unrolled objects are identical")
    binaries = [files["/init"], files["/uring-kv"]]
    env = dict(os.environ)
    if any(c["mode"] == "redis" for c in cases):
        redis_root = ROOT/"target/redis-bin/extracted/usr"
        files["/redis-server"] = Path(os.environ.get("REDIS_SERVER", redis_root/"bin/redis-server"))
        files["/bench-redis"] = WORK/"bench-redis"
        binaries += [files["/redis-server"], files["/bench-redis"]]
        env["LD_LIBRARY_PATH"] = str(redis_root/"lib/x86_64-linux-gnu")
    return pack(run, files, binaries, fs, env)


def pack(run, files, binaries, fs="ext4", env=None, *, fs_mib=128):
    """Pack the guest binaries and observations plan without attaching a host disk."""
    for p in binaries:
        for line in sp.check_output(["ldd", p], env=env, text=True).splitlines():
            if "not found" in line:
                raise RuntimeError(line)
            name = line.split("=>")[-1].strip().split()[0]
            if name.startswith("/"):
                dest = name if "ld-linux" in name else "/lib/x86_64-linux-gnu/" + Path(name).name
                files[dest] = Path(name).resolve()
    manifest = ["dir /dev 755 0 0", "nod /dev/console 600 0 0 c 5 1",
                "nod /dev/null 666 0 0 c 1 3", "nod /dev/urandom 444 0 0 c 1 9",
                "dir /proc 755 0 0", "dir /sys 755 0 0", "dir /tmp 1777 0 0",
                "dir /lib64 755 0 0", "dir /lib 755 0 0", "dir /lib/x86_64-linux-gnu 755 0 0"]
    if fs == "ext4":
        # Blank temporary filesystem in the initramfs, no host disk passed to QEMU.
        blank = run/"empty.ext4"
        with blank.open("xb") as f:
            f.truncate(fs_mib << 20)
        sp.run(["/usr/sbin/mkfs.ext4", "-q", "-b", "4096", "-O", "^has_journal",
                "-E", "lazy_itable_init=0,nodiscard", blank], check=True)
        files["/empty.ext4"] = blank
        manifest.append("nod /dev/loop0 600 0 0 b 7 0")
    manifest += [f"file {dest} {p} 755 0 0" for dest, p in files.items()]
    sources = run / "files"
    sources.write_text("\n".join(manifest) + "\n")
    with sp.Popen([CACHE / "out/guest/scripts/gen_init_cpio", "-t", "0", sources], stdout=sp.PIPE) as cpio:
        with gzip.open(run / "initrd", "wb", compresslevel=1) as f:
            while block := cpio.stdout.read(1024*1024):
                f.write(block)
        if cpio.wait():
            raise RuntimeError("initramfs assembly failed")
    return {k: digest(p) for k, p in files.items()}


def pin(vm, sock):
    # Ask the paused guest for vCPU thread IDs before allowing boot to start.
    sock.settimeout(10)
    with sock.makefile("rb") as f:
        if "QMP" not in json.loads(f.readline()):
            raise RuntimeError("QMP handshake failed")

        def execute(name):
            sock.sendall(json.dumps({"execute": name}).encode() + b"\n")
            while True:
                response = json.loads(f.readline())
                if "error" in response:
                    raise RuntimeError(response)
                if "return" in response:
                    return response["return"]

        execute("qmp_capabilities")
        vcpus = {c["cpu-index"]: c["thread-id"] for c in execute("query-cpus-fast")}
        tasks = {int(t.name) for t in Path(f"/proc/{vm.pid}/task").iterdir()}
        if set(vcpus) != set(range(16)) or not set(vcpus.values()) <= tasks:
            raise RuntimeError("unexpected QEMU topology")
        for core, tid in vcpus.items():
            os.sched_setaffinity(tid, {core})
            if os.sched_getaffinity(tid) != {core}:
                raise RuntimeError(f"bad vCPU affinity {core}")
        os.sched_setaffinity(vm.pid, {1})
        execute("cont")
        return vcpus


def run_guest(run, cases, kernel, files, *, progress=None, test_image=False):
    libs = TOOLS / "lib/x86_64-linux-gnu"
    env = dict(os.environ, LD_LIBRARY_PATH=f"{libs}:{TOOLS}/lib/llvm-22/lib",
               QEMU_MODULE_DIR=str(libs/"qemu"))
    qemu = [TOOLS/"bin/qemu-system-x86_64", "-accel", "kvm", "-cpu", "host,topoext=on",
            "-smp", "16,sockets=1,cores=8,threads=2", "-m", "4096M", "-nodefaults",
            "-no-reboot", "-nic", "none", "-display", "none", "-monitor", "none",
            "-serial", "stdio", "-L", TOOLS/"share/qemu",
            "-bios", TOOLS/"share/seabios/bios-256k.bin", "-kernel", kernel,
            "-initrd", run/"initrd", "-append", "console=ttyS0 rdinit=/init panic=1 quiet"]
    if test_image:
        # The cold-read experiment creates this private filesystem image.
        # Never expose a host block device or allow guest writes.
        image = run / "snapshot.ext4"
        if image.is_symlink() or not image.is_file() or "," in str(image):
            raise ValueError("expected a private regular snapshot.ext4 file")
        qemu.extend(["-drive", f"file={image},format=raw,if=virtio,readonly=on,cache=none,aio=native"])
    siblings = [(Path(f"/sys/devices/system/cpu/cpu{i}/topology/thread_siblings_list")
                 .read_text().strip()) for i in range(16)]
    if siblings != [f"{i&~1}-{i|1}" for i in range(16)]:
        raise RuntimeError("review CPU placement for this host before running")
    meta = dict(host=platform.release(), cpu=next(s.split(": ", 1)[1] for s in
                Path("/proc/cpuinfo").read_text().splitlines() if s.startswith("model name")),
                siblings=siblings, kernel=kernel.name, kernel_sha256=digest(kernel), files=files,
                qemu=sp.check_output([qemu[0], "--version"], env=env, text=True).splitlines()[0],
                args=list(map(str, qemu[1:15])), uid=os.getuid())
    deadline = time.monotonic() + 60
    host, guest = socket.socketpair()
    fd = guest.fileno()
    qemu.extend(["-S", "-chardev", f"socket,id=qmp,fd={fd}", "-mon", "chardev=qmp,mode=control"])
    with host, guest, sp.Popen(qemu, env=env, pass_fds=(fd,), stdin=sp.DEVNULL,
                             stdout=sp.PIPE, stderr=sp.STDOUT) as vm, \
            selectors.DefaultSelector() as sel, (run/"console.log").open("wb") as log:
        try:
            guest.close()
            meta["vcpus"] = pin(vm, host)
            if test_image:
                # Confirm the kernel opened the image with O_DIRECT, and
                # record actual host read bytes at each result boundary.
                task = Path(f"/proc/{vm.pid}")
                flags = []
                for fd in (task / "fd").iterdir():
                    if fd.resolve() == image.resolve():
                        info = (task/"fdinfo"/fd.name).read_text().splitlines()
                        flags.append(int(next(r.split()[1] for r in info if r.startswith("flags:")), 8))
                if not flags or not all(f & os.O_DIRECT and f & os.O_ACCMODE == os.O_RDONLY for f in flags):
                    raise RuntimeError(f"unexpected disk flags {flags}")
                meta["test_disk"] = dict(flags=flags, format="raw", read_only=True, cache="none", aio="native")
            (run/"meta.json").write_text(json.dumps(meta, indent=2))
            sel.register(vm.stdout, selectors.EVENT_READ)
            idx, partial, buf = 0, b"", bytearray()
            while time.monotonic() < deadline and sel.select(max(0, deadline-time.monotonic())):
                data = os.read(vm.stdout.fileno(), 65536)
                if not data:
                    break
                log.write(data)
                log.flush()
                lines = (partial+data).split(b"\n")
                partial = lines.pop()
                for raw in lines:
                    line = raw.decode(errors="replace").strip()
                    if line.startswith("UKV_DATA "):
                        buf.extend(bytes.fromhex(line.split()[1]))
                    elif line == "UKV_END":
                        payload = zlib.decompress(buf)
                        buf.clear()
                        record = json.loads(payload)
                        if cases[idx] != record["config"]:
                            raise RuntimeError("wrong result order")
                        if test_image:
                            read_bytes = next(int(r.split()[1]) for r in (task/"io").read_text().splitlines()
                                              if r.startswith("read_bytes:"))
                            with (run/"host-io.csv").open("a") as sample:
                                sample.write(f"{idx},{read_bytes}\n")
                        (run/f"trial-{idx:03d}.json.gz").write_bytes(gzip.compress(payload, mtime=0))
                        if progress is not None:
                            progress(idx, record)
                            idx += 1
                            deadline = time.monotonic()+45
                            continue
                        p = [x for x in record["rows"] if x["kind"] == "phase"][-1]
                        s, cfg = record["server"]["stats"], cases[idx]
                        suffix = ""
                        if s.get("bpf_enters"):
                            suffix = (f" JIT={s['bpf_jit_bytes']} batch={s['searches']/s['bpf_enters']:.2f}"
                                      f" submits/GET={s['bpf_submits']/s['searches']:.2f}")
                        print(f"{idx+1}/{len(cases)} {cfg['name']} {cfg['mode']} seed={cfg['seed']}"
                              f" {p['goodput']:,.0f}/s p99={p['answer_p99_us']}us{suffix}", flush=True)
                        idx += 1
                        deadline = time.monotonic()+45
                    elif line == "UKV_PERF PASS" and idx == len(cases):
                        print(line, flush=True)
                        return
                    elif "UKV_PERF FAIL" in line or "Kernel panic" in line:
                        raise RuntimeError(line)
                    elif line.startswith("UKV_FS"):
                        meta["fs"] = line
                        if test_image:
                            (run/"meta.json").write_text(json.dumps(meta, indent=2))
                        print(line,flush=True)
                    elif line.startswith("UKV_BOOT"):
                        meta["boot"] = line
                        (run/"meta.json").write_text(json.dumps(meta, indent=2))
                        print(line, flush=True)
                    elif not line.startswith(("UKV_START", "libbpf: struct_ops")):
                        print(line[:500], flush=True)
            raise RuntimeError("guest stopped or timed out")
        finally:
            if vm.poll() is None:
                vm.terminate()
                try:
                    vm.wait(timeout=5)
                except sp.TimeoutExpired:
                    vm.kill()
                    vm.wait()
            elif not log.tell():
                print(vm.stdout.read().decode(errors="replace")[:1000])


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("suite", choices=["smoke", "main", "control", "width", "check", "extra", "group", "trace", "saturation", "pmu", "pmucpu", "perfcheck", "scale", "unroll", "unroll-control"])
    ap.add_argument("name")
    ap.add_argument("--reps", type=int, default=1)
    ap.add_argument("--ms", type=int, default=1200)
    ap.add_argument("--fs", choices=["ext4", "rootfs"], default="ext4")
    ap.add_argument("--kernel", type=Path, default=KERNEL)
    ap.add_argument("--previous", action="store_true",
                    help="use the archived one-comparison search from cores/steps.sh 1")
    ap.add_argument("--executables", type=Path, default=WORK,
                    help="directory containing an alternate guest kvm-init and uring-kv")
    args = ap.parse_args()
    if not re.fullmatch("[a-zA-Z0-9_-]+", args.name) or args.reps <= 0 or args.ms < 400 or args.ms % 100:
        ap.error("need a fresh directory name, positive repeats and a multiple of 100 ms >=400")
    if args.previous and args.suite.startswith("unroll"):
        ap.error("the comparison already includes the previous search")
    cases = matrix(args.suite, args.reps, args.ms)
    run = WORK / args.name
    run.mkdir()
    files = prepare(run, cases, args.fs, args.executables.resolve(), previous=args.previous)
    run_guest(run, cases, args.kernel, files)


if __name__ == "__main__":
    main()
