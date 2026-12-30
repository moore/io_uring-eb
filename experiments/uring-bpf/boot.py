#!/usr/bin/env python3
"""Pack the fixture and run x86 Linux with no host mounts or network."""
import argparse
import os
import selectors
import subprocess as sp
import sys
import time
from pathlib import Path


def initramfs(build, kernel):
    # gen_init_cpio can describe /dev/console without a privileged mknod.
    items = [
        "dir /dev 755 0 0",
        "nod /dev/console 600 0 0 c 5 1",
        "nod /dev/null 666 0 0 c 1 3",
        "dir /sys 755 0 0",
        "dir /proc 755 0 0",
        "dir /data 755 0 0",
        "file /init obj/init 755 0 0",
        "file /lookup.bpf.o obj/lookup.bpf.o 444 0 0",
    ]
    for name in (build / "corpus").read_text().splitlines():
        p = build / "data" / name
        if not name.replace("-", "").isalnum() or not p.is_file() or p.is_symlink():
            raise ValueError(f"Unexpected fixture {p}")
        items.append(f"file /data/{p.name} data/{p.name} 444 0 0")
    (build / "files").write_text("\n".join(items) + "\n")
    with (build / "initrd").open("wb") as out:
        sp.run([kernel / "scripts/gen_init_cpio", "-t", "0", "files"],
               cwd=build, stdout=out, check=True)


def run(build, kernel, timeout, kvm_kernel=None):
    accel, cpu = ("kvm", "host") if kvm_kernel else ("tcg,thread=single", "max")
    argv = [
        os.environ.get("QEMU", "qemu-system-x86_64"),
        "-accel", accel, "-cpu", cpu, "-smp", "1", "-m", "512M",
        "-nodefaults", "-no-reboot", "-nic", "none", "-display", "none",
        "-monitor", "none", "-serial", "stdio",
        "-kernel", kvm_kernel or kernel / "arch/x86/boot/bzImage", "-initrd", build / "initrd",
        "-append", "console=ttyS0 rdinit=/init panic=1 quiet",
    ]
    for var, option in [("QEMU_DATA_DIR", "-L"), ("QEMU_BIOS", "-bios")]:
        if os.environ.get(var):
            argv.extend([option, os.environ[var]])
    end = time.monotonic() + timeout
    log = build / "serial.log"
    with log.open("wb") as out, sp.Popen(argv, stdin=sp.DEVNULL, stdout=sp.PIPE,
                                        stderr=sp.STDOUT) as vm, selectors.DefaultSelector() as sel:
        sel.register(vm.stdout, selectors.EVENT_READ)
        pending = b""
        try:
            while time.monotonic() < end and sel.select(max(0, end - time.monotonic())):
                chunk = os.read(vm.stdout.fileno(), 65536)
                if not chunk:
                    break
                out.write(chunk)
                out.flush()
                lines = (pending + chunk).split(b"\n")
                pending = lines.pop()
                for raw in lines:
                    line = raw.rstrip(b"\r").decode(errors="replace")
                    print(line, flush=True)
                    if line == "UKV_FIXTURE PASS":
                        return
                    if line == "UKV_FIXTURE FAIL":
                        raise SystemExit(f"Guest test failed, see {log}")
            why = "timed out" if time.monotonic() >= end else "exited"
            raise SystemExit(f"QEMU {why} without success, see {log}")
        finally:
            if vm.poll() is None:
                vm.terminate()
                try:
                    vm.wait(timeout=5)
                except sp.TimeoutExpired:
                    vm.kill()
                    vm.wait()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("build", type=Path)
    parser.add_argument("--kernel-build", type=Path)
    parser.add_argument("--kvm-kernel", type=Path, help="boot this image with KVM instead of TCG")
    parser.add_argument("--timeout", type=int, default=60)
    args = parser.parse_args()
    build = args.build.resolve()
    kernel = (args.kernel_build or build / "guest").resolve()
    initramfs(build, kernel)
    run(build, kernel, args.timeout, args.kvm_kernel)


if __name__ == "__main__":
    main()
