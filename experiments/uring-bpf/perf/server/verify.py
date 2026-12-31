#!/usr/bin/env python3
"""Run the actual server unit suites, including live io_uring tests, inside KVM."""
import argparse
from hashlib import sha256
import json
import os
from pathlib import Path
import re
import struct
import subprocess
from run import kvm, OUT
from analyze import require


def executable(obj):
    """Extract SHF_EXECINSTR sections of a little-endian ELF64 BPF object."""
    require(obj[:6] == b"\x7fELF\x02\x01" and obj[18:20] == b"\xf7\0", "expected ELF64 eBPF")
    table, = struct.unpack_from("<Q", obj, 40)
    stride, count = struct.unpack_from("<HH", obj, 58)
    parts = []
    for i in range(count):
        flags, _, start, n = struct.unpack_from("<4Q", obj, table + i*stride + 8)
        if flags & 4:
            require(start + n <= len(obj), "truncated executable section")
            parts.append(obj[start:start+n])
    require(any(parts), "empty program")
    return parts


def check_program(reference):
    expected = executable(reference.read_bytes())
    for name in ("uring-kv", "uring-ebpf", "ebpf-lab"):
        data = (OUT/name).read_bytes()
        offsets = [m.start() for m in re.finditer(b"\x7fELF\x02\x01", data)
                   if data[m.start()+18:m.start()+20] == b"\xf7\0"]
        require(len(offsets) == int(name != "uring-kv"), f"{name} embedded object count")
        if offsets:
            require(executable(data[offsets[0]:]) == expected, f"{name} differs from reference")
    code = b"".join(expected)
    print(f"Embedded server and lab code match. {len(code)} bytes, SHA-256 {sha256(code).hexdigest()}")
    print("Default server contains no embedded BPF object.")


def binary(features, target=("--bin", "uring-kv"), env=None):
    args = ["cargo", "test", *target, "--offline", "--locked",
            "--release", "--no-run", "--message-format", "json", *features]
    messages = subprocess.check_output(args, cwd=kvm.ROOT, text=True, env=env)
    return Path(next(r["executable"] for r in map(json.loads, messages.splitlines())
                     if r.get("executable") and r["profile"]["test"]))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--tag")
    modes = parser.add_mutually_exclusive_group()
    modes.add_argument("--access", action="store_true",
                       help="Run permission and fail-closed checks as guest uid 65534")
    modes.add_argument("--cold", action="store_true",
                       help="Build and check just the current cold policy in a diskless guest")
    modes.add_argument("--check-program", type=Path, metavar="OBJECT",
                        help="Compare the embedded programs with the search object and exit without KVM")
    args = parser.parse_args()
    if args.check_program:
        check_program(args.check_program)
        return
    if args.tag is None:
        args.tag = "cold" if args.cold else "access" if args.access else "verify"
    if not args.tag or Path(args.tag).name != args.tag or args.tag in (".", ".."):
        parser.error("--tag requires a new directory name")
    base = OUT / args.tag
    base.mkdir(parents=True)
    (base/"plan.json").write_text("[]")
    files = {"/init": OUT/"init"}
    if args.access or args.cold:
        probe = base/"probe"
        subprocess.run(["rustc", "--edition=2024", Path(__file__).with_name("access.rs"),
                        "-o", probe], check=True)
    if args.cold:
        subprocess.run(["bash", Path(__file__).with_name("build.sh"), "--cold-init"], check=True)
        target = kvm.ROOT/"target/ebpf"
        options = ["--target-dir", target, "--features", "ebpf"]
        subprocess.run(["cargo", "build", "--release", "--offline", "--locked",
                        "--bin", "uring-kv", *options], cwd=kvm.ROOT, check=True)
        files = {"/init": OUT/"cold-init", "/cold-access": probe,
                 "/uring-ebpf": target/"release/uring-kv",
                 "/cold-lsm-test": binary(options, ("--test", "lsm"),
                                          dict(os.environ, UKV_TEST_BINARY="/uring-ebpf")),
                 "/cold-unit-test": binary(options)}
    elif args.access:
        for name in ("uring-kv", "uring-ebpf"):
            files["/"+name] = OUT/name
            files[f"/{name}-test"] = probe
    else:
        files["/uring-kv-test"] = binary([])
        files["/uring-ebpf-test"] = binary(["--features", "ebpf"])
    binaries = list(files.values())
    files["/ukv-plan.json"] = base/"plan.json"
    manifest = kvm.pack(base, files, binaries, fs="tmpfs" if args.cold else "ext4")
    kvm.run_guest(base, [], Path(os.environ.get("UKV_KVM_KERNEL", kvm.KERNEL)), manifest)
    if args.cold:
        # A libtest filter that selects zero tests still exits successfully.
        log = (base/"console.log").read_text()
        require("EPERM before readiness" in log, "missing permission check")
        for test in ("cold_serves_", "short_index_read_", "server::live::lsm_lookup::"):
            require(f"test {test}" in log, f"missing cold tests matching {test}")


if __name__ == "__main__":
    main()
