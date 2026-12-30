#!/usr/bin/env python3
"""Optional Ubuntu 26.04 development host setup without a system package install."""
import hashlib
import platform
import shlex
import subprocess as sp
import sys
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from urllib.parse import unquote, urlsplit

PACKAGES = """
bison flex m4 libelf-dev libzstd-dev pahole libdwarves1 libdw-dev
qemu-system-x86 qemu-system-common qemu-system-data seabios
libaio1t64 libfdt1 libpmem1 libslirp0 librdmacm1t64 libdaxctl1 libndctl6
clang-22 libclang-common-22-dev libclang-cpp22 llvm-22 libelf1t64 libdw1t64
""".split()


def fetch(cache, row):
    uri, name, size, checksum = shlex.split(row)
    algorithm, digest = checksum.split(":")
    path = unquote(urlsplit(uri).path)
    if (not path.startswith("/ubuntu/pool/") or Path(name).name != name
            or algorithm not in ("SHA256", "SHA512")):
        raise SystemExit(f"Unexpected package metadata for {name}")
    target = cache / "download" / name

    def valid():
        if not target.is_file() or target.stat().st_size != int(size):
            return False
        with target.open("rb") as f:
            return hashlib.file_digest(f, algorithm.lower()).hexdigest() == digest

    for mirror in ("archive.ubuntu.com", "us.archive.ubuntu.com", "mirrors.edge.kernel.org"):
        if valid():
            break
        sp.run(["curl", "--proto", "=https", "-fsSL", "--connect-timeout", "10",
                "--max-time", "120", "https://" + mirror + path, "-o", target])
    if not valid():
        raise SystemExit(f"Cannot verify {name} against local APT metadata")
    return target


def main(cache):
    os_info = platform.freedesktop_os_release()
    if (os_info["ID"], os_info["VERSION_ID"], platform.machine()) != ("ubuntu", "26.04", "x86_64"):
        raise SystemExit("The optional local package list targets Ubuntu 26.04 x86-64")
    packages = PACKAGES.copy()
    if not Path("/usr/lib/x86_64-linux-gnu/libLLVM.so.22.1").exists():
        packages.append("libllvm22")
    plan = sp.check_output(["apt-get", "download", "--print-uris", *packages], text=True)
    rows = [row for row in plan.splitlines() if row.startswith("'")]
    if len(rows) != len(packages):
        raise SystemExit("Incomplete APT package list")
    with ThreadPoolExecutor(4) as pool:
        paths = list(pool.map(lambda row: fetch(cache, row), rows))
    for path in paths:
        sp.run(["dpkg-deb", "-x", path, cache / "tools"], check=True)
    print(f"Verified and unpacked {len(paths)} local packages in {cache / 'tools'}")


if __name__ == "__main__":
    main(Path(sys.argv[1]))
