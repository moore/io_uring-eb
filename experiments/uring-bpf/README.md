# Run the Rust LSM search inside Linux

The [ordinary server](../../docs/lsm.md) reads a page, returns to the Rust
query thread to choose the next read, and repeats. This fixture runs those
decisions in a verified eBPF program attached to an `io_uring`. A single
`io_uring_enter` can drive an entire lookup through multiple tables.

[Build both servers](../../docs/lsm.md#choose-the-lsm-reader) ·
[Full TCP comparison with Redis](perf/server/README.md) ·
[Search microbenchmark](perf/search/README.md) · [Offline lookup charts](perf/search/results/index.html) ·
[Earlier KVM TCP comparison](perf/unrolled/README.md) ·
[Step through one lookup](perf/cores/walkthrough.html)

**The strongest result is progress with a read outstanding.** The guest
withheld one lookup's first page. A single thread received and checked
32 other answers on the same ring before releasing the page. The original
lookup then finished correctly. A page fault in a synchronous `mmap` search
could stall that same thread.

This is a functional test. The snapshots are files in a software-emulated
guest's initramfs. The test says nothing about real disk latency, TCP
throughput, or the speed relative to Redis. The default server uses its
userspace Rust reader. The `ebpf` Cargo feature builds the TCP server
with the kernel reader. A separate [KVM benchmark](perf/server/README.md)
compares these two binaries and Redis using the same guest and clients.

## Run it

From the repository root on an x86-64 Linux development machine, run

```sh
./experiments/uring-bpf/run.sh
```

On this workstation the dependencies are cached under `target/bpf-lab`.
A first build downloads the [Linux 7.4 source archive](https://cdn.kernel.org/pub/linux/kernel/v7.x/linux-7.4.tar.xz),
checks the SHA-256 in [run.sh](run.sh), and builds a small kernel, its UAPI
headers and libbpf. Cargo also needs the repository's locked dependencies.
Allow several GiB of build space. `JOBS` controls the kernel build parallelism.
`GUEST_TIMEOUT` defaults to 120 seconds after launch. The runner fails if the
guest exits early, reports an error, or never prints `UKV_FIXTURE PASS`.

The optional setup below is for an Ubuntu 26.04 x86-64 development host
like the one used here. It uses the local APT index to verify and unpack
the extra tools under `target/bpf-lab/tools` and then runs the same test.
It does not install system packages or run package maintainer scripts.

```sh
./experiments/uring-bpf/run.sh --bootstrap-ubuntu
```

* Start with Rust and Cargo, `rust-src` for the active toolchain, Python 3.11+,
  Bash, GCC, GNU Make, binutils, Linux development headers, static libc and
  zlib, pkg-config, Perl, bc, tar, xz, curl and the usual build utilities.
  With rustup, `rustup component add rust-src` provides the Rust sources.
* For a system installation, supply Clang and LLVM 22 with the BPF backend,
  flex, bison, m4, pahole, ELF and zstd development files including static
  libraries, and `qemu-system-x86_64` with firmware. The optional setup
  unpacks these extra packages on the tested distribution.
* The tested versions were Rust 1.98.1 (LLVM 22.1.8), Clang and LLVM 22.1.2,
  GCC 15.2, pahole 1.31, libbpf 1.9 and QEMU 10.2.1. [program.sh](program.sh)
  scopes `RUSTC_BOOTSTRAP=1` to building `core` for the
  [Rust BPF target](https://doc.rust-lang.org/stable/rustc/platform-support/bpf-unknown-none.html).
  The test crate has its own Cargo workspace and one path dependency.

## Why a guest

In the Linux 7.4 build tested here, User-Mode Linux (`ARCH=um`) retained
`BPF_SYSCALL`, `DEBUG_INFO_BTF` and `IO_URING`. It lacked `BPF_JIT`,
which [Linux requires for `IO_URING_BPF_OPS`](https://github.com/torvalds/linux/blob/v7.4/io_uring/Kconfig).
The separate `IO_URING_BPF` request filter cannot drive the read sequence.

[boot.py](boot.py) starts a stock x86-64 Linux kernel using
[QEMU software emulation](https://www.qemu.org/docs/master/system/introduction.html)
with one virtual CPU and 512 MiB RAM. The host runs QEMU as a regular
process with no KVM, network interface, disk image or shared filesystem.
The [guest init process](guest.c) runs with guest privileges and performs
the BPF load, ring setup and attachment there. The host needs no BPF load
permission, `io_uring` access, sysctl changes or reboot.

## Follow a lookup

1. [fixtures.py](fixtures.py) builds snapshots with the repository's
   `uring-kv lsm-build`. It computes expected answers from the input keys
   and values, resolving overlapping versions newest first.
2. [oracle.rs](oracle.rs) checks those answers on the host with the normal
   [Rust reader](../../lsm-reader/src/lib.rs). It records the kind, absolute
   offset and length of every read. The expected trace stays outside the
   BPF program's registered memory.
3. Guest init opens a snapshot, sets up an eight-entry submission ring
   and sixteen-entry completion ring, and registers two lookup slots.
   It supplies the file metadata, key, descriptor and scratch buffers.
   libbpf attaches a sleepable `io_uring_bpf_ops.loop_step` program.
   The test checks the loaded program type and requires a nonzero JIT length.
4. [loop.bpf.c](loop.bpf.c) consumes completions and submits real
   `IORING_OP_READ` operations via the [kernel ring callback](https://github.com/torvalds/linux/blob/v7.4/io_uring/bpf-ops.c).
   Each lookup has at most one read outstanding. CQE tags identify the slot
   and read number. A short read or negative result ends the lookup as an
   I/O error before the program can inspect stale bytes.
5. [search.rs](search.rs) uses the shared Rust search and a
   [72-byte cursor](../../lsm-reader/src/checkpoint.rs). The eBPF build
   unrolls [two edge probes and up to eight bisections](../../lsm-reader/src/lib.rs#L100-L191).
   One call searches the retained 4 KiB page until the next read or a
   final answer. It loads aligned 64-bit words from the index and saves
   only the cursor fields needed after the next read. Equal prefixes
   still trigger a separate candidate read of up to 264 bytes. A tombstone
   ends the search immediately.
6. On a hit, the program returns the payload offset and length. After
   `io_uring_enter` returns, guest init compares every read to the oracle
   and independently reads and checks the payload. Payload transfer,
   networking and server admission are outside this experiment.

For example, key 3,879 in the one-table numeric fixture needs four index
pages at offsets 4,096, 40,960, 57,344 and 65,536. A 264-byte read at
197,856 confirms the key. The program returns 16 bytes at offset 197,872.
There are five SQEs, five CQEs and one userspace entry for the search.

## Recorded run

The [guest serial output](results.txt) records the original Linux 7.4.0 run
before unrolling. The [search benchmarks](perf/search/README.md) cover
the current grouped program, which can process up to 16 starts or completions
in one callback. The two-slot error and overlap fixture handles one at a time.
The verifier made 44,993 instruction visits across the paths it examined.
This is a load-time statistic. It does not count instructions per query.

| Check | Observed |
| --- | ---: |
| Single-lookup calls matching the reference | 1,170 / 1,170 |
| Hits with verified values | 975 |
| Misses | 185 |
| Tombstones | 2 |
| Corrupt snapshots detected during traversal | 8 |
| Index reads | 6,793 |
| Candidate reads | 5,863 |
| Longest observed lookup | 128 reads in one entry |

The 17 snapshots cover one, two, four and eight tables, a full
1,048,575-row table with 4,097 index pages, all key lengths from 1 to 256,
empty values, empty tables, overwritten and deleted keys. The longest
case was a miss across eight runs where all keys shared the first 254
bytes. Its 24 page reads and 104 candidate probes wrapped both rings
repeatedly. The test also injects a bad descriptor, EOF, a short page,
a truncated key probe and invalid query lengths, then checks recovery.

The two concurrency tests use a pipe in place of one first-page read.
It contains the exact snapshot page once released. This controls completion
order without relying on storage timing.

* `UKV_OVERLAP` runs both lookups in one kernel entry. A helper releases the
  page only after the other slot has finished inside the kernel.
* `UKV_YIELD` returns to the caller on the first finished lookup. That same
  thread verifies and refills the ready slot 32 times before it writes the
  held page into the pipe. It then re-enters to collect the original result.

The two slots and detailed traces are test instrumentation. A server
integration would also need to wake an idle ring for new arrivals, handle
cancellation and backpressure, and return results to the existing writers.
The fixture assumes trusted, immutable inputs and exclusive ownership of
each in-flight slot.

## Debugging

The latest `serial.log`, `kernel.log`, `guest/.config`, `obj/lookup.bpf.o`
and `data/cases` live under `target/bpf-lab/out`. A verifier rejection fails
the run. The guest prints the end of the verifier log on failure. The build
also checks the object for unexpected external calls. Edit the Rust search
or add a case in `fixtures.py` and rerun the same command. The kernel and
Rust standard library builds are cached.
