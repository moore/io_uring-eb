# Native io_uring lookup benchmark

[Native controls](native-controls/README.md) · [Guest benchmark](README.md) · [Driver](native.py) · [Startup code](native-start.c) · [Analysis](analyze.py)

This compares the Rust query worker with two eBPF search loops using the
host kernel. The server and generator run on loopback. No VM is involved
in measurement. The regular Cargo build stays unchanged.

## Run on this workstation

The native executable and the objects from the KVM runs are already
built in `target/bpf-lab`. From the repository root in a normal terminal,
as your regular user, run

```sh
./experiments/uring-bpf/perf/native.py --with-bpf
```

The driver asks for local sudo authentication. Never run the driver itself
with sudo. An environment with `NoNewPrivs: 1` cannot use sudo to load the
program. For a short check, append `--quick --reps 1` to run six trials at
128 connections. Omit `--with-bpf` for unprivileged Rust and hash controls.

The driver prints the run directory under `target/bpf-lab/native/` and
writes each compressed observation as the corresponding trial finishes.
A completed run contains `summary.csv` and `trials.csv`. A partial run
will fail replay. The driver serializes measurements to avoid interference
between concurrent invocations. Close other CPU-heavy applications first.

### What the loader does

* [native-build.sh](native-build.sh) links the three existing BPF objects into
  a temporary build of the server. It records SHA-256 hashes of the binary
  and objects. The benchmark verifies the hashes at startup.
* The driver uses `sudo` and `setpriv` only for the eBPF variants. The test
  executable starts with your UID, primary GID and two capabilities,
  `CAP_BPF` and `CAP_PERFMON`. Treat the local checkout, binaries and build
  tools as trusted code. No file capabilities, kernel settings or boot
  configuration are changed.
* [native-start.c](native-start.c) attaches a fixed embedded program to a
  disabled ring, checks its JIT length and drops the capabilities before
  opening the database, creating threads or listening on TCP.
  [bridge.c](bridge.c) enables the single-issuer ring on the query thread.
  There is no fallback to the Rust search if loading fails.
* The Python driver checks the server threads' UID, capability sets,
  `NoNewPrivs` and CPU affinities before starting the unprivileged generator.
  A trial must also report actual program activity, valid batch counts,
  correct replies and a nonzero JIT length for either eBPF variant.

## Matched workloads

The full native comparison uses 84 trials drawn from the KVM `extra` plan.
For each of seeds 42–45 it runs Rust and both 16-slot variants, individual
submission (`16`) and grouped submission (`group`). Each trial has a
one-second warm-up and a one-second measurement. The ceiling is shared
across connections. Server backpressure controls the realized rate.

| Connections | Tables | Offered ceiling in GETs/s |
| ---: | --- | ---: |
| 8 | 1 | 700,000 |
| 128 | 1 and 8 | 700,000 |
| 4,000 | 1 and 8 | 700,000 |
| 128 | 1 and 8 | 50,000 |

The separate controls use the same Rust cases and add the hash backend for
the 128- and 4,000-connection high-load single-table cases. The hash backend
uses an in-memory index and reads the values from a file.

All trials use 4,096 keys, 4 KiB values, 5% requested misses, a 700 µs
server admission target and a 2 ms client deadline. Goodput counts verified
hits and misses within that deadline. Answer p99 includes pacing and late
replies, and excludes unanswered requests. The CPU sample uses the middle
800 ms of the measured phase and checks that the server's storage read-byte
counter stayed flat during that interval.

The receiver, query thread and three writers run on logical CPUs 0, 2, 4,
6 and 8 respectively. Six generators run on 10–15. The script checks the
Ryzen 9 5900HX sibling layout, ext4 and 100 accounting ticks per second.
The previous guest used the same logical mapping and a loop-mounted ext4
image. Host and guest differ in scheduling, backing storage and user space.
Use the within-run, same-seed ratios to compare search paths.

## Replay and rebuild

To verify saved observations and produce a separate shareable archive,
set `run` to the printed directory and run

```sh
python3 -B experiments/uring-bpf/perf/analyze.py --archive "$run/replay" "$run"
cmp "$run/trials.csv" "$run/replay/trials.csv"
cmp "$run/summary.csv" "$run/replay/summary.csv"
```

To rebuild after source changes, use the [fixture toolchain and header
cache](../README.md) and install `xxd` if needed. Reuse the original
objects for matched measurements. If the objects are missing, build
them first with `./experiments/uring-bpf/perf/build.sh --objects-only`.

```sh
./experiments/uring-bpf/perf/native-build.sh
```

The build uses a temporary copy of the workspace and a separate Cargo
target directory. The host needs working `io_uring`, BTF, the BPF JIT
and `CONFIG_IO_URING_BPF_OPS=y` for the kernel search.
