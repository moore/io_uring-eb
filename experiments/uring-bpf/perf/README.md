# eBPF lookup in the TCP server on KVM

For the current server, see the [Cargo feature and Redis comparison](server/README.md)
and the [offline end-to-end dashboard](server/results/index.html).

For search optimization, start with the [standalone search benchmark](search/README.md)
and [offline lookup charts](search/results/index.html). The two drivers share
a cached LSM file and stop at the value offset or a miss.

This page covers the earlier [TCP comparison](unrolled/README.md) and
[offline TCP charts](unrolled/results/index.html). The earlier overlays
reconstruct the original experimental worker. They are unnecessary for
the current Rust or eBPF release build.

For the per-lookup perf counters and the single-core scaling test, see
[Search cost on KVM](cores/README.md) and the [offline comparison](cores/results/index.html).
[Follow GET 4](cores/walkthrough.html) to see where the search saves state between comparisons.

For the matched experiment on the host, see [Native io_uring lookup benchmark](NATIVE.md).

[Findings](RESULTS.md) · [Offline charts](results/index.html) · [Per-trial data](results/trials.csv) · [Medians](results/summary.csv) · [Original measurements](results/measurements.zip)

This experiment changes the lookup path in a temporary copy of the server.
The regular Cargo build stays independent of the kernel headers, LLVM BPF
backend and libbpf. The test never installs or boots a new host kernel.

## What the benchmark runs

* [build.sh](build.sh) applies [worker.patch](worker.patch) inside
  `target/bpf-lab/perf`. The same release executable runs the two server
  backends, the generator and the snapshot builders. The optional Redis
  generator uses the project's existing RESP decoder and [framing changes](resp.patch).
* [kvm.py](kvm.py) packages a guest init, the binaries, their runtime
  libraries, JIT input objects and a trial plan in an initramfs.
  QEMU uses KVM only, with no network device, shared directory or attached
  host disk. A private management socket identifies the paused vCPU threads.
  The launcher pins and checks them before boot. A separate serial stream
  carries compressed JSON after each measured workload.
* [init.rs](init.rs) runs as PID 1 inside the guest. It brings up loopback,
  mounts a blank ext4 image from the initramfs on a guest loop device, builds
  the requested fixtures, launches fresh processes and checks their exit
  status. It uses guest privileges for mounts and program loading.
* [bpf.rs](bpf.rs) and [bridge.c](bridge.c) connect the query worker to the
  [fixture's ring setup](../ring.h) and [JIT program](../loop.bpf.c).
  The query thread owns both rings. Search uses a separate ring with
  single-issuer and deferred task work. The native payload ring, admission
  policy, buffer pool and writers stay in place. A success must include
  a nonzero JIT length and the expected number of completed lookups.
* [analyze.py](analyze.py) checks counts, deadlines, thread placement,
  real lookup and payload I/O, error handling and sampled read bytes.
  [report.py](report.py) embeds the checked values directly in an HTML
  file. It needs no web server, external resources or JavaScript.

### What counts as a batch

The stock Rust worker interleaves independent searches, submits pending
reads together and resumes each search as completions arrive. In the guest
adapter the worker takes as many ready jobs as the current budget permits,
up to the selected limit. It never delays a GET to fill a batch. One
`io_uring_enter` drives the group through its dependent index and key reads.
Each lookup has separate page, key and cursor state. The worker publishes
misses and queues hits for the usual payload reads once the group returns.

| Mode | Searches per entry | Search SQE submission |
| --- | ---: | --- |
| `rust` | Adaptive | The normal file ring batches pending reads across GETs |
| `fixture` | Up to 2 | The original traced eBPF loop submits each read separately |
| `16` | Up to 16 | The same loop with per-request counters in place of the trace |
| `group` | Up to 16 | One helper call submits all ready reads before waiting |
| `checkpoint` | Up to 16 | Previous eBPF search, same grouped reads, one comparison per call |
| `hash` | No LSM | The resident hash index uses the same file-backed values |
| `redis` | No LSM | A separate Redis instance serves identical keys and values from RAM |

The two-slot and wider objects differ in tracing, ring size and maximum
concurrency. Compare `16` and `group` to isolate the submission change.
The adapter intentionally waits for the last lookup in each batch.
One slow storage read could delay the whole batch, even though the
[functional fixture](../README.md) also supports yielding to the caller.
The adapter treats verification failures, unexpected completions, short
search reads and other I/O errors as fatal. It is a benchmark prototype.

## Reproduce the measurements

For the new grouped comparison, use the [unrolled search instructions](unrolled/README.md#reproduce).
The commands below cover the earlier two-slot and individual submission
experiments. They explicitly select the previous loop.

Start in the project root with the tools and build cache from
[`experiments/uring-bpf/run.sh`](../README.md). The host needs usable
`/dev/kvm` access and the CPU layout below. The guest needs built-in
loop, ext4, TCP, BTF, the eBPF JIT and `CONFIG_IO_URING_BPF_OPS`.
The benchmark also uses `mkfs.ext4`, `patch`, Python 3.11 or newer and
the Rust workspace's cached dependencies. The optional reference requires
`unzip` and Redis 8 with its shared libraries.

The tested kernel was the unpacked Ubuntu 26.10 generic image
`vmlinuz-7.3.0-27-generic`, SHA-256
`7b43eb2b49e96c2add0de354aa6b63b8fc4ecee5a9a44faa1378322e6915223e`.
Use `--kernel /path/to/vmlinuz` on each invocation to select a different
compatible guest image. The default points to the original local package cache.

```sh
lab=experiments/uring-bpf/perf
work=target/bpf-lab/perf
"$lab/build.sh" --with-redis
"$lab/cores/steps.sh" 1
python3 "$lab/kvm.py" check preflight --previous --ms 600
python3 "$lab/kvm.py" main balanced --previous --ms 1200 --reps 6
python3 "$lab/kvm.py" extra extra --previous --ms 1000 --reps 4
python3 "$lab/analyze.py" --archive "$work/results" "$work/balanced" "$work/extra"
python3 "$lab/report.py" "$work/results"
```

Each VM needs a new output directory name. The charts expect the suite
directories to be named `balanced` and `extra`. If those names are taken,
replay into fresh directories and copy the observation files to those
names in a separate analysis directory. Without Redis, omit
`--with-redis`, use `smoke` in place of `check` and run just `main`.
Set `REDIS_SERVER` to the local server executable if it is outside the
project's extracted package cache.

To regenerate both tables and charts from the included raw observations
without KVM, use a fresh directory.

```sh
lab=experiments/uring-bpf/perf
replay=$(mktemp -d)
unzip -q "$lab/results/measurements.zip" -d "$replay"
python3 "$lab/analyze.py" "$replay/results" "$replay/balanced" "$replay/extra"
python3 "$lab/report.py" "$replay/results"
```

## Measurement boundaries

The host has eight physical cores and two hardware threads per core.
vCPU `i` used logical CPU `i`. The server used CPUs 0, 2, 4, 6 and 8 for
receive, query and three writers. CPU 1 handled the guest controller and
the QEMU control thread. Generators used 10 through 15, with one persistent
TCP connection per virtual client. The launcher checks sibling pairs before
running. Review both CPU maps on another machine.

The server limits expected admission-to-retirement time to a target mean
of 700 µs. The client's 2 ms deadline starts at submission and includes
pacing. The send rate is a ceiling. Clients obey their own adaptive send
windows, so actual rates can differ. Phase one warms the system and phase
two supplies the rates and latency distributions. Answer p99 includes every
verified answer, even a late one. Silent refusals and locally rejected
requests are counted separately. Wire p99 subtracts client pacing before
taking the percentile.

The CPU sample excludes the first and last 100 ms of phase two. Scheduler
runtime comes from guest task `schedstat`. Kernel ticks come from each
thread's `stat` file. Query CPU per answer divides its share of a core by
the rate of all verified answers, including late answers. This estimate
includes polling and work for other GETs. Use it for comparisons of
aggregate workload cost.
Index, payload and ring counters cover both phases. The regular file
ring counts all reads on Rust and only payloads on eBPF. The combined
entry count adds the eBPF search entries exactly once. It excludes network
activity and counts helper invocations separately. Per-trial measurements
are paired by workload and random seed. The main suite runs every ordering
of its three modes once.

## Check the filesystem effect

The optional trace suite requires guest tracefs histogram triggers. These
commands count asynchronous work by opcode inside two disposable guests.
They leave the host's tracing settings untouched.

```sh
lab=experiments/uring-bpf/perf
work=target/bpf-lab/perf
python3 "$lab/kvm.py" trace ext4-check --ms 500 --fs ext4
python3 "$lab/kvm.py" trace tmpfs-check --ms 500 --fs rootfs
python3 "$lab/analyze.py" "$work/traces" "$work/ext4-check" "$work/tmpfs-check"
```

The [trace observations](results/filesystem-check.zip) can also be
unpacked and passed to the last command. The analyzer checks opcode 22
(`IORING_OP_READ`), total event counts, dropped events and the filesystem
type. The diagnostic workload uses the Rust and 16-slot individual paths
at 128 connections with one and eight tables. Diagnostic observations
are kept separate from the workload suites.
