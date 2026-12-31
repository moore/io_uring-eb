# Replay the end-to-end tests

[Results](README.md) · [Offline comparison](results/index.html) · [Server builds](../../../../docs/lsm.md#choose-the-lsm-reader)

## Use the recorded data

The [HTML comparison](results/index.html) contains the chart data. Download the file and open it locally in a browser with JavaScript enabled. There is no server or fetch step. For a text-only comparison use [summary.csv](results/summary.csv). The [trial table](results/trials.csv) has one row per measured phase. The [paired changes](results/paired.csv) summarize [differences by seed](results/differences.csv).

Python 3.11 or newer and the checkout are sufficient for the following checks. Run these commands from the repository root. They do not start a VM.

```sh
lab=experiments/uring-bpf/perf/server
replay=$(mktemp -d)
python3 -B "$lab/evaluate.py" --from-archive "$lab/results/measurements.zip" --out "$replay"
python3 -B "$lab/redis_history.py" --from-archive "$lab/results/redis-replay.zip" --out "$replay"
for file in summary.csv trials.csv paired.csv differences.csv index.html redis-history.csv; do
    cmp "$lab/results/$file" "$replay/$file"
done
```

Optionally run `node "$lab/check-dashboard.mjs" "$replay/index.html"` to exercise all 58 dashboard selections using only Node’s standard library. The [check](check-dashboard.mjs) also rejects an unexpanded template or an external data fetch.

The archives include the ordered plans, kernel and executable digests, CPU maps, console logs and the complete guest JSON for each trial. The logs omit the hex payloads already stored as numbered compressed files. The historical Redis check also reads the [original measurements](../results/measurements.zip).

## Check the current cold policy

Use the [lab toolchain](../../README.md#run-it), a cached guest kernel
with `CONFIG_IO_URING_BPF_OPS`, and access to `/dev/kvm` as described
below. The following command builds the current eBPF server and boots
a diskless guest. It checks that opening a `cold` table as guest UID
65534 fails before readiness. It then exercises the TCP protocol and
the query worker with eBPF enabled. It runs no benchmarks.

```sh
python3 -B experiments/uring-bpf/perf/server/verify.py --cold --tag "policy-$(date +%s)"
```

The guest log is in `target/bpf-lab/perf/integrated/<tag>/console.log`.
Use a fresh tag for each run. Run the ordinary Rust tests on the host.

## Build and run new trials

The following **historical comparison** uses separate server builds
and the original split reads. Run its commands in a checkout of
`9a62a61`, before `--table-policy` was introduced. The saved results
and the current cold policy check above work in the current checkout.

Use the [lab tools and Linux headers](../../README.md#run-it) with the Cargo dependencies cached locally. The default Rust build needs none of the extra BPF build tools. The experimental eBPF build needs LLVM 22, the matching Rust sources, the Linux UAPI headers and libbpf in `target/bpf-lab`. Build instructions for the two servers alone are in [docs/lsm.md](../../../../docs/lsm.md#choose-the-lsm-reader).

The benchmark uses Bash, Python 3.11+, `patch`, `unzip`, `ldd`, `mkfs.ext4`, QEMU and user access to `/dev/kvm`. The CPU map assumes eight physical cores with consecutive SMT siblings. The launcher checks the map before boot. Use trusted local executables and a guest kernel with built-in TCP, loop, ext4, BTF, the eBPF JIT and `CONFIG_IO_URING_BPF_OPS`. This run used the [same Ubuntu guest image as the previous tests](../README.md#reproduce-the-measurements). Set `UKV_KVM_KERNEL` to a local image if the original cache is unavailable. No VM run changes the host boot configuration or attaches BPF to the host kernel.

The Redis comparison expects Redis 8.0.5 in `target/redis-bin/extracted/usr/bin/redis-server` or the executable named by `REDIS_SERVER`. The packer looks for shared libraries in the corresponding cached `usr/lib/x86_64-linux-gnu` directory and on the host. The analyzer checks the version reported by the running Redis server.

```sh
lab=experiments/uring-bpf/perf/server
"$lab/build.sh"
python3 -B "$lab/verify.py"
python3 -B "$lab/verify.py" --access
python3 -B "$lab/run.py" smoke --ms 700 --tag quick
python3 -B "$lab/evaluate.py" --check quick
```

The [guest permissions check](access.rs) runs the benchmark binaries as guest uid 65534. It verifies an ordinary Rust LSM GET and a hash GET with the eBPF binary. Then it attempts to open the same valid LSM file with the eBPF binary and checks for a permission error before any readiness output. It changes no host permissions.

To verify the program used by the TCP server, build the standalone harness too. The optional standalone KVM step rechecks the fixed-file, unregistered and trace variants against the guest fixtures. Omit `--check-kvm` to build the standalone objects for the code comparison without booting a guest. The last command checks that only the eBPF builds embed a BPF object and compares its executable sections directly with those of the standalone fixed-file program.

```sh
experiments/uring-bpf/perf/search/build.sh --check-kvm
python3 -B "$lab/verify.py" --check-program target/bpf-lab/perf/search/programs/tuned_file.o
```

The build script copies the default and `--features ebpf` release executables directly from Cargo. The eBPF program is already in the binary. The script also builds the following controls.

- The `ebpf,tuning-lab` binary exposes the project's existing polling and admission overrides. Compare `lab` with `park` or `wide` inside the same build.
- The [historical worker overlay](../worker.patch) and [unrolled reader](../search/control.sh) recreate the pre-integration controls in temporary copies. The `old-rust` path uses the userspace reader with the old worker and ordinary file descriptors. The `old-ebpf` path loads the previous unrolled group program. Only these historical controls use the old environment-variable selector.
- The [RESP overlay](../resp.patch) changes the same load generator's request encoding, reply decoder and ordered ID tracking for Redis. The pacing, deadline handling and value checks stay the same.
- The [guest supervisor](../init.rs) with a [small patch](guest.patch) runs the black-box TCP tests, prepares the snapshots, launches the servers and measures thread CPU. Only the [window control](window.patch) adds an explicit client window argument. The [writer-count follow-up](layout.patch) changes placement for the sibling test. [verify.py](verify.py) runs the two Cargo unit-test executables in place of the black-box tests.

Run the full suites **sequentially**. The measurements depend on the pinned CPUs being available. Each suite creates a new directory in `target/bpf-lab/perf/integrated` and refuses to overwrite an existing run. Use a fresh workspace or move prior results aside to repeat the whole series. Use `--tag NAME` for one exploratory suite and `--check NAME` to check its raw data.

```sh
lab=experiments/uring-bpf/perf/server
python3 -B "$lab/run.py" main stage smt idle payload before miss window single triple long
python3 -B "$lab/evaluate.py" --out target/bpf-lab/perf/integrated/results
```

The optional Redis environment check requires the original local `target/bpf-lab/perf/extra/initrd`. It verifies the file hashes recorded in the previous run before replacing only the trial list in memory. A copy of that boot image is not redistributed. The archived JSON can be analyzed without the boot image.

```sh
python3 -B "$lab/redis_history.py" --out target/bpf-lab/perf/integrated/results
```

## What the tests control

QEMU boots a diskless, network-isolated guest with 16 vCPUs, each pinned to the corresponding host logical CPU. The guest uses TCP loopback. Snapshots reside on a temporary 128 MiB ext4 filesystem on a memory-backed loop device. The supervisor syncs and reads each new file before testing. Startup validation, JIT loading, Redis population and connection setup occur outside the measured phase.

CPU 0 runs the server receiver, CPU 2 runs the query worker, and 4, 6 and 8 run writers. With fewer writers the last CPUs are unused. Redis uses CPU 2 for its main thread and 0, 4, 6 and 8 for I/O. Load generators run on 10–15, or only 10 with a single connection. The guest supervisor and QEMU control thread use CPU 1. The SMT test places an additional compute thread on 1, 3, 5 or 9 with two writers. It runs after server startup and does not modify the server. The control on 9 leaves the physical server cores alone. The one- and three-writer follow-ups keep the same six generators. There is no spare core at three writers, so both of those comparisons use an unloaded baseline. The two-writer control helps check the effect of running an extra thread anywhere on the machine. Sharing resources on an SMT core is a sensitivity test. It does not remove a fixed percentage of CPU capacity.

The benchmark uses 4,096 8-byte numeric keys in big-endian order. Key `k` goes into table `k % tables`. A hit normally returns the same generated 4,096-byte value in every system. Every twentieth request on each client's sequence, with a per-client offset, asks for key 4,096 above the last key. In the all-miss suite every request uses that key. The zero-byte control preserves hit and miss semantics and removes the value read. It also changes record locality, response size and buffer pressure.

Each client holds a persistent connection. Its default maximum window is 16 and a single write carries at most 16 requests from that client. The generator pauses on a full window and may decline requests locally. The requested rate is an aggregate ceiling. Matching seeds pair each client's key sequence. They do not force the same number of sends under backpressure. The server targets a mean of 700 µs from admission to retirement. The client allows 2 ms from submission including pacing. There are no explicit negative acknowledgments.

Each trial uses two 1.2 s phases at the same ceiling, except for the `long` sweep where each phase lasts 6 s. The first warms the workload. The second supplies the client rates and latency distributions. Thread CPU uses two guest `schedstat` observations about one second apart inside phase two (5.8 seconds apart for `long`). The kernel and user split comes from 100 Hz task ticks. Thread percentages include idle polling. Query CPU time per answer divides this sample's utilization by the whole second-phase answer rate, so it is an estimate. Server counters and high-water marks cover **both phases**, including warmup. Trial order rotates within each group using a balanced sequence of predecessors and positions. The comparison uses medians of per-seed percentage changes, which can differ from the change between two medians.

[run.py](run.py) defines the following suites. Each listed combination receives the stated number of repetitions.

| Suite | Workload | Comparison | Repeats |
| --- | --- | --- | ---: |
| `main` | 1, 8, 32, 128, 1,024 and 4,000 connections at 50k, 150k and 700k/s | Rust and eBPF with one and eight tables, Redis, resident hash | 6 |
| `long` | 128 and 4,000 connections at 700k/s, 6 s warmup and 6 s measurement | All six systems from `main` | 6 |
| `before` | 8, 128 and 4,000 connections at 700k/s | Both current engines and both previous controls, by depth | 8 |
| `stage` | 128 and 4,000 connections at 700k/s | One, two or three writers and the lab build with adaptive settings, polling disabled or admission fixed at 256 | 6 |
| `smt` | Same as `stage`, two writers | Compute on the sibling of admission, query, writer 1 or a spare core | 8 |
| `single`, `triple` | One table at 128 and 4,000 connections with 1 or 3 writers | No added load versus compute on the sibling of admission, query or writer 1 | 8 |
| `idle` | 128 and 4,000 connections at 50k/s | Adaptive polling and all polling off in the lab build | 6 |
| `payload` | 128 and 4,000 connections at 700k/s | Empty and 4 KiB values, same eBPF engine | 8 |
| `miss` | 128 and 4,000 connections at 700k/s | All six systems from `main`, all misses | 6 |
| `window` | 1 and 8 connections at 700k/s | All six systems with per-client caps of 1, 16 and 64 | 6 |

## Read the counters

- `sent_s` counts GETs that reached the wire. `answered_s` includes late verified replies. `timely_s` includes only verified hits and misses within the client deadline.
- `answer_p99_us` uses every verified answer including late ones. For uring-kv these reconcile with all admitted requests over the run. `wire_p99_us` starts at the first write. `ontime_p99_us` is the narrower percentile of on-time answers. Unanswered GETs have no reply timestamp.
- `silent_pct` counts unanswered sends, `late_pct` counts late answers and `timeout_pct` includes both. Locally rejected work never enters these denominators. Treat each column's median independently.
- `lowest_bin_*` is the 100 ms interval of phase two with the smallest timely rate. Its timestamp starts at the beginning of phase two. Its send and local rejection rates describe the same interval. Use the trial rows to identify a load generator backing off during a run.
- `rx_pct` includes connection handling, reads, parsing, admission and retirement. `query_pct` includes search, payload submission and completions. `writer_max_pct` is the busiest single writer in each trial. A value of 100% is one logical CPU.
- `admission_mean_us` divides estimated residence time by retirements. The receiver samples outstanding depth at each retirement and reads the clock on first admission, at drain or every 10,000 retirements. This mean and all four rejection causes cover warmup **and** measurement. They can differ from the measured-phase `silent_pct`.
- `entries_get` combines the shared file ring and eBPF search enters. `batch` is the number of searches per eBPF entry. `helper_calls_get` counts submission groups inside the kernel. `query_polls_get` counts idle checks by the worker, separate from BPF callbacks.
- The [validator](evaluate.py) checks plans, executable identity, placement, storage reads, stream use, response contents via the generator, trial and sample reconciliation, query counts, ring completions and admission retirement. The table of [paired changes](results/paired.csv) names the reference in each row. A positive timely change means higher throughput. A positive p99 change means slower replies.
