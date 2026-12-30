# Measuring search work on KVM

[Results](README.md) · [Offline comparison](results/index.html) · [Trial medians](results/summary.csv) · [Raw observations](results/measurements.zip)

## What runs inside the guest

All experiments here run in KVM. The host and guest use Ubuntu 7.3.0-27-generic on an AMD Ryzen 9 5900HX. The guest has 4 GiB, eight cores with two hardware threads each, and no NIC or host disk. Each vCPU thread is pinned to the corresponding host logical CPU before boot. The guest creates a new ext4 volume on a RAM-backed loop device, builds the fixtures, loads the eBPF program and opens its own perf events. Nothing changes the host's perf, BPF or io_uring permissions.

### Fixed lookups

[run.py](run.py) constructs matched trials. Each row starts a fresh process on CPU 2. [lookup.rs](lookup.rs) warms up with 4,096 lookups and measures 40,960 more. Each seed from 42 through 47 gets a different permutation of the three backends. The order of the workloads reverses on alternate seeds.

* **Rust** runs the [server's traversal](../../../../src/server/worker/runs.rs) and ordinary io_uring reads. [batch.rs](batch.rs) drives a batch to completion and records each answer before reading any payload.
* **Native cursor** uses the same I/O driver as Rust. [work-build.sh](work-build.sh) selects the reader's BPF-specific code paths in a copy and compiles [rust_next](../../search.rs) to x86-64 with a function boundary per transition. [step.rs](step.rs) adapts it to the server's resume API. This includes the BPF-compatible request format, key comparison code and cursor validation. It controls for those design choices together. JIT code quality alone remains unmeasured.
* **Grouped eBPF** uses the actual [ring adapter](../bridge.c), [grouped submission loop](../../loop.bpf.c) and JIT program. [group.rs](group.rs) passes the same prepared keys to that adapter. The worker enters the kernel once per batch. Both backends drain all work before beginning the next batch.

The fixtures contain 4,096 eight-byte keys with 4 KiB values, distributed round-robin across one or eight tables. The mixed workload draws with replacement. Every twentieth key is just past the end of the key range. The comparison probes use a fixed hit on the first page of a single table. Keys 0, 127, 16, 4 and 1 need 1, 3, 6, 8 and 10 prefix comparisons respectively.

Jobs, expected offsets and pre-faulted output arrays are prepared outside the interval. The measured work starts with taking a prepared job, includes lookup I/O, cursor handling, batch accounting and recording the offset or miss, and stops before checking answers. It excludes TCP, admission, idle polling, payload reads and reply processing. A dummy unconnected socket satisfies the ordinary peer ownership checks. The reading thread and guest loop device must show unchanged storage read bytes and sectors across both warm-up and measurement.

The child checks **every** result against the fixture layout. [replay.py](replay.py) independently recomputes the expected checksum and hits. It reconciles search and I/O counts, verifies JIT execution and compares table visits, page reads, key reads and submission groups for the same inputs. A submission group is a Rust file-ring flush or a grouped eBPF submission helper call. It is distinct from crossing into the kernel.

### Hardware events

[pmu.rs](pmu.rs) uses Linux [perf_event_open](https://man7.org/linux/man-pages/man2/perf_event_open.2.html) inside the guest. Four counting events cover both user and kernel execution. They are read once on either side of a whole trial. Event reads have a small fixed cost and the snapshots are slightly staggered. No sampling interrupts or per-request counter reads are needed. Replay rejects intervals where any event spent less time running than enabled.

| Column | Source |
| --- | --- |
| `instructions` | Retired CPU instructions, including JIT-generated native instructions |
| `cycles` | CPU cycles during execution |
| `l2_data` | Zen 3 event 0x64, mask 0x08, data requests missing L2 |
| `l2_inst` | Zen 3 event 0x64, mask 0x01, instruction fetches missing L2 |
| `l2_misses` | Sum of those two counts per trial, excluding L2 prefetch |
| `ipc` | Retired instructions divided by cycles within each trial |

The mask definitions come from the [Linux Zen 3 perf table](https://github.com/torvalds/linux/blob/master/tools/perf/pmu-events/arch/x86/amdzen3/cache.json#L156-L191). Raw event encodings are model-specific. The guest checks for AMD family 25, model 80. On other processors, choose and validate appropriate events before using this test. The instruction counter measures architectural retirement. Scheduled micro-ops and eBPF bytecode would require different metrics.

Before each instrumented suite, a two-instruction countdown and warmed randomized pointer chains of 64 KiB and 16 MiB exercise the counters. See [calibration results](results/controls.csv). The main scope is the query thread. A CPU-wide control on guest CPU 2 includes any other activity on that vCPU. A third control times the same work with the events closed. No counters here include guest work executed on other CPUs or host-side VM overhead outside the vCPU.

[trials.csv](results/trials.csv) normalizes counts and elapsed nanoseconds per verified lookup. [summary.csv](results/summary.csv) reports independent medians over seeds, so sums of component medians can differ from the median of the sum. Reported percentage differences are ratios of medians unless labeled as paired.

### TCP and core allocation

The [TCP harness](../README.md) uses 128 persistent connections, a 2 ms deadline and a 700 µs mean admission target. Its rate setting is a ceiling. Each trial spends equal time warming and measuring. Throughput counts timely answers. Answer p99 includes all verified answers, including late ones, and excludes silent refusals. CPU runtime comes from guest schedstat in the middle of the measured phase, excluding 100 ms at either end. Kernel CPU uses coarser scheduler ticks. The server must show no new storage read bytes during the sample.

* `saturation` changes the offered ceiling with the original one query worker and three writers.
* `scale` keeps two writers on CPUs 6 and 8, receive on 0 and generators on 10–15. [scale.patch](scale.patch) assigns whole connections to one or two query workers. It splits the buffer budget and gives each worker its own queue, file ring and grouped eBPF ring. Admission remains shared. The SMT pair uses CPUs 2 and 3, the separate-core pair uses 2 and 4. The single-worker controls use CPU 2, CPU 4 or CPU 2 with empty-queue spinning disabled.
* `pmu` and `pmucpu` compare perf on the TCP query thread or its vCPU with uninstrumented runs. [TCP counters](results/tcp/counters.csv) include warm-up and the measured phase, normalized by full-run completed work. They include idle polling, payload work and scheduling. The isolated lookup trial is the efficiency comparison.

## Replay without a VM

From the repository root, Python 3.11 or later and unzip are sufficient. The archive contains each plan, machine and binary metadata, and the original compressed observations. The [verifier excerpt](results/verifier10.txt) comes from a separate unsuccessful load and has no timing observations in the archive.

```sh
lab=experiments/uring-bpf/perf
out=$(mktemp -d)
unzip -q "$lab/cores/results/measurements.zip" -d "$out/raw"
python3 -B "$lab/cores/replay.py" "$out/results" "$out/raw/"*
python3 -B "$lab/cores/report.py" "$out/results"
```

## Repeat on the original KVM setup

Use the [parent prerequisites](../README.md#reproduce-the-measurements) and the kernel package path in [kvm.py](../kvm.py). The launcher needs the original CPU layout and access to /dev/kvm. These commands expect **fresh run directories** under the build tree. Run the shell commands with Bash. The scripts build overlays from temporary source copies. They leave the regular server and LSM reader untouched.

```sh
lab=experiments/uring-bpf/perf
work=target/bpf-lab/perf
testdir="$lab/cores"
"$lab/build.sh"
"$testdir/build.sh"
"$testdir/work-build.sh"
for n in 1 2 4 6 8; do "$testdir/steps.sh" "$n"; done

python3 -B "$testdir/run.py" lookup-cost-1 --steps 1 --scopes cpu task off --widths 1 16
python3 -B "$testdir/run.py" lookup-probes-1 --steps 1 --scopes task --widths 16 --probes
python3 -B "$testdir/run.py" lookup-probes8-1 --steps 8 --scopes task --widths 16 --probes
for n in 2 4 6; do
    python3 -B "$testdir/run.py" "lookup-step$n-1" --steps "$n" --scopes task --widths 16
done
python3 -B "$testdir/run.py" lookup-step8-1 --steps 8 --scopes task off --widths 16
for n in 1 4; do
    python3 -B "$testdir/run.py" "lookup-width$n-1" --steps "$n" --scopes task off --widths 1 2 4 8 16
done

python3 -B "$lab/kvm.py" saturation saturation-1 --previous --ms 1200 --reps 4
python3 -B "$lab/kvm.py" scale scale-1 --previous --ms 1300 --reps 4 --executables "$work/cores/scale"
python3 -B "$lab/kvm.py" pmu pmu-1 --previous --ms 1400 --reps 6
python3 -B "$lab/kvm.py" pmucpu pmucpu-1 --previous --ms 1100 --reps 4

out=$(mktemp -d)
python3 -B "$testdir/replay.py" --archive "$out" \
    "$work"/{saturation,scale,pmu,pmucpu,lookup-cost,lookup-probes,lookup-probes8}-1 \
    "$work"/lookup-step{2,4,6,8}-1 "$work"/lookup-width{1,4}-1
python3 -B "$testdir/report.py" "$out"
```

The default eBPF build now unrolls the page search. These reproduction commands select the previous loop explicitly. [previous.patch](previous.patch) restores it only in a separate build directory. The original endpoint and comparison runs predate the change to allow widths 2, 4 and 8. The width runs remeasure the endpoints with the updated guest binary. Each archive's metadata identifies the exact binaries and JIT inputs. Use the paired controls from the same VM for comparisons across step sizes.
