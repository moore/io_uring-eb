# Rust and eBPF search through io_uring

[Offline comparison](results/index.html) · [Medians](results/summary.csv) · [Paired differences](results/paired.csv) · [Raw trials](results/measurements.zip) · [Verification](results/verification.txt)

**With a single lookup, the tuned eBPF search took 31% less time than Rust on one table and 37% less on eight.** At 16 independent lookups per batch the one-table paths were effectively tied. The eight-table search retained a smaller advantage. These are page-cache results from KVM. The search ends at a verified payload location or a miss.

## Run a quick comparison

From the project root with the [guest prerequisites](#machine-and-replay) in place, run

```bash
lab=experiments/uring-bpf/perf/search
"$lab/build.sh"
python3 -B "$lab/run.py"
```

The default command compares userspace Rust and tuned eBPF with the snapshot file registered. It covers one and eight tables, widths 1 and 16, and two repetitions of 8,192 lookups. Supply a run name or let the launcher choose a timestamp. Each run prints a comparison and saves the plan, metadata, raw observations and CSVs in `target/bpf-lab/perf/search/<name>`. Use `--verbose` for individual trials.

For a quick edit and test cycle on just one case, or a sweep with the ring descriptor registered too, use

```bash
python3 -B "$lab/run.py" --tables 8 --widths 4 --scopes off
python3 -B "$lab/run.py" --paths rust-file-ring tuned-file-ring \
    --widths 1 2 4 8 16 --reps 6 --count 40960
```

The [Rust driver](native.rs) and [eBPF driver](bpf.c) run in the same [guest executable](main.rs). They alternate over the same snapshots and precomputed keys. Neither uses the server. There is no TCP traffic, client generator, admission queue, worker handoff or payload read. The timer includes filling the batch, driving io_uring, processing the completions and writing the resulting offsets. It excludes setup, registration, key generation, warming the file and checking the answers.

## What a batch means

Width is the number of independent keys started together. Each key can have only one read outstanding. A batch ends when all its keys finish. Both drivers submit a read for every unfinished key and consume the resulting completions before submitting the next dependent reads. This is a controlled width, independent of the number of TCP connections a server might accept.

In the eight-table case, a lookup averaged **9.39 index-page reads and 0.95 key reads**. Both drivers did the same I/O. A batch of 16 therefore needed about 165 reads in 23 submission groups on average.

* **Userspace Rust** entered the kernel once per submission group. Its average cost fell from 10.34 entries per lookup at width 1 to 1.46 at width 16.
* **eBPF** drove those groups from inside one `io_uring_enter` per batch. That is one entry per lookup at width 1 and 0.0625 at width 16. Inside the syscall the kernel may invoke the program's callback more than once.

This explains why Rust catches up as width grows. It spreads the cost of entering the kernel over more reads. The tuned eBPF code still retires more instructions at large widths.

## Time per lookup

These comparisons register both the snapshot and the ring descriptor on each side. The control uses the earlier unrolled search, byte loads, full cursor saves and one start or completion per callback inside the same harness. It shares the new harness's 64-byte buffer alignment and ring checks. All three use 4,096 numeric binary keys and about 5% misses.

Numbers are median microseconds per lookup with hardware counters disabled. Changes are medians of six paired differences by seed. Negative means lower cost. Width 1 measures one complete search. Wider batches report elapsed time divided by the number of keys, which gives amortized cost. This experiment does not measure individual client latency.

| Tables | Width | Rust | eBPF control | Tuned eBPF | Tuned vs Rust | Tuned vs control |
|---:|---:|---:|---:|---:|---:|---:|
| 1 | 1 | 5.119 | 4.022 | 3.539 | −30.9% | −11.9% |
| 1 | 2 | 4.026 | 3.655 | 3.123 | −22.4% | −14.5% |
| 1 | 4 | 3.378 | 3.468 | 2.972 | −12.2% | −14.4% |
| 1 | 8 | 2.958 | 3.310 | 2.830 | −4.5% | −14.6% |
| 1 | 16 | 2.759 | 3.220 | 2.745 | −0.5% | −14.8% |
| 8 | 1 | 10.580 | 7.822 | 6.707 | −36.6% | −14.2% |
| 8 | 2 | 8.865 | 7.435 | 6.358 | −28.3% | −14.6% |
| 8 | 4 | 7.647 | 7.212 | 6.143 | −19.9% | −14.8% |
| 8 | 8 | 6.672 | 6.963 | 5.977 | −10.5% | −14.1% |
| 8 | 16 | 6.004 | 6.783 | 5.773 | −4.0% | −14.8% |

**A second boot confirmed the shape of the result.** With 65,536 lookups per trial and eight repeats, eBPF saved 31.9% and 36.7% at width one for one and eight tables. At width 16 the one-table change rounded to 0.0%, with individual differences from −1.1% to +0.8%. The eight-table saving was 5.0%, ranging from 4.2% to 6.3%. Across the main and repeat sweeps it took less time in all 14 eight-table pairs at that width.

The all-miss sweep placed the query above every key. Each lookup needed five pages on one table or sixteen across eight tables. At width one the paired savings were 32.0% and 41.3% respectively. At width 16 they were 0.0% and 1.8%. This does not measure arbitrary gaps or tombstones.

## CPU work

Medians per lookup from the separate counter runs with both descriptors registered follow. Each cell lists Rust first, then tuned eBPF.

| Tables | Width | Cycles | Retired instructions | Demand L2 misses |
|---:|---:|---:|---:|---:|
| 1 | 1 | 22,798 / 15,643 | 16,547 / 16,446 | 19.3 / 14.0 |
| 1 | 16 | 12,267 / 12,118 | 13,088 / 14,963 | 18.8 / 17.5 |
| 8 | 1 | 46,894 / 29,702 | 34,319 / 33,735 | 32.0 / 36.1 |
| 8 | 16 | 26,724 / 25,634 | 27,924 / 31,645 | 32.8 / 37.8 |

At eight tables and width 16, tuned eBPF retired about 13% more instructions but used about 4% fewer cycles. Its overall instructions per cycle were 1.24 versus 1.04 for Rust. The counters cover the whole lookup, including io_uring and kernel entry and exit. They cannot isolate code generation alone. The L2 counts do not consistently favor either driver.

## What changed inside the eBPF program

The [ring callback](../../loop.bpf.c) handles up to 16 start or completion events per invocation. It submits all ready dependent reads together. If the kernel has already completed the reads, the program can consume them immediately with its remaining steps. An empty completion queue yields control to the kernel. There is no delay to collect a larger batch.

The [reader](../../../../lsm-reader/src/format.rs) sees each 4 KiB index page as aligned 64-bit words on the BPF target. It reads big-endian prefixes and offsets directly. Native callers can still supply an unaligned byte slice. The reader validates a candidate's stored key and prefix before comparing. If either key fits in eight bytes, the padded prefix and key length determine the order. Longer colliding keys still require a full comparison.

The [cursor](../../../../lsm-reader/src/checkpoint.rs) stores only the fields needed for the pending read. A new table header replaces the old table metadata. A new page restarts the search at the first slot. Only a candidate read needs the position within the retained page.

The following controls isolate the changes. All use ordinary descriptors and read buffers. Values are median nanoseconds per lookup across eight repetitions. The two width columns for each layout use the same keys.

| Driver | Change from control | 1 table × 1 | 1 table × 16 | 8 tables × 1 | 8 tables × 16 |
|---|---|---:|---:|---:|---:|
| `base` | Earlier unrolled search | 4,344 | 3,465 | 8,428 | 7,213 |
| `words` | Aligned index loads | 4,198 | 3,386 | 8,188 | 6,964 |
| `drain` | Process a whole group of ready events before yielding | 4,287 | 3,088 | 8,470 | 6,628 |
| `grouped` | Aligned loads and grouped callbacks | 4,246 | 3,014 | 8,096 | 6,355 |
| `single` | All reader changes, one event per callback | 4,206 | 3,285 | 7,952 | 6,891 |
| `wave` | All reader changes and grouped callbacks, yield after submission | 4,165 | 2,984 | 7,970 | 6,229 |
| `tuned` | Also consume immediate completions, 16 events maximum | 3,814 | 2,972 | 7,159 | 6,182 |
| `limit32` | Raise the event limit to 32 | 3,775 | 2,939 | 7,139 | 6,177 |

On eight tables at width 16, grouping alone saved 8.0%. At width one, consuming immediate completions saved 10.4% compared with yielding after each submission. These effects overlap. Raising the limit to 32 changed paired time by less than 1% in every case while increasing verifier work from 356,302 to 621,027 instruction visits. We kept 16. The fixed-file JIT shrank from 13,640 to 9,224 bytes.

### How much work does an extra comparison add?

The probe sweep repeats one key at width 16 with file and ring registration. Keys 0, 127, 16, 4 and 1 exercise 1, 3, 6, 8 and 10 probes on the first page. All require exactly one index read and one 264-byte key read. The difference between the endpoints divided by nine estimates the extra instructions per probe, including branches and index decoding.

| Driver | 1 probe | 10 probes | Extra instructions per probe |
|---|---:|---:|---:|
| Rust | 4,955 | 5,314 | 40 |
| eBPF control | 7,009 | 8,216 | 134 |
| Tuned eBPF | 5,541 | 6,199 | 73 |

Rust remains faster on this two-read case. At ten probes it took 0.987 µs per lookup versus 1.012 µs for tuned eBPF. The larger advantage for eBPF on the mixed workload appears when the lookup needs more dependent reads.

## Which registrations help?

**Register the database file. Leave the page and key buffers ordinary for this workload.** With a normal ring descriptor, file registration alone reduced time per lookup by 4.0–7.7% for Rust and 5.8–8.0% for tuned eBPF. It helped in all 64 matched comparisons. Adding fixed buffers after registering the file raised the cost in all 64 pairs.

Median nanoseconds per lookup over eight repeats follow. The last column registers both the file and the buffers. This table keeps the ring descriptor ordinary throughout.

| Tables | Width | Driver | Neither | File | Buffers | Both |
|---:|---:|---|---:|---:|---:|---:|
| 1 | 1 | Rust | 5,605 | 5,369 | 5,654 | 5,635 |
| 1 | 1 | eBPF | 3,786 | 3,514 | 3,905 | 3,628 |
| 1 | 16 | Rust | 3,012 | 2,780 | 3,148 | 2,891 |
| 1 | 16 | eBPF | 3,005 | 2,736 | 3,116 | 2,837 |
| 8 | 1 | Rust | 11,418 | 10,942 | 11,524 | 11,170 |
| 8 | 1 | eBPF | 7,113 | 6,681 | 7,466 | 6,939 |
| 8 | 16 | Rust | 6,559 | 6,095 | 6,801 | 6,328 |
| 8 | 16 | eBPF | 6,156 | 5,704 | 6,470 | 5,965 |

The drivers use the same suffixes for registration choices.

| Suffix | What happens before measurement |
|---|---|
| None | Use ordinary file descriptors and read buffers. |
| `-file` | Register the open snapshot once and use `IOSQE_FIXED_FILE`. |
| `-buf` | Register one index and one candidate buffer per slot and use `IORING_OP_READ_FIXED`. |
| `-both` | Register the snapshot and buffers together. |
| `-file-ring` | Register the snapshot and the io_uring descriptor. Enter with `IORING_ENTER_REGISTERED_RING` and use ordinary buffers. |

The [eBPF ring](../../ring.h) always registers a shared memory region with `IORING_REGISTER_MEM_REGION`. This gives the program access to its request state and scratch space. Using fixed read buffers requires a separate `IORING_REGISTER_BUFFERS` call.

In the main sweep, adding ring descriptor registration to a fixed file saved Rust 3.0–4.9% at width one. The effect for eBPF was small and inconsistent. Rust enters the ring more often. Both [TCP server builds](../server/README.md) now register the snapshot and keep ordinary buffers and ring descriptors.

## How to reproduce and interpret the results

The six archived sweeps contain **2,276 trials and 90,341,376 verified lookups**, excluding warmup. A preliminary guest counted 2.3% more instructions than expected in the control loop. It exceeded the existing 1.5% tolerance, so the entire run was excluded and repeated in a fresh VM. The launcher now performs this check on the first result. All six archived guests passed.

The [plan generator](run.py) rotates drivers over the same seeds. With six or eight drivers each complete rotation balances their positions and every ordered pair of neighboring drivers. It reverses workload order on alternate repetitions. The three-driver probe sweep also reverses driver order in the second rotation.

* Each guest creates an immutable UKVLSM1 file on a private, RAM-backed ext4 loop device. It writes and syncs the file, reads it back and checks it. One table contains 4,096 keys. Eight tables contain 512 keys each, distributed round-robin. Each key is a big-endian eight-byte integer. The records reserve 4 KiB for each value.
* Each driver uses a single-issuer ring with deferred task work, 16 SQEs and 32 CQEs, a separate 64-byte-aligned page per lane and a separate 264-byte candidate buffer. A lookup reuses its page across prefix comparisons. The drivers reuse their rings and allocations. The guest owns those resources until shutdown.
* A trial warms 4,096 lookups before starting its timer. Every twentieth key in the mixed stream is 4,096, just above the maximum key. The all-miss sweep always uses this key. This controlled miss path is narrower than a production distribution of absent keys.
* Guest init checks every result against a separately generated offset array outside the timer. A hit must also have the expected value length. The [replay](results.py) independently regenerates the key stream, offset digest, page and key counts, submission groups and callback counts. Trials fail on extra storage reads, unexpected yields, extra entries, CPU migration, inactive or multiplexed counters, or changed binaries between sweeps.
* Time comes from separate trials with the PMU off. [Task counters](../cores/pmu.rs) include guest userspace and kernel work on the issuing thread. A counted loop and small and large pointer chases [check the counters](results/calibration.csv). L2 figures add the Zen 3 demand data and instruction misses. Cache layout can change these counts across boots. Each timing is one whole trial, with no per-key clock reads.
* Every eBPF driver requires a nonzero JIT size. A separate [fixture](../../guest.c) checks binary keys, equal prefixes, deletes, malformed data and result bytes outside the timing experiment. It repeats the 1,170 cases across 141 groups with widths 1 through 16. The grouped trace build matched all 12,656 reads. With a page deliberately withheld from one lookup it returned 32 other answers, then resumed the held lookup. Short reads, EOF, bad descriptors and recovery passed. The [host bounds test](../cores/unroll/bounds.rs) checks all page occupancies and insertion gaps with identical prefixes, plus 65,536 pairs of zero-padded binary keys.

### Machine and replay

The measured setup used an AMD Ryzen 9 5900HX, an x86-64 Linux 7.3.0-27-generic host and guest, QEMU 10.2.1 and KVM. The guest saw 16 vCPUs pinned one-to-one to host logical CPUs. Both drivers ran on guest CPU 2. The VM had no network device, host mount or attached host disk. Only the guest loads eBPF. The [launcher](../kvm.py) uses a private management socket on the host for pinning and a serial channel for results.

For a new run, prepare the [fixture cache](../../README.md#run-it) under `target/bpf-lab` and a [compatible guest kernel and CPU layout](../README.md#reproduce-the-measurements). The standalone build uses Cargo's offline cache. On a fresh machine fetch its locked dependencies once with `cargo fetch --locked --manifest-path experiments/uring-bpf/perf/search/Cargo.toml`. The launcher needs access to `/dev/kvm` and the existing sibling layout check. The PMU control checks for this AMD model. Use `--scopes off` for timing without those events. Set `UKV_KVM_KERNEL` to point both the launcher and verifier at another compatible guest image.

```bash
lab=experiments/uring-bpf/perf/search
python3 -B "$lab/test_search.py"
"$lab/build.sh" --all --check-kvm
python3 -B "$lab/run.py" --paths rust tuned rust-file tuned-file rust-buf tuned-buf rust-both tuned-both
```

Run `"$lab/sweep.sh"` for all six sweeps and the offline report. It builds and checks the programs first. The controls under [control.sh](control.sh) restore earlier reader code only in a private build tree. The regular build needs no patches. To repeat the host bounds tests and the separate server-compatible object checks, run `experiments/uring-bpf/perf/build.sh --objects-only` followed by `experiments/uring-bpf/perf/cores/unroll/build.sh --check-kvm`.

To replay the [archived measurements](results/measurements.zip) with Python 3.11 or newer, use

```bash
lab=experiments/uring-bpf/perf/search
out=$(mktemp -d)
unzip -q "$lab/results/measurements.zip" -d "$out/raw"
python3 -B "$lab/results.py" "$out/report" "$out/raw"/bench-{main,register,parts,probes,misses,repeat}
python3 -B "$lab/charts.py" "$out/report"
```

This replay runs without KVM, the toolchain or a local server. It produces [per-trial data](results/trials.csv), [summary statistics](results/summary.csv), [paired changes](results/paired.csv) and a self-contained [HTML comparison](results/index.html).
