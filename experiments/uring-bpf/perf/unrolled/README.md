# Unrolling the eBPF page search in KVM

The [later search-only experiment](../search/README.md) isolates the reader and
ring, including callback grouping and file registration. The TCP results here
predate those optimizations.

[Interactive charts](results/index.html) · [Trace GET 4](../cores/walkthrough.html) · [TCP medians](results/summary.csv) · [Paired changes](results/paired.csv) · [Per-lookup CPU](results/lookup/summary.csv) · [Verification](results/verification.txt) · [Replay](#reproduce)

**Keep the unrolled search.** With a 700,000 GET/s ceiling, it delivered more verified replies within 2 ms than the previous grouped eBPF implementation in 45 of 48 matched pairs. The median gain was **3.9% for one table** and **8.3% for eight tables**. The median throughput deficit against Rust narrowed from 6.8% to **3.0%** for one table and from 10.8% to **4.0%** for eight. The unrolled code beat Rust in 10 of 48 pairs.

## End-to-end throughput and latency

Each cell gives **on-time GET/s** followed by **answer p99 in microseconds** for all accepted requests, including late replies. Absolute numbers are medians of six trials. Changes compare rates within each seed before taking the median. At each table depth, all six seeds favored unrolling when summarized across the four connection counts.

| Tables | TCP connections | Rust | Previous eBPF | Unrolled eBPF | vs previous | vs Rust |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 8 | 214,685 / 624 | 198,388 / 724 | 206,513 / 705 | +4.2% | −3.5% |
| 1 | 128 | 188,024 / 558 | 186,953 / 547 | 193,797 / 527 | +5.6% | +3.1% |
| 1 | 1,024 | 199,780 / 2,023 | 185,786 / 2,079 | 193,523 / 2,074 | +3.9% | −2.8% |
| 1 | 4,000 | 203,364 / 1,975 | 186,394 / 2,003 | 192,522 / 1,975 | +3.1% | −5.6% |
| 8 | 8 | 115,301 / 973 | 99,983 / 1,247 | 108,263 / 1,146 | +8.5% | −6.6% |
| 8 | 128 | 110,082 / 1,258 | 98,208 / 867 | 107,101 / 639 | +7.6% | −1.3% |
| 8 | 1,024 | 106,293 / 2,299 | 95,078 / 2,280 | 103,783 / 2,240 | +8.5% | −3.3% |
| 8 | 4,000 | 109,471 / 2,295 | 96,742 / 2,164 | 104,537 / 2,169 | +8.3% | −3.5% |

**The gain is clearest in throughput.** With eight tables and 4,000 connections the unrolled code delivered about 7,800 more on-time GET/s than the old code. Answer p99 was effectively flat at 2.169 ms versus 2.164 ms. Client pacing contributed to the tail. The new version's wire p99 was 1.046 ms, 26.6% of sends experienced pacing, 1.96% were late and 6.04% had no reply. The previous version left 6.24% unanswered and Rust left 5.27%. A faster search alone did not bring answer p99 under the deadline at high concurrency.

**The query thread used less CPU per answer.** In that same case the estimate fell from 10.10 to 9.36 µs, with Rust at 8.91 µs. The two eBPF programs saw similar average batch sizes (10.74 and 10.61 GETs) and the same average page count rounded to 9.37. On the eight-table workload across all four connection counts, each variant used about 99–100% of the query CPU. For unrolled eBPF the receiver used a median 69% of a CPU and each writer used about 21–23%. The six client generators together occupied about six logical CPUs. Polling contributes to CPU time, so the separate fixed-work test below is the better measure of search cost.

At 128 connections the eight-table answer p99 went from 867 to 639 µs. The new eBPF and Rust versions each won three of six throughput comparisons there. The one-table result at 128 connections is also mixed, with four of six in favor of the new code over Rust. These are short runs. See the [six changes per case](results/index.html) before drawing conclusions from small rate differences.

### Low load and misses

All controls used 128 connections. The same **on-time GET/s / answer p99 in µs** convention applies.

| Ceiling and workload | Tables | Rust | Previous eBPF | Unrolled eBPF | vs previous |
| --- | ---: | ---: | ---: | ---: | ---: |
| 50k/s, mixed | 1 | 50,000 / 59 | 50,000 / 65 | 50,000 / 64 | 0.0% |
| 50k/s, mixed | 8 | 49,991 / 115 | 50,000 / 101 | 50,000 / 93 | 0.0% |
| 700k/s, all misses | 1 | 271,305 / 542 | 266,077 / 557 | 268,204 / 521 | +0.8% |
| 700k/s, all misses | 8 | 87,981 / 822 | 85,355 / 726 | 88,430 / 712 | +3.1% |

At 50k/s all three paths were close to the offered rate. The [generator](../../../../src/client.rs#L180-L190) always uses key 4,096 for a miss. It sorts after every record, so each of the 5 or 16 page visits finishes at an edge. That leaves less work for unrolling to remove. Missing keys between existing keys, binary prefix collisions and cold reads could behave differently.

## Why throughput improved

The [fixed-work experiment](../cores/METHOD.md) reproduced the same key sequences, pages, candidate reads and submission groups for all three paths. It checked the same BPF object hashes as the TCP runs. Each trial executed 4,096 warm-up lookups, then 40,960 measured lookups on CPU 2. Across 450 trials the guest verified **18,432,000 measured lookups**. Work ends at a value offset or miss and excludes reading the value, network handling and pacing.

### Keeping the reads fixed

These keys all require a single index page and a single candidate read. The batch size is 16. Each cell shows retired machine instructions per lookup.

| Prefix comparisons | Key | Rust | Previous eBPF | Unrolled eBPF |
| ---: | ---: | ---: | ---: | ---: |
| 1 | 0 | 6,153 | 7,396 | 7,348 |
| 3 | 127 | 6,246 | 8,449 | 7,625 |
| 6 | 16 | 6,360 | 10,037 | 8,023 |
| 8 | 4 | 6,436 | 11,095 | 8,288 |
| 10 | 1 | 6,513 | 12,150 | 8,555 |

The increase from one comparison to ten, divided by nine, gives **528 instructions per extra comparison in the old eBPF path, 134 unrolled and 40 in Rust**. This is an estimate for these keys, including the surrounding search logic. Unrolling removed about three quarters of the extra work per comparison. A single comparison barely benefited, while ten took 29.6% fewer instructions. That pattern points to the repeated cursor handling as the source of the savings.

### When does eBPF use fewer cycles?

These are median cycles per lookup for the mixed workload. The last three columns are paired changes. Negative percentages favor the unrolled code. The final column uses elapsed time from a separate repetition with counters disabled.

| Tables | Batch | Rust | Previous eBPF | Unrolled eBPF | Cycles vs previous | Cycles vs Rust | Time vs Rust, counters off |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 1 | 28,831 | 20,781 | 19,978 | −3.8% | −30.7% | −30.1% |
| 1 | 2 | 21,981 | 18,893 | 18,081 | −3.9% | −17.4% | −17.4% |
| 1 | 4 | 18,125 | 17,711 | 17,049 | −3.5% | −5.8% | −6.3% |
| 1 | 8 | 15,814 | 16,822 | 16,087 | −4.2% | +2.0% | +2.1% |
| 1 | 16 | 14,604 | 16,403 | 15,601 | −4.9% | +6.7% | +7.6% |
| 8 | 1 | 58,056 | 42,109 | 39,115 | −6.6% | −32.2% | −31.8% |
| 8 | 2 | 48,020 | 39,610 | 36,461 | −8.2% | −24.1% | −23.7% |
| 8 | 4 | 40,434 | 38,226 | 34,934 | −8.7% | −13.9% | −13.6% |
| 8 | 8 | 35,221 | 37,132 | 33,631 | −9.2% | −4.5% | −4.3% |
| 8 | 16 | 31,444 | 36,264 | 32,531 | −10.1% | +3.8% | +4.1% |

**On eight tables, unrolling moved the crossover.** At batch eight, the old program used more cycles than Rust and the new one used fewer. At batch 16, Rust was still cheaper. The timings with hardware counters disabled show the same pattern. Both programs get cheaper as the batch grows. Rust shares more of the cost of entering the kernel across lookups, while the eBPF path already drives a whole group in one entry. The TCP worker also has payload reads and variable batch sizes. The isolated result does not imply that lowering the server's batch limit would improve throughput.

At eight tables and batch 16, the unrolled code went from 57,676 to 41,586 instructions per lookup (−27.9%) but still retired 25.1% more than Rust (33,240). Estimated L2 misses went from 38.2 to 36.5, with Rust at 32.5. The [counters](results/lookup/trials.csv) include user and kernel execution. L2 counts combine instruction and data requests and do not measure stall time. Each event ran for the full interval. Both [calibration checks](results/lookup/controls.csv) counted the ten-million-instruction loop within 0.3%.

### Correctness and startup cost

The [guest verification log](results/verification.txt) records the same object hashes used for the TCP comparison. The grouped program passed 1,170 cases including binary keys, prefix collisions, tombstones and malformed records, plus a full group of 16. A traced build matched all 12,656 planned reads and passed the error, overlap and yield checks. On the host, the [exhaustive test](../cores/unroll/bounds.rs) covered every hit and insertion gap at every possible occupancy on both page types. Both paths passed 131,072 cases each with identical eight-byte prefixes.

The grouped JIT grew from 6,702 to 13,613 bytes. The verifier processed 590,777 instructions in the new build under a 1,000,000 limit. Its single measured verification took 0.77 s in the correctness guest. These are one-time load costs. They are excluded from the throughput and CPU measurements. The [earlier prototype](../cores/unroll/README.md) had a different JIT size and verifier count. This version also removes the unused `COMPARE` action from the state machine.

## What changed

The [shared Rust search](../../../../lsm-reader/src/lib.rs#L102-L194) checks two page edges and at most eight interior slots on a 4 KiB page. The BPF build expands those decisions inline. The userspace build uses a bounded loop. Both stop early for a read or a final result. A matching eight-byte prefix can still require a full-key read, including on a prefix collision.

Previously, each prefix comparison could return to the ring callback, save the cursor and immediately restore it for another comparison. The [Rust routine](../../search.rs#L55-L82) now saves a cursor only across I/O. The [callback](../../loop.bpf.c#L98-L105) invokes it once when starting a search or processing a successful read. For [GET 4](../cores/walkthrough.html) on the one-table file this removes seven save/restore pairs. It still reads the same index page and candidate key. The server reads the 4 KiB value separately on a hit.

The original and unrolled eBPF objects share a grouped ring, with up to 16 independent GETs per entry. The query worker takes whatever is ready. It does not delay requests to fill a group. The ordinary TCP server continues to use its Rust worker. The eBPF adapter remains a [guest experiment](../README.md).

## How to read the numbers

* **TCP runs.** The two suites each booted a fresh KVM guest with the same kernel, server executable and BPF objects. Each configuration ran with six seeds, one in each possible order of the three backends. A fresh server warmed up for 1.2 seconds and measured for 1.2 seconds per trial. We disabled performance counters for TCP.
* **Load.** Each connection has its own send window, pacing and persistent socket. The rate is an aggregate ceiling. Backpressure means the clients can send less. A seed specifies the workload, but different execution rates can lead to different numbers of sends. Each snapshot has 4,096 records total, either in one table or eight linked tables of 512. Numeric hits return 4 KiB values. The mixed workload targets 5% misses.
* **Placement.** This Ryzen 9 5900HX has eight cores with two hardware threads each. KVM pinned each of its 16 vCPUs to the corresponding host logical CPU. The receiver ran on CPU 0, the query worker on 2, writers on 4, 6 and 8, and generators on 10 through 15.
* **Cache.** Ubuntu Linux 7.3.0-27-generic ran on host and guest. The 4 GiB guest used ext4 on a RAM-backed loop device. The server's storage read counter stayed flat during the sampled interval. The guest had no physical disk or network interface. These results describe warm reads and loopback TCP on one machine.
* **Latency.** Answer p99 includes client pacing and all verified replies, even after the deadline. Wire p99 starts at the first write. Requests that received no reply have no latency sample. Replay reconciles sends, admissions, completions and verified replies, and checks zero I/O errors. Query CPU per reply is estimated from the middle interval and includes polling. Page counts and group widths come from both phases.
* **Comparisons.** Each absolute number is a median of six trials. Rates count verified hits and misses within the 2 ms client deadline. Each percentage change is computed within a matching seed first, then summarized by its median. The headline for each table depth gives equal weight to the 24 pairs across four connection counts. The [individual changes](results/index.html) show the spread.

## Reproduce

Run from the project root with the [guest build cache, CPU layout and kernel](../README.md#reproduce-the-measurements) and the [functional fixtures](../../README.md#run-it). Use fresh KVM run names. The [previous search](../cores/previous.patch) is restored only in a temporary copy. The active source stays unrolled.

```bash
lab=experiments/uring-bpf/perf
runs=target/bpf-lab/perf
out=$(mktemp -d)
"$lab/build.sh" --unrolled
"$lab/cores/steps.sh" 1
"$lab/cores/unroll/build.sh" --check-kvm
python3 -B "$lab/kvm.py" unroll page-main --ms 1200 --reps 6
python3 -B "$lab/kvm.py" unroll-control page-control --ms 1200 --reps 6

"$lab/cores/work-build.sh"
python3 -B "$lab/cores/run.py" lookup-page-width --compare --scopes task off --widths 1 2 4 8 16 --reps 6 --count 40960
python3 -B "$lab/cores/run.py" lookup-page-probes --compare --scopes task --widths 16 --probes --reps 6 --count 40960
python3 -B "$lab/unrolled/replay.py" --archive "$out/report" \
    "$runs/page-main" "$runs/page-control" "$runs/lookup-page-width" "$runs/lookup-page-probes"
```

To replay the observations without KVM, use Python 3.11 or newer and unzip. The [measurements archive](results/measurements.zip) includes the plans, machine metadata, binary hashes and raw observations.

```bash
lab=experiments/uring-bpf/perf
out=$(mktemp -d)
unzip -q "$lab/unrolled/results/measurements.zip" -d "$out/raw"
python3 -B "$lab/unrolled/replay.py" "$out/report" \
    "$out/raw/page-main" "$out/raw/page-control" \
    "$out/raw/lookup-page-width" "$out/raw/lookup-page-probes"
```
