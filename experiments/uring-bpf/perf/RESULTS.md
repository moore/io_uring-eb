# KVM TCP lookup results before unrolling

The [new KVM comparison](unrolled/README.md) measures the unrolled eBPF search,
the previous grouped search and the Rust worker in the same guest.

[Interactive charts](results/index.html) · [Trial results](results/trials.csv) · [Summary](results/summary.csv) · [Raw observations](results/measurements.zip) · [Method and replay](README.md)

**Keep the Rust query worker as the default.** It completed more verified
GETs within 2 ms in 46 of 48
matched trials against each initial eBPF implementation. The median paired throughput difference was −20.6%
for the two-slot program and −16.9% for the 16-slot version.

The eBPF implementation really ran in the kernel. The worker attached
a JIT-compiled `io_uring` struct-ops program inside Ubuntu
`7.3.0-27-generic` on KVM. The same Rust logic chose index pages and
candidate records on both paths. In the eBPF path, each lookup group
returned offsets and lengths to the user thread. The existing file
ring fetched values and the normal writers returned replies over TCP.

## Main sweep

Each cell is **on-time GETs/s / answer p99 in µs**. Both numbers are medians
of six trials. The two-slot program records a detailed trace. The wider
variant uses counters and caps each group at 16 ready lookups. Both submit
an individual read each time the search needs another page or key.

| Tables | Connections | Rust | eBPF up to 2 | eBPF up to 16 |
| ---: | ---: | ---: | ---: | ---: |
| 1 | 8 | 210,964 / 650 | 169,703 / 897 | 178,447 / 823 |
| 1 | 128 | 190,523 / 606 | 165,165 / 654 | 170,348 / 636 |
| 1 | 1,024 | 199,716 / 2,021 | 155,112 / 2,102 | 164,033 / 2,080 |
| 1 | 4,000 | 198,486 / 1,965 | 161,102 / 2,004 | 168,515 / 2,002 |
| 8 | 8 | 113,596 / 1,026 | 87,662 / 1,039 | 92,327 / 1,154 |
| 8 | 128 | 112,034 / 1,349 | 88,830 / 791 | 91,213 / 888 |
| 8 | 1,024 | 105,164 / 2,290 | 81,809 / 2,178 | 84,330 / 2,256 |
| 8 | 4,000 | 108,194 / 2,292 | 85,538 / 2,165 | 89,126 / 2,196 |

The primary sweep used 4,096 keys, 4 KiB values, 5% requested misses,
a 700,000 GET/s aggregate ceiling, a 2 ms submission deadline and a 700 µs
admission target. For each workload the six seeds covered all six orderings
of the three paths. Each process ran a 1.2 s warm-up and a 1.2 s measurement.
We count both timely hits and timely misses. The p99 includes late verified
answers and excludes silent refusals. Every comparison uses the same
connection count, client placement and seed within a pair. Backpressure
changes the actual number sent, so the workloads are not identical traces.

Across both phases of 144 runs, the server received 48,554,292 GETs.
Clients verified all 46,955,522 admitted replies, including 29,388,012
from eBPF. The remainder reconciled to the server's refusal counters.
No framing errors, cancellations or I/O errors were observed.

## Why fewer entries did not guarantee more throughput

The query CPU was effectively full. At 128 connections with one table,
Rust already submitted work for multiple GETs together. It averaged only
0.22 file-ring entries per completed GET despite reading about 4.17 pages,
0.95 candidate records and 0.95 values. The 16-slot program averaged
10.84 searches per search-ring entry and 0.16 file-ring entries per completed GET
including payloads. Both still read the same amount of data.

| Tables at 128 connections | Search | File entries per GET | User µs per reply | Kernel µs per reply | Total query CPU µs per reply |
| ---: | --- | ---: | ---: | ---: | ---: |
| 1 | Rust | 0.22 | 0.71 | 4.50 | 5.25 |
| 1 | eBPF up to 16 | 0.16 | 0.23 | 5.64 | 5.86 |
| 8 | Rust | 0.25 | 1.21 | 7.81 | 8.92 |
| 8 | eBPF up to 16 | 0.16 | 0.27 | 10.68 | 10.94 |

User and kernel figures are estimates from guest thread ticks and the
verified response rate. Total CPU uses the scheduler's nanosecond runtime.
The measures include polling and are independently rounded medians.
They locate the extra cost in kernel execution. They cannot distinguish
time in the JIT-compiled program, completion handling or file I/O.

At 4,000 connections and one table, answer p99 for the 16-slot version
was 2,002 µs including client pacing. Measured from the first write it was
702 µs. Roughly 5.62% of sends went unanswered and 0.96% arrived late.
The corresponding Rust figures were 1,965 µs, 645 µs, 5.36% and 0.70%.
The two percentiles can correspond to different requests.

## What changed when the kernel submitted groups of reads

In the first two eBPF versions, one kernel entry could complete many
lookups, but each dependent read still called
`bpf_io_uring_submit_sqes(ctx, 1)`. The grouped variant accumulates the
next read from each ready search and submits them together before waiting.
It uses the same 16 slots and per-lookup counters as the individual
submission variant.

We ran a separate 124-trial follow-up. Each cell shows the median **on-time
GETs/s / answer p99 in µs** of four runs. All three paths were retested
together with a 1 s warm-up and a 1 s measurement. Keep these comparisons
within this follow-up. It used a new build with helper-call counters.

| Tables | Connections | Rust | eBPF individual | eBPF grouped |
| ---: | ---: | ---: | ---: | ---: |
| 1 | 8 | 214,804 / 637 | 182,794 / 827 | 198,790 / 693 |
| 1 | 128 | 191,654 / 496 | 170,617 / 543 | 180,344 / 575 |
| 1 | 4,000 | 200,513 / 1,972 | 173,832 / 1,997 | 185,260 / 1,985 |
| 8 | 128 | 111,962 / 1,269 | 93,119 / 912 | 97,600 / 904 |
| 8 | 4,000 | 107,442 / 2,326 | 89,112 / 2,177 | 97,470 / 2,176 |

Grouping improved throughput in **19 of 20** mixed high-load pairs,
with a median paired gain of 8.25%. The grouped path still trailed Rust
in every pair, by 8.24% at the median. At 128 connections and one table,
grouping cut helper calls from 5.12 to 0.63 per GET. The estimated query
CPU fell from 5.86 to 5.54 µs per answer. Rust used 5.21 µs. Batching
internal submissions recovers some of the cost of kernel execution.

### Equal offered rate and no-payload controls

| 128 connections | Rust | eBPF individual | eBPF grouped |
| --- | ---: | ---: | ---: |
| 1 table, 50k/s ceiling | 50,000 / 51 | 50,000 / 57 | 50,000 / 59 |
| 8 tables, 50k/s ceiling | 50,000 / 135 | 50,000 / 95 | 50,000 / 92 |
| 1 table, all misses | 285,818 / 570 | 235,610 / 537 | 265,522 / 519 |
| 8 tables, all misses | 87,975 / 828 | 78,688 / 769 | 87,520 / 705 |

The light-load results show a reason to keep experimenting. With eight
tables, the grouped program reduced answer p99 from 135 to 92 µs at the
same median 50k/s. With just one table, Rust was faster. Removing value
transfers by requesting only misses made the eight-table versions nearly
even in throughput. That particular miss always searches beyond the last
key and performs exactly 16 page reads. It is a narrower workload than
a random mix of hits and misses.

### Same-guest baselines

| Connections | Path | On-time GETs/s | Answer p99 µs | Wire p99 µs | Unanswered | Late |
| ---: | --- | ---: | ---: | ---: | ---: | ---: |
| 128 | Grouped eBPF, one table | 180,344 | 575 | 497 | 0.26% | 0.10% |
| 128 | Rust, one table | 191,654 | 496 | 484 | 0.17% | 0.08% |
| 128 | Redis 8.0.5 | 531,180 | 451 | 451 | 0% | <0.01% |
| 128 | Resident hash index | 539,350 | 312 | 312 | 0.01% | <0.01% |
| 4,000 | Grouped eBPF, one table | 185,260 | 1,985 | 699 | 5.42% | 0.86% |
| 4,000 | Rust, one table | 200,513 | 1,972 | 646 | 5.40% | 0.74% |
| 4,000 | Redis 8.0.5 | 319,101 | 3,531 | 3,437 | 0% | 4.23% |
| 4,000 | Resident hash index | 396,660 | 1,208 | 1,174 | 0.53% | 0.50% |

Redis ran with a main thread and four I/O threads, persistence disabled
and identical binary keys and payloads. Its generator used RESP framing
and ordered reply matching. The hash path shared the TCP server, admission
policy and value reads with the sorted readers. Both references skip the
repeated LSM page reads. Their throughput shows that this server and
generator can deliver more than the LSM runs achieved.

The medians hide variation. At 4,000 connections the grouped one-table
runs ranged from 184,721 to 186,181 on-time GETs/s, Rust from 197,248
to 204,291, Redis from 308,064 to 333,256 and hash from 348,090 to 411,142.
Redis answered every send. The LSM servers silently refused some GETs.
Compare both rates and unanswered fractions before interpreting latency.

## Why the guest filesystem mattered

An early smoke test with the snapshot on the initramfs root gave much
lower rates. In [eight separate diagnostic runs](results/filesystem-check.zip)
the guest counted `io_uring_queue_async_work` events by opcode. On tmpfs
all 1,249,699 file reads appeared as queued asynchronous work. On warm
ext4 none of 4,252,864 reads did. No trace events were dropped. The
worker handoff changed the cost of each dependent read dramatically.
These traced runs are excluded from both throughput suites.

## Scope and next step

All 268 timed trials passed accounting checks, with 91,552,479 sends and
89,174,563 verified answers across both phases and all backends. The
original fixture also passed 1,170 correctness cases on the benchmark
kernel. The host stayed on Linux 7.0.0-56-generic. QEMU ran as UID 1000.
Guest processes had privileges to attach the programs.

This is a hot-cache TCP loopback result on one Ryzen 9 5900HX. No guest
storage reads were charged to the server during CPU sampling. It does
not measure physical disk latency or throughput over a real NIC. The
experimental worker also waits for the whole search group to finish,
which can delay other GETs behind a cold page.

For the next experiment I would keep grouped submissions, vary the number
of ready completions consumed per BPF callback and hold the index layout
and payload path fixed. That isolates callback overhead from submission
overhead. A separate slow-read test should exercise releasing completed
lookups early before using the design on cold storage.
