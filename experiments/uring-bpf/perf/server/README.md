# The two LSM servers and Redis over TCP

[Offline comparison](results/index.html) · [Medians](results/summary.csv) · [Matched changes](results/paired.csv) · [All trials](results/trials.csv) · [Earlier Redis runs](#how-does-this-compare-with-our-earlier-redis-runs) · [Verification](results/verification.txt) · [Reproduce](REPRODUCE.md) · [Build either server](../../../../docs/lsm.md#choose-the-lsm-reader)

**The integrated eBPF server handled more timely GETs than userspace Rust in 58 of 60 matched high-load runs with 8 to 4,000 connections. With the default client window of 16, Redis delivered more timely GETs than either LSM server at every tested connection count by median.** Rust won 11 of 12 pairs at one connection with that window. [With just one GET outstanding](#one-connection-can-mean-different-workloads), one-table eBPF edged out both Rust and Redis. The result depends on how many independent searches are available and how much work each search needs.

In the [longer comparison](#six-second-measurements) at 128 connections and one table, eBPF delivered **229,651 timely GETs/s** with **751 µs answer p99**. Rust delivered 199,557 at 647 µs and Redis delivered 430,317 at 808 µs. The resident hash control delivered 455,591 at 124 µs through our own admission, payload read and send path. The throughput ranking held across both durations. The p99 ranking changed.

The [recorded measurements](results/measurements.zip) cover **1,712 trials**, **445,474,834 verified answers** during measurement and **879,229,380** including warmup. They include the [concurrency sweep](#head-to-head), [before-and-after tests](#did-the-search-optimizations-carry-over-to-the-server), and [bottleneck tests](#what-fills-the-query-cpu).

**Query execution limited throughput with three writers.** Disabling idle polling left the query core full and the receiver at 44–61% of a CPU. A single writer became a constraint at 4,000 connections with one table. [See the stage tests](#what-fills-the-query-cpu) for the effects of polling, admission, writer count and contention on one physical core at a time.

## What changed in the server

Build the [Rust worker](../../../../src/server/worker/runs.rs) with `cargo build --release` or the [eBPF worker](../../../../src/server/worker/ebpf.rs) with `cargo build --release --features ebpf` after [preparing the lab tools](REPRODUCE.md#build-and-run-new-trials). Both builds register the snapshot file on each read ring. The eBPF build embeds the program, attaches it on the query thread and reports readiness only after a successful load. There is no runtime engine selection.

The executable sections of the embedded BPF program [match byte for byte](results/verification.txt) with the fixed-file program from the [search microbenchmark](../search/README.md). Both readers use the [same search logic](../../../../lsm-reader/src/lib.rs). Rust advances each traversal in userspace as file completions arrive. The eBPF build groups up to 16 **already admitted** GETs. One entry into a separate io_uring drives their index and candidate reads. The callback can process up to 16 ready events, submit several reads and consume immediate completions. It uses aligned index loads and saves only the necessary cursor state. The worker starts the value reads after the whole group returns. A cold read can delay other requests in that group.

In both builds each GET retains its own admission credit, ID, response and retirement. The client never combines requests from different connections. A directory still selects the resident hash index in either build.

## Head to head

The main comparison covered 648 trials. Each used a 1.2 s warmup and a 1.2 s measured phase. Altogether the clients verified **223,084,537 replies**, of which 113,222,443 belonged to measured phases. One KVM guest ran the server and clients on separate pinned cores over loopback. Each system used the same 4,096 binary keys and generated 4 KiB values with about 5% misses. The LSM files were hot in the page cache. Redis 8.0.5 kept the data in memory with persistence disabled. Each server had five dedicated logical CPUs on separate physical cores.

**Cells show timely GETs/s and answer p99 in µs.** These are medians of six trials at a 700,000 GET/s aggregate ceiling. Timely means a verified hit or miss within 2 ms of client submission. Answer p99 includes client pacing and late answers. The servers returned a verified answer for every admitted GET. Unanswered sends have no reply timestamp and are counted separately below.

| Connections | Rust, 1 table | eBPF, 1 table | Rust, 8 tables | eBPF, 8 tables | Redis | Hash |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 137,333 / 128 | 128,993 / 138 | 95,180 / 201 | 92,760 / 194 | 175,827 / 100 | 212,393 / 78 |
| 8 | 219,076 / 604 | 241,450 / 585 | 113,662 / 905 | 133,898 / 975 | 512,520 / 379 | 699,527 / 158 |
| 32 | 215,874 / 697 | 242,578 / 854 | 112,237 / 1,201 | 136,526 / 992 | 561,275 / 1,532 | 698,382 / 482 |
| 128 | 199,410 / 595 | 228,819 / 520 | 109,146 / 1,314 | 129,628 / 704 | 406,528 / 1,106 | 458,938 / 135 |
| 1,024 | 206,807 / 2,022 | 224,690 / 2,041 | 100,821 / 2,325 | 125,220 / 2,179 | 367,143 / 2,115 | 406,433 / 104 |
| 4,000 | 205,846 / 1,966 | 219,636 / 1,972 | 104,747 / 2,292 | 128,114 / 2,054 | 300,006 / 3,423 | 366,150 / 73 |

At 128 connections the median paired eBPF advantage over Rust was **14.7%** at one table and **18.4%** at eight. At 4,000 connections it was **6.1%** and **22.4%** respectively. All four changes were positive in every pair. These are paired changes by seed. Dividing the two independent medians can give a different percentage.

The largest eBPF median was **242,578/s at 32 connections** with one table. In that case answer p99 was higher than Rust's, 854 versus 697 µs. The eight-connection hash control was already within 0.1% of the ceiling, so that test gives only a lower bound on its capacity.

### Six-second measurements

We repeated the 128- and 4,000-connection cases with 6 s of warmup and 6 s of measurement at 700k/s. That gives the admission controller and client windows five times as long to adjust. Each row is a median of six further runs. The clients verified 209,554,230 answers in these 72 trials, including warmup. The two depths still represent 4,096 keys in total.

| Connections | Engine | Sent/s | Timely/s | Answer p99 µs | Wire p99 µs | Unanswered | Late |
| ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 128 | Rust 1 | 199,695 | 199,557 | 647 | 640 | 0.05% | 0.05% |
| 128 | eBPF 1 | 229,762 | 229,651 | 751 | 745 | 0.03% | 0.03% |
| 128 | Rust 8 | 114,855 | 114,628 | 1,464 | 1,446 | 0.15% | 0.11% |
| 128 | eBPF 8 | 131,058 | 130,770 | 867 | 856 | 0.13% | 0.08% |
| 128 | Redis | 430,667 | 430,317 | 808 | 806 | 0% | 0.11% |
| 128 | Hash | 455,593 | 455,591 | 124 | 124 | <0.01% | 0% |
| 4,000 | Rust 1 | 221,310 | 211,078 | 1,978 | 966 | 3.76% | 0.83% |
| 4,000 | eBPF 1 | 240,867 | 229,569 | 1,993 | 982 | 3.70% | 0.92% |
| 4,000 | Rust 8 | 119,866 | 113,206 | 2,285 | 1,545 | 3.34% | 2.15% |
| 4,000 | eBPF 8 | 136,626 | 129,607 | 2,107 | 1,154 | 3.80% | 1.47% |
| 4,000 | Redis | 323,780 | 317,232 | 2,739 | 2,735 | 0% | 2.02% |
| 4,000 | Hash | 363,346 | 363,346 | 65 | 65 | 0% | 0% |

eBPF beat Rust on timely throughput in **24 of 24** pairs. The median paired gains at 128 connections were **16.2%** with one table and **12.5%** with eight. At 4,000 connections the gains were **8.6% and 14.1%**. Redis beat both LSM configurations in every pair. It can answer from its in-memory dictionary. Our resident hash control also exceeded either LSM rate. That control still uses the same value reads, admission and writers as the sorted-table builds.

**Higher throughput did not guarantee lower tail latency.** At 128 connections with one table, eBPF had lower answer p99 than Rust in the short sweep (520 vs 595 µs) and higher p99 here (751 vs 647 µs). The eBPF admission limit at shutdown rose from a median 153 to about 250. At 4,000 connections and one table, its unanswered share fell from 4.62% to 3.70%, but wire p99 rose from 688 to 982 µs. These are independent boots. The differences show how much the exact numbers can vary with run length and conditions.

### Below saturation

| Connections | Ceiling/s | Rust, 1 table | eBPF, 1 table | Rust, 8 tables | eBPF, 8 tables | Redis |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 128 | 50,000 | 50,000 / 60 | 50,000 / 63 | 50,000 / 117 | 50,000 / 83 | 50,000 / 60 |
| 128 | 150,000 | 149,956 / 195 | 150,000 / 115 | 103,764 / 1,322 | 130,277 / 1,131 | 150,000 / 89 |
| 4,000 | 50,000 | 50,000 / 63 | 50,000 / 65 | 50,000 / 114 | 50,000 / 81 | 50,000 / 67 |
| 4,000 | 150,000 | 149,995 / 226 | 150,000 / 131 | 105,219 / 1,682 | 126,001 / 1,294 | 150,000 / 101 |

A low offered rate can hide capacity differences. At 50k/s both one-table readers kept up with similar p99. Eight tables widened the p99 gap. At 150k/s the one-table readers still kept up, while both eight-table readers reached a throughput limit. The [offline charts](results/index.html) show all connection counts at each rate.

### One connection can mean different workloads

An independent sweep changed the per-client window. Each client uses its own TCP stream and sends at most 16 GETs per write, even with a larger window. Each cell shows timely GETs/s and answer p99 in µs at the same 700k/s ceiling.

| Connections | Window | Rust, 1 table | eBPF, 1 table | Rust, 8 tables | eBPF, 8 tables | Redis | Hash |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 1 | 27,130 / 54 | 29,500 / 50 | 22,611 / 72 | 26,770 / 56 | 28,412 / 50 | 33,880 / 44 |
| 1 | 16 | 139,320 / 126 | 129,640 / 133 | 97,020 / 196 | 93,347 / 193 | 178,353 / 94 | 214,560 / 79 |
| 1 | 64 | 229,620 / 311 | 192,340 / 357 | 131,681 / 927 | 118,096 / 647 | 315,120 / 241 | 373,599 / 120 |
| 8 | 1 | 142,725 / 79 | 136,916 / 83 | 90,912 / 173 | 92,294 / 130 | 173,099 / 67 | 327,527 / 39 |
| 8 | 16 | 217,689 / 612 | 238,652 / 633 | 117,953 / 951 | 133,880 / 958 | 513,193 / 357 | 699,647 / 153 |
| 8 | 64 | 218,304 / 658 | 241,898 / 791 | 118,104 / 1,022 | 134,744 / 1,045 | 536,490 / 1,433 | 699,834 / 210 |

- **One GET in flight.** Each request waits for the previous answer or timeout. One-table eBPF was 8.4% faster than Rust and 3.9% faster than Redis in paired medians. It won all six pairs against each. Rust and eBPF answer p50 were 33.4 and 30.4 µs. At eight tables eBPF beat Rust by 18.2% and trailed Redis by 5.8%.
- **One pipelined connection.** At a cap of 16, eBPF already averaged 16 searches per batch. It used just 59% of one query CPU at one table. Raising the cap to 64 increased eBPF throughput by 48.7%, but p99 rose by 171%. Rust won all 24 matches with caps of 16 and 64 across both depths. The eBPF group has to finish before its value reads start. Rust can overlap requests in different stages. The experiment shows unused query capacity on the eBPF path, though it cannot isolate the precise source of every gap between batches.
- **Eight pipelined connections.** At a cap of 16, one-table eBPF already used 99.7% of the query CPU. Raising the cap to 64 added only 1.7% timely throughput and raised answer p99 by 36%. At eight tables the changes were +0.8% and +7.5%. More outstanding work helped most when there was spare query capacity.

### What happened to the other requests?

The generator stops creating requests while a client's send window is full. It can also reject a submission locally when it expects to miss the deadline. Thus 700k/s is a ceiling. The table shows the actual traffic at that setting. Percentages use sends as the denominator. The wire clock begins at the first write. Quantiles and rates are separate medians.

| Connections | Engine | Sent/s | Answered/s | Timely/s | Unanswered | Late | Answer p99 µs | Wire p99 µs |
| ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 128 | Rust 1 | 199,662 | 199,558 | 199,410 | 0.13% | 0.07% | 595 | 584 |
| 128 | eBPF 1 | 229,122 | 228,951 | 228,819 | 0.11% | 0.07% | 520 | 493 |
| 128 | Rust 8 | 109,485 | 109,257 | 109,146 | 0.20% | 0.11% | 1,314 | 1,303 |
| 128 | eBPF 8 | 130,009 | 129,758 | 129,628 | 0.17% | 0.11% | 704 | 692 |
| 128 | Redis | 408,119 | 408,119 | 406,528 | 0% | 0.21% | 1,106 | 1,067 |
| 4,000 | Rust 1 | 219,118 | 207,271 | 205,846 | 5.42% | 0.68% | 1,966 | 635 |
| 4,000 | eBPF 1 | 232,334 | 221,443 | 219,636 | 4.62% | 0.79% | 1,972 | 688 |
| 4,000 | Rust 8 | 113,576 | 107,314 | 104,747 | 5.42% | 2.42% | 2,292 | 1,361 |
| 4,000 | eBPF 8 | 138,200 | 130,008 | 128,114 | 5.97% | 1.31% | 2,054 | 810 |
| 4,000 | Redis | 312,625 | 312,625 | 300,006 | 0% | 4.04% | 3,423 | 3,409 |

At 4,000 connections, Redis answered every send and about 4% arrived late. One-table eBPF had a lower answer p99 while refusing about 4.6% of sends. The wire p99 of 688 µs shows that client pacing makes a large contribution to the 1,972 µs answer p99. The two percentiles can describe different requests, so their difference cannot measure an individual request’s pacing delay.

## What fills the query CPU?

The following measurements use the main high-load comparison. CPU is a percentage of a single logical CPU. The receiver parses requests, admits or refuses them and retires replies. Query includes search and payload reads. The writer column is the median of the busiest writer in each trial. Each CPU figure includes adaptive polling.

| Connections | Tables | Admission CPU | Query CPU | Query in kernel | Busiest writer | Query CPU µs/answer | Pages/GET | Searches/entry |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 128 | 1 | 95.3% | 100.0% | 95.0% | 52.8% | 4.37 | 4.17 | 10.98 |
| 128 | 8 | 83.3% | 100.0% | 97.0% | 33.7% | 7.71 | 9.38 | 10.56 |
| 4,000 | 1 | 95.7% | 99.9% | 95.0% | 50.5% | 4.51 | 4.17 | 10.91 |
| 4,000 | 8 | 84.4% | 100.0% | 97.0% | 30.7% | 7.69 | 9.37 | 10.99 |

At 128 connections the eight-table search more than doubled the number of index pages and added about 3.3 µs of query CPU per answer. Both depths entered their two read rings about 0.16 times per answer in total. Batching reduces the cost of crossing the boundary, but the kernel still processes each cached read, completion and comparison. Kernel time includes the eBPF program, io_uring, filesystem, page-cache and other kernel work. The thread split alone cannot assign it all to one of them.

For one table at 128 connections, 100 eBPF GETs averaged about 9 search-ring entries, 43 callback invocations, 58 in-kernel submissions and 512 completed search reads. The payload ring accounted for another 7 entries per 100 GETs. At eight tables, there were still about 9 search-ring entries, but now 75 callbacks, 198 submissions and 1,033 search reads. **Across 384,966,365 integrated eBPF lookups, no callback started with both the work list and completion queue empty.** Idle polling in the server event loop is measured separately.

### What changed compared with the Rust worker?

The two readers visited essentially the same number of index pages per answer. At 128 connections and eight tables, the Rust worker used 9.15 µs of CPU per answer. About 1.35 µs was in userspace and 7.86 µs in the kernel. The corresponding eBPF estimates were 7.71 µs total, 0.23 µs in userspace and 7.48 µs in the kernel. The split uses coarser counters than the totals. Most of the saving came from eliminating userspace processing between reads. Moving the traversal into the kernel also reduced total read-ring entries per answer from 0.281 to 0.165.

Entry count alone gave the wrong prediction at 4,000 connections and one table. Rust made **fewer** entries per answer (0.107 versus 0.147), but consumed **more** query CPU time (4.82 versus 4.51 µs). Rust can batch dependent reads from many active searches and submit them alongside value reads. The eBPF worker uses separate rings and waits for each group of searches to finish, yet avoids repeated transitions through the userspace search state machine.

### Separate busy polling from useful work

The receiver's CPU percentage includes repeated checks for work. In a separate boot, we turned off idle polling in the receiver, query worker and every writer together. Both halves of each pair used the same `ebpf,tuning-lab` binary and three writers. The validator checked that the disabled runs recorded zero idle polls. Rates below are the paired changes in timely GETs/s.

| Connections | Tables | Admission CPU, adaptive → off | Query CPU, off | Busiest writer, off | Throughput change |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 128 | 1 | 93.4% → 57.1% | 100.0% | 51.3% | −3.1% |
| 128 | 8 | 82.4% → 43.8% | 100.0% | 35.2% | −0.3% |
| 4,000 | 1 | 96.4% → 60.6% | 99.9% | 51.0% | −1.2% |
| 4,000 | 8 | 82.8% → 44.1% | 99.9% | 31.1% | −0.6% |

Under heavy load, query CPU remained essentially full. The receiver freed 36–39 percentage points of CPU when allowed to sleep. It retained enough capacity to parse and admit the traffic even with polling disabled. This distinguishes a busy receiver from a throughput limit.

At **50,000 GETs/s**, the picture changed. With polling disabled, the query thread used only 59% of a CPU with one table and 72% with eight at both connection counts. The receiver used 35–42% and the busiest writer 20–21%. Every configuration met the requested rate by median with answer p99 between 60 and 79 µs. At 4,000 connections a search group averaged only 1.02 GETs. Many open sockets do not imply that the server has a backlog of work ready to batch.

### Can extra admission slots solve it?

Admission holds a slot from enqueue until the receiver collects the writer’s receipt. A full budget can reflect a slow query, time waiting for a writer, or a delay collecting receipts.

At 4,000 connections in the main 700k/s eBPF trials, **all 417,253 unanswered GETs** across warmup and measurement hit the global admission limit. None hit a stream limit, a blocked writer or an expired budget at arrival. The receiver started with 64 slots and finished at a median of 137 for one table and 93 for eight. Its estimated mean time to retire a GET was 288 and 377 µs respectively. This estimate uses average outstanding depth and elapsed time between drains or groups of 10,000 retirements. It measures a different interval from either client p99.

We replaced the adaptive limit with 256 outstanding GETs in the lab build. At 128 connections and one table, timely rate increased **5.2%** in paired runs, but answer p99 rose **64.7%**. At eight tables the corresponding changes were **+1.0% and +92.2%**. With 4,000 connections, the rate change was just +1.7% for one table and +0.3% for eight. The eight-table unanswered share fell from 5.83% to 2.71%, while late replies rose from 1.35% to 4.80%. With eight tables at 4,000 connections, the receiver’s mean estimate rose from 381 to 1,442 µs, more than twice the 700 µs target. The larger queue often traded a refusal for a late answer. We kept adaptive admission.

### When can sending become the bottleneck?

The following trials changed only the number and placement of writers via `--cpu-map`. Each row uses the same release eBPF executable. Rates from this independent boot can differ slightly from those in the main comparison. Cells show timely GETs/s and answer p99 in µs.

| Connections | Tables | 1 writer | 2 writers | 3 writers | Paired 1 vs 3 | Paired 2 vs 3 |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 128 | 1 | 251,547 / 493 | 246,058 / 563 | 229,196 / 602 | +10.4% | +6.1% |
| 128 | 8 | 137,788 / 666 | 135,213 / 662 | 133,410 / 684 | +3.8% | +2.7% |
| 4,000 | 1 | 167,508 / 1,977 | 230,045 / 1,967 | 223,344 / 1,974 | −24.7% | +2.4% |
| 4,000 | 8 | 133,158 / 2,089 | 134,357 / 2,069 | 130,897 / 2,051 | +1.6% | +2.5% |

One writer was a risk at **4,000 connections and one table**. It used essentially 100% of one CPU and lost 24.3–27.3% throughput across all six pairs. The average eBPF search group fell from about 11 keys to 2, and query idle polls rose from 0.18 to 16.55 per answer. Holding admission credits until send completion couples the stages. A slower writer can also make search batches less efficient.

At 128 connections the single writer combined about 1.20 answers per output call. At 4,000 connections it averaged 1.00. At eight tables, search produced fewer replies per second, and one writer kept up much better. Two writers performed well at both depths. The small two-versus-three gains are specific to these CPU placements and loopback. We kept the server's existing writer selection.

### Put pressure on one physical core at a time

An extra thread runs the same compute loop on the other hardware thread of the selected physical core. Each test uses two writers so one physical core stays free as a control. The server and its CPU map stay fixed. The table compares eight pairs per cell. It gives the throughput in the control, then the paired change as we move the competing thread.

| Connections | Tables | Spare core GETs/s | Admission sibling | Query sibling | Writer 1 sibling | Slower with query contention |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 128 | 1 | 243,406 | +0.3% | −18.5% | +0.5% | 8/8 |
| 128 | 8 | 132,645 | +1.8% | −18.8% | +0.9% | 8/8 |
| 4,000 | 1 | 229,806 | +2.4% | −17.9% | +2.6% | 7/8 |
| 4,000 | 8 | 130,974 | +1.5% | −19.0% | +2.0% | 8/8 |

Loading the query sibling reduced throughput in **31 of 32** pairs. The exception was a noisy spare-core observation at 4,000 connections with one table (seed 46). Its timely rate fell from 226k/s to 41k/s in two 100 ms intervals and recovered to 222k/s before the trial ended. We retained the observation. The [matched runs](results/differences.csv) and [raw data](results/measurements.zip) include it.

The small positive medians for the other roles do not establish a benefit from contention. The extra thread can affect clocks, scheduling, cache use and polling. At 128 connections, admission contention raised median paired answer p99 by about 13% at both depths, so admission still matters for latency. The consistent throughput penalty was on the query core.

### Does the limiting stage change with writer count?

A second experiment repeated the contention test with one and three writers. It used one table, six generators and eight matched repetitions. The baseline for each layout ran **without** a competing thread because there is no spare physical core with three writers. The writer test loads the sibling of writer 1 only.

| Connections | Writers | Baseline GETs/s | Admission sibling | Query sibling | Writer 1 sibling |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 128 | 1 | 248,995 | −2.1% | −18.3% | −3.2% |
| 128 | 3 | 231,787 | +1.6% | −17.2% | +0.5% |
| 4,000 | 1 | 166,690 | −1.0% | +1.0% | −20.6% |
| 4,000 | 3 | 224,404 | +0.8% | −18.5% | +1.9% |

**At 4,000 connections, the bottleneck switched from sending with one writer to query execution with three.** With one writer, contention on its core reduced the median rate to 131,680/s. It slowed all eight pairs by 19.9–23.1%. Query looked busy at 97.2% CPU even without contention, but it was making 17.2 idle polls per answer.

With three writers, the query thread made only 0.18 idle polls per answer and averaged 11 searches per entry. Loading its sibling dropped throughput to 183,967/s and slowed every pair by 15.7–22.2%. Across the two connection counts, all **16 of 16** three-writer query-contention pairs slowed down. This reversal is the strongest evidence for the stage diagnosis.

### How much of the cost travels with the value?

Returning an empty value for a hit preserves the index traversal, candidate-key read and 13-byte reply header. It skips reading 4 KiB and transmitting those bytes. It also shrinks the record area, changes cache locality, reduces pressure on reply buffers and gives the client less data to check. The comparison measures the combined effect of these changes. Cells show timely GETs/s and answer p99 in µs.

| Connections | Tables | 4 KiB value | Empty value | Paired rate change | Query CPU µs/answer, 4 KiB → empty |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 128 | 1 | 236,675 / 657 | 325,347 / 517 | +39.4% | 4.22 → 3.07 |
| 128 | 8 | 131,919 / 669 | 153,268 / 568 | +15.9% | 7.57 → 6.51 |
| 4,000 | 1 | 228,842 / 1,964 | 334,869 / 1,915 | +45.9% | 4.33 → 2.98 |
| 4,000 | 8 | 131,834 / 2,072 | 160,235 / 1,994 | +21.8% | 7.47 → 6.18 |

Empty values improved timely rate in **all 32 pairs**. Query CPU time per answer fell by roughly 1.1–1.4 µs and the query thread still used essentially a full CPU at the higher rate. This makes the payload path a worthwhile target, including the file read on the query thread. Attributing the whole gain to the socket write would overstate its cost.

There were occasional episodes of client backoff. In the slowest 100 ms of the one-table, 128-connection 4 KiB trial with seed 42, the clients sent only 135 GETs and declined 68,610 locally. The trial averaged 85,905 timely GETs/s and 57% query CPU. That pair accounts for the unusually large maximum gain in [paired.csv](results/paired.csv). All trials are included. Neither the brief pause nor the client's subsequent recovery is a measure of peak search capacity.

### What if every reply is the same small miss?

This control always looks up key 4,096, just beyond the last key. It produces a 13-byte reply, with no candidate-key or value reads. Both readers must fetch exactly 5 index pages for one table or 16 index pages for eight. The analyzer checked these totals against the server counters. The repeated key makes branches and page addresses unusually predictable.

| Connections | Rust, 1 table | eBPF, 1 table | Rust, 8 tables | eBPF, 8 tables | Redis | Hash |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 128 | 300,344 / 510 | 355,295 / 495 | 91,183 / 817 | 114,284 / 699 | 547,756 / 486 | 575,702 / 163 |
| 4,000 | 307,980 / 1,923 | 358,283 / 1,912 | 90,925 / 2,073 | 115,868 / 2,052 | 452,520 / 1,564 | 485,805 / 112 |

At 128 connections the query thread used 2.81 µs per answer for one table and 8.74 µs for eight. Multiplying answered GETs/s by page count gives **1.78 million and 1.83 million cached index-page reads per second**. At 4,000 connections the corresponding rates were 1.80 million and 1.88 million. That is about 0.53–0.56 µs of query CPU per page including other lookup work, specific to this hot, repeated path. The busiest writer fell from 59% to 24% at 128 connections. Increasing search work cut the reply rate by nearly a factor of three even with identical output. This is strong evidence that search sets the limit here.

## Did the search optimizations carry over to the server?

Yes. The integrated eBPF build won **48 of 48** throughput pairs against the previous unrolled worker. Answer p99 improved in **41 of 48**. The current Rust build won 45 of 48 throughput pairs, with lower p99 in 31 of 48. The controls were rebuilt and run alongside the new code in the same guest. They provide a closer comparison than figures from separate dates.

Each cell shows timely GETs/s and answer p99 in µs. Changes compare eight matched pairs per engine at the 700k/s ceiling.

| Connections | Tables | Previous eBPF | Integrated eBPF | Gain | Previous Rust | Current Rust | Gain |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 8 | 1 | 207,412 / 730 | 252,206 / 608 | +21.7% | 216,008 / 647 | 229,000 / 614 | +5.9% |
| 8 | 8 | 108,650 / 1,144 | 135,690 / 1,000 | +25.4% | 112,618 / 960 | 119,482 / 906 | +5.2% |
| 128 | 1 | 194,772 / 635 | 236,740 / 511 | +20.5% | 192,781 / 520 | 204,512 / 558 | +4.6% |
| 128 | 8 | 107,347 / 772 | 130,866 / 642 | +22.9% | 108,248 / 1,150 | 114,563 / 1,241 | +7.6% |
| 4,000 | 1 | 189,122 / 1,980 | 225,598 / 1,970 | +19.7% | 198,455 / 1,966 | 212,711 / 1,961 | +6.6% |
| 4,000 | 8 | 104,773 / 2,117 | 130,155 / 2,077 | +24.5% | 106,785 / 2,293 | 112,036 / 2,241 | +5.5% |

At 128 connections and eight tables the previous eBPF worker averaged **10.48 searches per entry** and the integrated one **10.44**. Both read about 9.38 index pages per answer. Query CPU time fell from **9.30 to 7.63 µs per answer**, despite a slight increase in combined ring entries per answer (0.157 to 0.166). The JIT program shrank from 13,639 to 9,224 bytes. These measurements point to less CPU work per search at similar batch sizes.

Both current readers register the snapshot. The eBPF build also brings in the [aligned index access, cursor changes and multi-event callbacks](../search/README.md). The control uses the [previous worker](../worker.patch) with ordinary descriptors and one event per callback. Several things changed together. The [standalone benchmark](../search/README.md#which-registrations-help) isolates registration choices.

## How does this compare with our earlier Redis runs?

The [archived baseline](../RESULTS.md#same-guest-baselines) reached **531,180/s at 128 connections** and **319,101/s at 4,000**. The former is much faster than the fresh Redis results. To check the gap we ran 32 more Redis trials in four guest boots. We used the same Redis 8.0.5 executable, Linux 7.3.0-27 guest kernel, QEMU version, CPU map, workload and four earlier seeds. We alternated the archived and current environments in A–B–B–A order. Each cell shows timely GETs/s and answer p99 in µs.

| Redis environment | Phase duration | 128 connections | 4,000 connections |
| --- | ---: | ---: | ---: |
| Earlier recorded run | 1.0 s | 531,180 / 451 | 319,101 / 3,531 |
| Archived guest replayed now | 1.0 s | 435,721 / 799 | 322,822 / 3,182 |
| Current guest in replay | 1.0 s | 414,380 / 779 | 284,733 / 4,073 |
| Archived guest replayed now | 1.2 s | 410,214 / 1,102 | 309,508 / 3,515 |
| Current guest in replay | 1.2 s | 426,703 / 1,122 | 290,230 / 3,685 |

At 128 connections even the **archived guest at its original duration** was 18% slower than its earlier result. Its four runs were 411k–439k/s, below the previous 530k–535k/s. Redis’s main thread went from 81% to 98% of a CPU. Its I/O threads went from 99% each on average to 87%. Replaying the old client and libraries did not restore the earlier performance. The bottleneck within Redis appears to have shifted toward its main thread.

The host kernel changed from `7.0.0-56-generic` to `7.3.0-27-generic`. We did not switch kernels or control for all changes to host scheduling, frequency or background activity. The replay cannot isolate the cause. At 4,000 connections the archived image came much closer to the earlier rate. The same-session comparison is the best guide for ranking the engines on this machine. The [Redis rows](results/redis-history.csv) and [replay archive](results/redis-replay.zip) are separate from the 1,712 trials above.

## What to keep and where to work next

- **Keep both builds.** Rust works with ordinary io_uring access. The eBPF path is useful for a supported kernel and a warm, highly concurrent LSM workload. In the guest, uid 65534 served the Rust LSM and used the eBPF binary with a hash snapshot. Opening an LSM with that eBPF binary failed with `EPERM` before readiness, as intended. No host BPF program was loaded.
- **Reduce the number of dependent index reads first.** A useful next comparison would give each table a small directory of page boundary keys. Measure how many page reads it saves, including for long keys with repeated prefixes, before changing the file format. The repeated-miss control gives a direct baseline. This experiment did not test such a directory.
- **Retain enough writers for high fan-out.** Two writers covered these loads well. Three give headroom. With thousands of connections, making one writer own every reply can erase the query gains. Simply expanding the admission budget also risks later answers.

These results apply to TCP loopback on one Ryzen 9 5900HX under KVM, with a hot file in an ext4 filesystem backed by RAM. The CPU samples recorded no backing storage reads. Guest threads are pinned, but the host is shared. Each trial includes client backoff and response verification. The figures do not predict cold disk latency, remote-network behavior or throughput on a different CPU. In particular, the eBPF driver waits for an entire search group, so cold-page behavior still needs separate testing.
