# Why Redis won some GET benchmarks

[Explore the runs offline](results.html) · [Summary](summary.csv) ·
[Individual trials](trials.csv) · [Paired changes](paired.csv) ·
[Raw data and replay scripts](measurements.zip)

**Two experiments exposed different limits.** In the old 4,000-connection
comparison, our single writer was saturated. Redis could spread socket
work across two cores. Taking away one Redis I/O worker flipped the winner
in all six repeats with the original binaries.

**Today the hash backend can beat Redis on equal cores.** The sorted
reader still pays for several dependent file reads per GET, even when the
file is warm. Keeping the exact search and supplying only its index pages
from RAM reversed the ranking in 15 of 15 matched comparisons with
4,096 keys. That is the strongest evidence for where the gap comes from.

**What to try next.** Keep the existing file-ring implementation as the
baseline for a future eBPF traversal. Give it a second reference point
with a bounded cache of read-only index pages shared across lookups.
The query thread can own it. Start with the table headers and most
frequently visited pages, measure hit rates at fixed memory budgets,
and keep candidate checks and values on the ring. The diagnostic build
preloaded a whole image to isolate costs. It did not implement cache
replacement. A kernel traversal that saves user-space round trips may
still pay for every page it reads.

All production code is unchanged by this investigation. The results
below distinguish on-time throughput from answer latency.

## The current server

Both servers used the same number of physical cores in each comparison.
The main sweep used a 700,000 GET/s aggregate ceiling, 4,096 cached 4 KiB
values, 8-byte keys, 5% requested misses and independent persistent TCP
streams. The client had 2 ms from submission, including pacing, to receive
the full reply. We counted verified hits and misses within that deadline.

Each cell gives **on-time GETs/s and answer p99 in µs**. Both numbers are
medians of five trials. The p99 includes late verified answers. A silent
refusal has no answer latency.

| Connections | Redis, 5 cores | Hash, 5 cores | 1 sorted table, 5 cores | 8 sorted tables, 5 cores |
| ---: | ---: | ---: | ---: | ---: |
| 8 | 266,601 / 745 | 679,594 / 174 | 199,449 / 709 | 104,161 / 942 |
| 128 | 287,969 / 1,512 | 363,445 / 241 | 172,379 / 859 | 98,456 / 1,200 |
| 1,024 | 255,447 / 2,101 | 331,692 / 617 | 191,187 / 2,067 | 91,609 / 2,354 |
| 4,000 | 219,314 / 3,644 | 306,544 / 72 | 185,619 / 2,005 | 100,985 / 2,382 |

At 4,000 connections the one-table server received roughly 197,000 GETs/s.
It silently refused 5.30% of sends. Another 1.04% of its answers arrived late.
Redis received about 233,000 GETs/s, answered them all and returned 5.75%
late. The Rust server's shorter p99 covers a more selective set of requests.
Its 2,005 µs submission p99 also includes client pacing. Its p99 starting
at the first write was 658 µs. Quantiles can describe different requests.

The hash case reaches a different limit here. Clients sent only about
307,000/s, almost all were timely and few were explicitly declined locally.
The six generators consumed almost all their scheduled cores, including
polling. With little backlog, p99 can be very short. The 72 µs figure
does not describe a server sustaining 700,000 GETs/s.

### Scaling the reply path

The hash backend uses two cores for receive and query. Each remaining
server core runs one writer. The Redis configuration uses a main command
thread and assigns the other cores to I/O workers that handle both directions.

| Server cores at 4,000 connections | Redis I/O workers | Redis GETs/s | Rust writers | Hash GETs/s | Hash writer CPU | Kernel portion |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 3 | 2 | 141,149 | 1 | 130,688 | 99.3% | 94.4% |
| 4 | 3 | 199,933 | 2 | 254,164 | 99.5% | 91.1% |
| 5 | 4 | 219,314 | 3 | 306,544 | 99.9% | 74.6% |

The final columns are percentages of one core averaged across writers.
Kernel time is included in writer CPU. Redis won all five three-core
pairs. Giving both sides a fourth core changed the winner. The hash
server gained a median 95.1% within pairs when it went from one writer
to two. The old experiments held the core allowance fixed while changing
writer count, which helps distinguish parallel sends from extra CPU capacity.

### Why the sorted reader changes the winner

Redis GET looks up the key in a resident dictionary and builds a reply
from the stored value. [Redis GET](https://github.com/redis/redis/blob/8.0.5/src/t_string.c#L283-L299),
[Redis key lookup](https://github.com/redis/redis/blob/8.0.5/src/db.c#L133-L141)
Our hash path also keeps the index in memory but reads the value through
io_uring. The [sorted path](../../docs/lsm.md) has to find the record
before it can request that value. The query worker reads a 4 KiB page,
searches it in Rust, then uses the result to select the next page or
candidate record. It reuses a page within one GET. Other GETs can overlap
but each individual search has dependencies.

| 4,000 connections, 5 cores | Pages | Key probes | Payloads | File reads | File submits | Query CPU | Query kernel | Writer CPU |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Hash | 0 | 0 | 0.95 | 0.95 | 0.90 | 100% | 43% | 100% |
| 1 table | 4.17 | 0.95 | 0.95 | 6.07 | 0.23 | 100% | 85% | 57% |
| 8 tables | 9.37 | 0.95 | 0.95 | 11.27 | 0.68 | 99% | 82% | 37% |

Counts are per completed GET over warmup and measurement. A submit can
carry reads for many queries. One table required **more than six individual
file reads but less than one quarter of a submit per answer**. The query
worker spent about 4.6 µs of kernel CPU per answer, rising to 8.1 µs with
eight tables. The average writer became less busy as the search deepened.
Query CPU alone includes spinning. The kernel share, reduced writer load
and experiments below distinguish the search cost from idle polling.

## Changing one part of the lookup at a time

I built a separate diagnostic server in a private copy of the source. Every
mode preloaded an identical image of the snapshot, even the file-ring
control. The normal file stayed warm. A selected operation could use
`pread`, a RAM copy into the usual buffer, or that same copy plus a real
io_uring no-op. In the last case, the query thread had to receive the
completion before resuming the search. [liburing NOP documentation](https://github.com/axboe/liburing/blob/master/man/io_uring_prep_nop.3)

All modes use the same Rust traversal, slot accounting, key comparisons,
admission, writers and client. Replacing a page read still copies the
entire 4 KiB. The test changes how reads finish and can change batching
and pacing. The rows measure end-to-end effects, which can overlap.

### One table, 128 connections, five server cores

This is a separate matched sweep with new seeds. Use the ring control in
this table to assess each change. The last column estimates the query
thread's kernel CPU time per verified answer.

| Which reads changed | On time/s | Paired change | Answer p99 µs | Query kernel µs |
| --- | ---: | ---: | ---: | ---: |
| None, file-ring control | 187,503 | — | 642 | 4.51 |
| Synchronous page reads with `pread` | 160,361 | −14.8% | 609 | 4.24 |
| Only key checks from RAM | 212,853 | +11.3% | 746 | 3.89 |
| Only values from RAM | 222,583 | +16.4% | 772 | 3.56 |
| Pages from RAM plus a ring NOP each | 323,401 | +72.0% | 625 | 2.11 |
| Only pages from RAM | **352,439** | **+87.6%** | 740 | 1.90 |
| Pages and key checks from RAM | 360,857 | +92.6% | 274 | 1.40 |
| All reads from RAM | 358,983 | +91.4% | 257 | 0.00 |
| Redis 5 in the same trials | 311,747 | — | 1,771 | — |

**Page reads were the largest cost we could remove.** Replacing only
those reads increased on-time throughput in all five pairs, by 81.4%
to 91.9%. It reversed the comparison with Redis in every pair. Full-key
probes and the 4 KiB value still came from the file via io_uring.
With eight tables, the same change took us from 95,113 to 294,703/s,
a paired median gain of 203.7%.

**The ring still costs something.** Waiting for a NOP for each RAM page
reduced throughput by 7.2% relative to direct RAM copies. Yet it retained
most of the gain against normal page reads. The NOP path still averaged
4.17 NOPs plus 1.90 real file reads per GET, close to the control's 6.07
real reads. That implicates the per-read file path even with a hot Linux
page cache. This does not identify an individual kernel function or
measure a fixed cost per system call.

**Throughput and latency moved differently.** At this offered rate,
page copies alone increased answer p99 in four of five pairs. Moving
key probes into RAM as well brought p99 down to 274 µs. In the hash
control, moving values from the file ring to RAM took throughput from
359,410 to 357,054/s. There was little headroom left in that workload.

### Does that hold across connection counts?

Each cell below comes from the same group of five matched trials, using
the one-table diagnostic binary. The page-only change beat Redis in all
15 pairs. Redis beat the normal ring control in all 15.

| Connections | Normal ring GETs/s | Redis GETs/s | RAM pages GETs/s | Paired change vs ring | RAM pages p99 µs |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 8 | 200,531 | 259,569 | 380,547 | +89.8% | 383 |
| 128 | 187,503 | 311,747 | 352,439 | +87.6% | 740 |
| 4,000 | 184,519 | 227,129 | 297,656 | +65.5% | 689 |

At 4,000 connections, replacing just the page reads moved average
writer CPU from 57% to 98% of a core. The query thread had previously
been unable to supply enough answers to keep all three writers busy.

## Checks on the explanation

### Remove payload reads and large replies

At 128 connections, we asked for the same absent key just above the
largest key at a ceiling of one million GETs/s. Every Rust answer was
13 bytes. No full keys or payloads were read. The Redis miss frame was
five bytes. This test deliberately maximizes reuse of the search path.

| Lookup | Pages visited | File reads | On time/s | Answer p99 µs |
| --- | ---: | ---: | ---: | ---: |
| Redis 5 | — | — | 353,067 | 1,812 |
| Hash | 0 | 0 | 426,250 | 309 |
| 1 table | 5 | 5 | 277,706 | 626 |
| 1 table, pages from RAM | 5 | 0 | 422,893 | 303 |
| 8 tables | 16 | 16 | 84,677 | 839 |
| 8 tables, pages from RAM | 16 | 0 | 426,042 | 319 |

The page-only change reversed the Redis comparison in all five pairs
for both depths. The eight-table search still inspected 16 pages, but
served nearly five times as many timely GETs. These numbers show what
happens on one hot negative lookup. They do not predict a random set
of misses or prefix collisions.

### Lower the traffic ceiling

At 80,000 offered GETs/s, median rates were close. At 128 connections
Redis delivered 79,891 on time per second, the one-table LSM 79,139.
Answer p99 ranged from 161 to 3,139 µs for Redis and 86 to 1,707 µs for
the LSM. The LSM had lower p99 in three pairs. One Redis trial and two
LSM trials fell below 70,000 on-time GETs/s. At 4,000 connections, the
medians were 79,529/s for Redis and 78,522/s for one table. This experiment
does not establish a consistent low-load p99 winner. All runs are retained.

### Change client batching

With eight connections and five server cores, raising the client cap
from one GET to 16 per socket write improved hash throughput in all five
pairs. Hash rose from 357,254 to 672,141/s, a paired change of +91.8%.
The average number of replies per hash send rose from 1.36 to 8.72.
The one-table server delivered 202,395 and 203,435/s, a paired change
of −0.2%. Redis delivered 287,299 and 267,196/s, a paired change of −7.2%.
More client batching did little for the search-bound case. At 128 and
4,000 connections, the mixed benchmark automatically chose a target
of one GET per client write at this ceiling.

### Repeat the primary test for longer

Individual two-second runs showed stalls on both systems, especially
at 128 connections. I repeated that case with five seconds of warmup
and five seconds of measurement per configuration, using five new seeds.
The table shows on-time GETs/s across the full measurement window.
The different binaries have their own control rows.

| 128 connections | Slowest run | Median | Fastest run | Answer p99 µs |
| --- | ---: | ---: | ---: | ---: |
| Current hash | 354,807 | 356,460 | 358,592 | 263 |
| Redis 5 | 291,500 | 300,025 | 317,978 | 1,501 |
| Current 1 table | 180,189 | 190,542 | 195,966 | 914 |
| Diagnostic 1 table, ring control | 169,354 | 185,781 | 195,910 | 901 |
| Diagnostic 1 table, RAM pages | 323,662 | 347,822 | 354,033 | 828 |

The current hash server beat Redis in five of five pairs and Redis
beat the current sorted implementation in five of five. The page-only
change beat its own control in all five pairs, with a median gain of
86.1%, and again beat Redis in every pair.

### Increase the data to 256 MiB

At 128 connections and 65,536 keys, the one-table search averaged 8.06
index pages per GET. The eight-table search visited about 24. The index
itself occupied 257 pages for one table and 264 pages across eight,
compared with 17 and 24 pages for the smaller fixture.

| Larger fixture | On time/s | Answer p99 µs |
| --- | ---: | ---: |
| Redis 5 | 260,658 | 1,762 |
| Current hash | 359,807 | 293 |
| Current 1 table | 118,078 | 753 |
| 1 table, diagnostic ring control | 119,556 | 816 |
| 1 table, RAM values only | 116,901 | 896 |
| 1 table, RAM pages plus NOP | 220,388 | 716 |
| 1 table, RAM pages only | 302,493 | 912 |
| Current 8 tables | 38,692 | 1,722 |
| 8 tables, diagnostic ring control | 34,799 | 1,472 |
| 8 tables, RAM pages only | 175,299 | 793 |

RAM pages beat Redis in all five one-table pairs and trailed it in all
five eight-table pairs. With the deeper search, even the RAM-page test
copies about 96 KiB of index data per answer and continues to manage the
search state, key check and value read. These experiments cannot apportion
that residual difference across those operations.

Two of the diagnostic eight-table ring runs slowed severely. Clients
sent only 4,360 and 735 GETs/s. The query thread used 12.9% and 5.3% of
one core in those runs. One other trial held close to 44,000/s throughout.
Treat the low outliers as end-to-end congestion behavior. They give little
information about the file reader's maximum rate under sustained demand.

### Separate the cost of a deep search from client backoff

I varied only the client deadline in another [24 trials](deadline-check.csv)
of the large eight-table case, holding the server's 700 µs mean admission
target fixed. The metric here counts **all verified answers per second**,
including late answers. The 10 ms trials are excluded from the 2 ms
comparison and its charts.

| Server, six paired seeds | 2 ms client budget | 10 ms client budget |
| --- | ---: | ---: |
| Current 8 tables | 37,315 | 49,535 |
| Diagnostic ring control, 8 tables | 43,581 | 48,587 |

The current server returned more answers with the longer budget in six
of six pairs. The diagnostic control did so in five of six. The current
server averaged about 26 file operations per answer in both cases, while
the median number of ring submissions per answer fell from 7.24 to 0.90.
More simultaneous searches let the query worker group more file operations.
The client [paces each stream independently](../../src/client/adaptive.rs)
and can double its gap after a timeout at one slot. This supports a feedback
effect under pressure. The test changes the timeout and subsequent pacing
together. It cannot determine what caused the first stall, and a longer
budget would change the service objective.

## Why the old comparison favored Redis

In the [original comparison](history.csv) at 4,000 connections,
Redis 8.0.5 with three configured threads delivered **160,879 on-time GETs/s**
against **105,755** for `a088195`. Its pooled answer p99 was **3,158 µs** against
**2,407 µs** for uring-kv. Redis won on throughput while returning a slower tail.
With just eight connections, the same two systems delivered 250,710 and
671,789 respectively.

Redis divides ordinary client connections among the configured threads other
than the main command thread. Two of the three could read and write sockets.
[Redis 8.0.5 client assignment](https://github.com/redis/redis/blob/8.0.5/src/iothread.c#L116-L139),
[Redis I/O thread writes](https://github.com/redis/redis/blob/8.0.5/src/iothread.c#L447-L462)
The archived process counters split the write calls **50.3% / 49.7%**
between the two workers at 4,000 connections. This counter increments on
entry to the client write handler. [Redis write accounting](https://github.com/redis/redis/blob/8.0.5/src/networking.c#L1945-L1965)

The old Rust server used one receiver, one query worker and one writer.
It combined **8.08 replies per socket send** at eight connections, falling to
**1.004** at 4,000. A write to one stream cannot carry a reply to another
stream. The old writer had to do a separate TCP send for almost every answer
and nearly every rejection.

The thread and queue measurements on `a088195`
give three independent checks at 4,000 connections.

* The writer ran at 99.6% of a core, including 90.5 percentage points in the
  kernel. A separate stage sampler found about 49.6 replies waiting for a
  write, 0.21 file reads in flight and 0.19 jobs in the input queue.
* Doubling payload buffers changed throughput by 1.3%. Grouping up to eight
  sends cut kernel entries per send by 82.6% and improved throughput by
  3.5%. Most of the per-socket work remained.
* With four cores available, two direct writers raised throughput from
  104,546 to 198,958 GETs/s. Both configurations had access to the same four
  cores. With a three-core allowance, adding a second writer changed
  throughput by −1.2%. The extra writer needed CPU time to run in parallel.

### Changing only the Redis socket worker count

I repeated the old three-core test using the preserved executables.
All six hashes for the server, two clients, Redis and the two fixture
files matched the original experiment. I used six new seeds, each with a
different order of the three configurations. The allowed CPU sets, client
policy, payloads and deadlines stayed fixed. [Repeat trials](legacy-retest.csv)

| Original workload repeated | On time/s | Answer p99 µs | Wins vs old hash |
| --- | ---: | ---: | ---: |
| Redis 2, one I/O worker | 86,997 | 3,044 | 0/6 |
| Old hash, one writer | 109,265 | 2,409 | — |
| Redis 3, two I/O workers | 154,134 | 3,451 | 6/6 |

The extra Redis worker raised on-time throughput by a median **78.1%**
within pairs and reversed the ranking in every run. That setting changes
both receive and send parallelism. The separate Rust writer experiments
above identify which side was most constrained in our implementation.

### How backpressure affected the score

The offered 700,000 GETs/s was a ceiling. Clients sent less as windows
filled and pacing increased. The [original trial counts](history.csv) let
us account for the gap exactly. These figures are means over the three
equal-duration measurement phases so the columns add. The headline uses
medians.

| Original 4,000-connection runs | Sent/s | NAKs/s | Late answers/s | On time/s |
| --- | ---: | ---: | ---: | ---: |
| Old hash server | 123,999.4 | 13,401.9 | 3,723.9 | 106,873.7 |
| Redis 3 | 171,955.6 | 0 | 10,706.3 | 161,249.2 |

Redis clients sent about 47,956 more GETs/s. Redis had no NAKs and returned
about 6,982 more late answers/s. Together those terms account for roughly
54,376 additional on-time answers/s. The interaction between admission and
client backoff means that removing a NAK need not buy one more useful GET.
A [separate test changing both refusals and backoff](../../docs/network.md#direct-comparison-with-the-previous-release)
measured +14.2% with one writer and +4.5% with two. The current server
silently refuses excess work.

## How to interpret the experiments

The main sweep, storage controls and workload checks comprise 490 trials.
Another 18 trials used the preserved old executables. A separate 24-trial
check varied the client deadline on the larger fixture. Twelve initial checks
are excluded. Each trial started a fresh server, connected all clients,
warmed up for one phase and measured the next. In the current tests each
configuration ran once per seed, with five matched seeds and randomized
order. Warmup and measurement were 2 s each for the main and larger-data
sweeps, 1.5 s for diagnostic and traffic controls, and 5 s for a longer
repeat. The historical repeat used 3 s phases. The deadline check used
six paired seeds with 2 s phases.

* Both protocols issue individual GETs. The Redis adapter changes request
  framing, tracks ordered IDs and decodes RESP2. It uses the same generator,
  send windows, pacing, deadlines and full answer verification. GETs can
  share a client write only within one TCP connection. No MGET or shared
  window across clients was used.
* A temporary Redis 8.0.5 instance loaded the exact key and value bytes
  from the hash fixture with persistence disabled. An independent decoder
  compared every entry of both sorted layouts with that fixture at both
  sizes. All keys are distinct eight-byte numbers, with one upper-bound
  miss every 20 requests per stream in the mixed case. There are no
  tombstones or prefix collisions in this benchmark.
* The current server uses CPU 0 to receive, CPU 2 for queries and CPUs 4,
  6 and 8 for writers as available. Redis uses CPU 2 for commands and
  the others for socket I/O. Six generators run on CPUs 10, 12, 14, 11,
  13 and 15, which share three separate physical cores. The historical
  repeat kept the original unpinned roles within a three-core server set
  and a disjoint four-core client set.
* CPU measurements cover the middle of the measured phase. Linux
  scheduler runtime includes polling. The kernel component comes from
  system ticks. File and socket counters cover both phases. The process
  `read_bytes` counter measured storage reads from server readiness through
  the second CPU sample. [Linux scheduler counters](https://docs.kernel.org/scheduler/sched-stats.html),
  [Linux process I/O accounting](https://docs.kernel.org/filesystems/proc.html#read-bytes)
* These are warm, single-host TCP tests on an AMD Ryzen 9 5900HX running
  Linux 7.0.0-44-generic. They include client and server interaction,
  scheduling and loopback TCP. They cannot predict cold storage, a remote
  NIC, arbitrary key distributions or the cost of a future eBPF program.

Across the 490 current 2 ms trials, including warmup, the clients sent
444,565,026 GETs and verified 442,174,088 answers. Server refusal counts
account for all 2,390,938 unanswered requests. There were no mismatched
payloads, lost accepted replies or reported storage-read bytes in the
observation windows.

The [measurement archive](measurements.zip) includes the run manifests,
raw 100 ms samples, verification code, diagnostic patch and source
snapshot. Extract it and follow `REPLAY.md` to reproduce the calculations
without Redis, a network or io_uring.
