# Which LSM pages should stay in memory?

[Interactive comparison](results/index.html) · [Run medians](results/summary.csv) · [All native throughput runs](results/trials.csv) · [Two-client tests](results/cold.csv) · [Guest measurements](results/flash.csv) · [Reproduce](REPRODUCE.md) · [Server options](../../docs/lsm.md#rust-index-options)

**For this workload, lock the index when it fits. If it cannot be
locked, start with the page directory and buffered reads.** The
directory keeps full page boundaries on the heap and leaves all
file I/O asynchronous. Unlocked hints save more work when popular
pages stay resident. A stale hint can stall an unrelated GET for
milliseconds. The server tested here defaulted to buffered reads.
Current [warm tables](../../docs/lsm.md#rust-index-options) default
to locked index pages with a directory.

Only index access changes. A matching eight-byte prefix still requires
a full-key check. A hit still reads its 4 KiB value through `io_uring`.
The hash control uses the same server, admission and response code. It
keeps offsets and lengths in process memory. Redis holds keys and
values in memory and uses RESP over TCP.

## Final release comparison

The `release` suite uses one ordinary Rust executable for all new
readers and the hash control. The checkpoint is the exact
[previous build](https://github.com/moore/io_uring-eb/commit/eb196045dded4b2f95903339b75b169ecad88972577065848aae87d352e98c44).
The hash and Redis controls are timed again in the same shuffled blocks. Each
cell reports **timely GETs/s · answer p99 in µs**. These are medians
of five matched runs at 128 connections. The measured phase and
warmup each last two seconds. GETs must finish within 2 ms to count
toward throughput. Answer p99 includes late verified replies.

| Reader | 4,096 keys at 20k/s | 4,096 at 700k/s | 65,536 at 20k/s | 65,536 at 700k/s |
| --- | ---: | ---: | ---: | ---: |
| Checkpoint | 19,853 · 438 | 113,422 · 1,274 | 19,718 · 689 | 49,078 · 1,190 |
| Buffered | 19,564 · 877 | 115,874 · 1,305 | 19,300 · 1,027 | 49,225 · 1,322 |
| First pages locked | 19,806 · 961 | 173,607 · 971 | 19,595 · 720 | 59,409 · 1,359 |
| Directory | 19,895 · 429 | 185,915 · 776 | 19,842 · 587 | 169,353 · 729 |
| Directory + 96 hints | 19,892 · 425 | 363,045 · 465 | 19,933 · 449 | 240,564 · 835 |
| Full index locked | 19,974 · 274 | 362,606 · 436 | 19,959 · 258 | 332,226 · 774 |
| Locked + directory | 19,947 · 252 | 361,383 · 636 | 19,874 · 403 | **353,821 · 820** |
| Hash | 19,779 · 469 | 361,903 · 102 | 19,921 · 274 | 363,037 · 125 |
| Redis | 19,935 · 200 | 312,899 · 1,739 | 19,972 · 160 | **271,240 · 1,739** |

**Load changes the answer.** At 20k/s Redis had the lowest median
answer p99 at both sizes. At the high ceiling both locked variants
delivered more timely GETs than Redis in all ten matched pairs each.
On the larger file, locked + directory beat Redis by a median **32.3%**
across the five pairs. Dividing the two table medians gives **30.4%**.
Its answer p99 was lower in four pairs. The ranges were 753–901 µs
for locked + directory and 644–1,787 µs for Redis. The hash control
still had a much shorter tail. Each row includes client backoff.
The 700k/s ceiling limits attempts. Actual send rates were lower.

**Where the work went.** On the larger file the directory cut logical
index visits from 24.03 to 4.28 per GET. In buffered mode that reduced
file operations from 25.93 to 6.18 per GET. The ratio of median
timely rates was 3.44×. With all index pages locked, file operations
fell to 1.90 either way. Each of the 95% of GETs that hit still reads
a key and a value. The directory then saves in-memory search work.
No native release trial recorded storage read bytes in the sampled
interval or a major fault on the Rust query worker.

**What the memory budget buys.** The directory used 1,216 and 6,976
bytes respectively for its arrays and full keys. The larger file has
264 index pages (1,056 KiB). With a 96-page limit, every trial on that
file reached 96 eligible pages (384 KiB). The ten mapped RSS samples
ranged from 720 to 936 KiB. Eligibility governs what the worker can
use directly. It does not bound resident mappings or the page cache.

### Which server thread is busiest?

Scheduled CPU time includes idle polling. The `polling` diagnostic
repeated the large, high-load case with four new matched seeds in
one `tuning-lab` build. It used 1.6 s of warmup and 1.6 s of measurement.
The control set `--receive-polls 0 --query-spins 0 --writer-spins 0`.
Server counters confirmed zero idle polls for the receiver, query
worker and each writer. File I/O, TCP, CPU mapping and the client
were the same in both configurations.

The first two columns give median timely GETs/s in thousands. All
thread percentages below are from the **polling disabled** runs.
The [CPU & memory view](results/index.html) has both sets and p99.

| Reader | Auto | Off | Receiver | Query | Writer 1 | Writer 2 | Writer 3 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Buffered | 47.9 | 38.1 | 24.6% | 98.9% | 8.7% | 18.7% | 13.7% |
| Directory | 171.7 | 168.0 | 57.6% | 99.8% | 36.1% | 48.4% | 49.5% |
| Full index locked | 335.9 | 333.8 | 71.9% | 99.9% | 76.4% | 79.3% | 78.0% |
| Locked + directory | 355.4 | 350.2 | 73.5% | 99.6% | 83.7% | 84.0% | 83.0% |
| Hash | 364.2 | 364.8 | 74.8% | 77.6% | 91.0% | 90.6% | 90.6% |

With automatic polling the hash server used nearly 100% of each
core. The control exposes spare query capacity there. For the locked
LSM the query thread still used essentially a full core, so the
query path is the first place to profile. The writers had less
headroom on hash. Parking changes wakeups, batching and throughput.
These numbers cannot isolate useful instruction time or establish a
single bottleneck. The diagnostic leaves the automatic policy intact.

## What the first locked implementation showed

The `main` suite predates the directory and the adaptive cache. It ran
six seed pairs per size and rate with 2.4 s per phase. The table shows
the 700k/s ceiling. Each cell is **timely GETs/s · answer p99 in µs**.
The [full results](results/summary.csv) include the 20k/s runs.

| Reader | 4,096 keys | 65,536 keys |
| --- | ---: | ---: |
| Buffered | 114,308 · 909 | 50,913 · 1,209 |
| First pages locked | 185,501 · 1,159 | 61,546 · 1,289 |
| Full index locked | 365,281 · 365 | 357,349 · 798 |
| Hash | 363,809 · 187 | 365,629 · 132 |
| Redis | 301,616 · 1,325 | 272,703 · 1,710 |

**First pages.** Locking one 4 KiB page per table costs 32 KiB
on either file. It avoids nearly half the page requests on the small
fixture and about a fifth on the larger one. It raised median
throughput but did not consistently improve answer p99. The new
buffered mode split its six comparisons with the checkpoint evenly
at each size. Paired median throughput changes were −0.2% and −1.0%.

**Full index.** The lock costs 96 KiB or 1,056 KiB. The fully locked
reader won all 12 high-load throughput pairs against Redis. The
median paired advantages were 21.1% and 30.1%. At a ceiling of 20k/s
Redis had the lower answer p99 at both sizes. These are native
measurements on warm files. The [earlier all-KVM comparison](../uring-bpf/perf/server/README.md)
had different absolute rates. Compare engines within each experiment.

## Cache replacement

A cache hint lets the query worker try a mapped page directly. Linux
may reclaim it. On first use the worker reads the page asynchronously.
On reuse it tries `MADV_POPULATE_READ` through `io_uring`. Concurrent
lookups can share a fill. A replacement first withdraws the old hint,
then orders `MADV_DONTNEED` before the new fill. There is no application
thread for lock management. See the [policy](../../src/server/worker/cache.rs)
and [page lifetimes](../../DESIGN.md).

### Why random eviction failed

In the initial `policy` sweep, stable and shifting hot sets were fast.
With uniform hits, unfiltered random replacement issued **13.81 memory
advice operations per GET**. First it spent time withdrawing and
repopulating mappings. The client then saw late replies and throttled
its own future submissions. Four of five trials fell below 25 timely
GETs/s in the second phase. In one trial, 212 of 228 sent requests
were late, with none unanswered. Clearing eligibility without discarding
the mapping (`forget`) recovered to 32,723 timely GETs/s, still behind
the 50,933/s buffered median. These files were warm during measurement.

The revised rule counts references to every page, halves all counts
after 16,384 visits and draws one random victim when full. A borrowed
victim remains protected. An incoming page must have **at least twice**
the victim's count to replace it. Otherwise that lookup uses a buffered
read. The rule needs no clock. The two parameters are hypotheses for
this experiment.

### Did it help on fresh seeds?

The `guard` sweep uses normal builds of both algorithms and five fresh
matched seeds. Each cell shows **timely GETs/s in thousands · answer p99
in µs**. Each measured phase and its equal-length warmup last 1.6 s.
The ceiling is 700,000/s. The file has 65,536 keys.

| Reader | Stable | Shift | Skew | Uniform |
| --- | ---: | ---: | ---: | ---: |
| Buffered | 53.4 · 1,440 | 49.1 · 1,407 | 52.5 · 1,462 | 51.6 · 1,410 |
| Directory only | 180.5 · 723 | 185.5 · 782 | 179.9 · 662 | 170.1 · 640 |
| Random, 96 pages | 358.1 · 812 | 363.9 · 661 | 108.4 · 1,484 | **0.021 · 2,619** |
| Frequency check, 96 | 366.6 · 736 | 364.4 · 673 | 331.0 · 846 | 168.2 · 969 |
| Directory + random, 96 | 367.3 · 543 | 369.0 · 489 | 258.3 · 666 | 38.2 · 605 |
| Directory + frequency check, 96 | 368.7 · 607 | 369.1 · 408 | 367.1 · 684 | 243.1 · 897 |
| Directory + frequency check, 24 | 369.2 · 461 | 368.1 · 502 | 364.9 · 712 | 183.3 · 832 |

Stable hits stay in one 4,096-key band. Shift moves hits to a disjoint
band at the phase boundary. Skew draws about 15/16 of hits from the
first band and 1/16 uniformly. Uniform draws every hit across all
keys. The same out-of-range miss rule applies to all four workloads.
See the [client patch](client.patch). A matched seed gives the same
per-stream sequences. The number of generated requests depends on
available window slots and pacing.

**On uniform traffic**, adding the frequency check alone reduced advice
from 13.72 to 0.00031 operations per completed GET. It deliberately
accepted more buffered reads. The measured median of **21.25 GETs/s**
for unfiltered random replacement includes the generator's backoff.
The raw storage capacity remains a separate question.
With the directory, frequency-checked hints improved throughput, but
the plain directory had a lower answer p99 on this workload. Small
p99 with a low send rate can hide lost demand.

**On shifting traffic**, the directory reduced the initial hot set
from 94 to 23 eligible pages. The two bands together fit the 96-page
limit with the directory. Reducing the limit to 24 forced 22 replacements
at the median. The first 100 ms of the new phase still delivered
361k/s, versus 368k/s across the phase. These bands are deliberately
simple. A uniform workload, a larger table chain or a different key
distribution can change the tradeoff.

The limit is a count of pages eligible for direct use. Page cache,
page-table entries and memory occupied by metadata are different
quantities. This distinction matters in the reclaim experiment below.

## Two clients

One client sends a GET for key 65,536. This misses after searching
all eight tables. About 19 µs later another connection asks for key 0.
That hit needs only the first table and the first 4 KiB value. The
observer checks residency after validation. The servers use the normal
700 µs admission target. Both replies have to be complete and correct.

### Can the worker advance another search?

In the [native test](results/cold.csv) on the first implementation,
evicting the 224 interior index pages of the seven later tables gave
both readers the same 140 KiB median storage read volume. The two
cold-miss medians were 11.25 ms buffered and 12.17 ms with the first
pages locked. The **other client** had 501 and 118 µs p99 respectively.
It missed zero deadlines in either set of 100 pairs. Both readers can
submit an asynchronous read and continue. With the index fully locked,
all index accesses stay warm by construction. Its warm-control hot p99
was 104 µs. [All 600 native pairs](results/pairs.csv) include an
additional condition with seven whole indexes cold.

### What if a ready bit outlives its page?

In a storage-backed guest, the supervisor evicted **all 231 index
pages** of the seven later tables. It kept the first table and all
record data warm. This time it compared two initial states for the
same advisory reader. In the known-cold case, those pages had no ready
bit. In the stale case, three earlier misses had populated the 48
search pages, then the supervisor reclaimed the later indexes behind
the server's back. No live client or server code was patched.

| Reader | Hot p50 | Hot p99 | Hot over 2 ms | Miss p50 | Query major faults |
| --- | ---: | ---: | ---: | ---: | ---: |
| Buffered Rust | 134 µs | 351 µs | 0/120 | 3.61 ms | 0 |
| Advisory, known cold | 129 µs | 335 µs | 0/120 | 3.64 ms | 0 |
| Advisory, stale | 3,913 µs | 14,794 µs | 120/120 | 3.91 ms | 840 |
| eBPF | 3,548 µs | 6,590 µs | 120/120 | 3.57 ms | 0 |
| Advisory, still warm | 115 µs | 228 µs | 0/120 | 0.12 ms | 0 |

Every cold pair caused **seven guest device reads totaling 924 KiB**.
A stale bit caused seven major faults on the query thread per pair.
The eBPF driver had no query-thread major faults. It waits for the
whole group to finish before it can dispatch another search. In both
cases a single slow lookup delayed the unrelated hit. The buffered and
known-cold advisory paths returned the hot answer first in all 120
pairs each. This experiment
forces reclaim. It gives no estimate of how frequently the problem
will arise naturally. See [guest counters](results/flash.csv).

### Does sharing a batch explain the delay?

The first eBPF test put both searches in one call on every trial.
Three more boots varied the send gap while keeping the initial state
and keys fixed. The 24 warmup searches each completed before the next
began. Subtracting them from `bpf_enters` gives the number of calls
for the pair. We also checked the maximum group size.

| Reader | Median send gap | One call | Hot p50 | Hot p99 | Hot over 2 ms | Miss p50 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Buffered Rust | 19.7 µs | — | 131 µs | 382 µs | 0/120 | 6.30 ms |
| eBPF | 19.7 µs | 120/120 | 3,536 µs | 10,726 µs | 120/120 | 3.55 ms |
| Buffered Rust | 500.7 µs | — | 133 µs | 418 µs | 0/120 | 5.52 ms |
| eBPF | 500.6 µs | 4/120 | 3,067 µs | 11,738 µs | 120/120 | 3.56 ms |

At the longer gap, **all 116 eBPF hits in separate calls were late**.
The hot client waited about 3.06 ms at the median in those trials.
All 480 pairs did the same seven reads totaling 924 KiB and had zero
query-thread major faults. Even though the eBPF miss itself often
finished faster, the buffered worker could finish another lookup while
waiting on it. The first concern is the [synchronous search call](../../src/server/worker/ebpf.rs).
Smaller groups alone would still leave the worker unable to dispatch
new arrivals during a cold read. The next eBPF experiment should let
the worker regain control when all active searches are waiting on I/O
and deliver completed results without draining the entire group.

## Cold storage

This is a **latency diagnostic**, separate from the throughput test.
Each burst uses a fixed set of distinct, randomly permuted keys, one
outstanding GET per independent persistent TCP connection. All are
hits. The runner resets the file-cache state between bursts. It
checks that **zero** snapshot pages are resident for buffered Rust,
eBPF and the directory, and that **only the 264 index pages** are
resident for the locked reader. The directory retains its 6,976 bytes
of heap metadata. Each warm control starts with all 66,057 pages
resident and had zero measured device reads.

The guest used 16 pinned vCPUs, the same five server roles as the host
and one issuing thread on vCPU 10. Its virtio device used a private
read-only ext4 image on local NVMe. The host opened the image with
direct I/O. The guest used ordinary buffered file access. The
[per-boot checks](results/boots.csv) record guest block reads during
bursts and host QEMU reads including setup. This measures an actual
storage path under virtualization. The device may cache data.

| In flight | Reader | p50 ms | p99 ms | Over 2 ms | Guest reads/burst | KiB/burst |
| ---: | --- | ---: | ---: | ---: | ---: | ---: |
| 1 | Rust | 2.96 | 7.56 | 72.4% | 26.4 | 154 |
| 1 | eBPF | 3.06 | 6.33 | 71.9% | 26.4 | 154 |
| 1 | Directory | 1.12 | 7.28 | 6.3% | 6.3 | 36 |
| 1 | Locked | 0.51 | 1.14 | 0% | 1.9 | 19 |
| 16 | Rust | 3.46 | 7.13 | 80.8% | 162.9 | 1,064 |
| 16 | eBPF | 6.24 | 11.21 | 100% | 163.7 | 1,096 |
| 16 | Directory | 1.77 | 3.24 | 35.8% | 78.7 | 557 |
| 16 | Locked | 0.82 | 1.66 | 0.85% | 30.9 | 133 |
| 64 | Rust | 4.96 | 12.93 | 93.7% | 337.7 | 4,395 |
| 64 | eBPF | 11.29 | 22.18 | 100% | 327.0 | 4,528 |
| 64 | Directory | 3.39 | 6.93 | 79.0% | 197.6 | 4,216 |
| 64 | Locked | 1.39 | 2.08 | 1.16% | 123.8 | 517 |

Each cell uses 192 bursts across three boots. Latency percentiles pool
individual replies. Variation between boots matters. At width 16 the
locked reader had p99s of 1.97, 1.40 and 4.97 ms in successive boots.
The pooled 1.66 ms does not guarantee a 2 ms tail on another run.
Device counts are means including readahead.
A single-stream p99 is the second slowest observation. The [CSV](results/flash.csv)
includes warm controls, issue span, time to last reply and logical
page counts. The generator sends the burst, then polls all sockets.
It times each GET from its write until its full frame is read and
checks all bytes after timing. At width 64, issuing the requests itself
takes around 0.3 ms. The runner uses a 50 ms **server mean** target to
keep admission from censoring service times. All requests completed.
The 2 ms **client deadline** still determines lateness. No pacing or
retries intervene. These are independent bursts with reset time outside
the measurement. They cannot be converted directly to sustained GET/s.

At width one, eBPF and Rust did the same device work and gave similar
medians. At width 16 the eBPF driver averaged 8.26 searches per enter.
At 64 it averaged 12.84. Even with almost the same number of device
operations, it took much longer to return the median answer. The
two-client test isolates a plausible cause. Completing a group before
returning prevents the worker from issuing newly arrived work or
forwarding an early result while a cold read is outstanding. Another
contributor could be how each driver schedules competing reads. These
trials do not attribute all of the difference to one cause.

## Workload and checks

* One Ryzen 9 5900HX host, Linux 7.3.0-27-generic, local ext4 on
  NVMe. This is loopback, with load generation on the same machine.
  Clients and servers use disjoint physical cores. The host was not
  reserved exclusively for benchmarking. Paired seeds and shuffled
  order help control variation.
* The native server pins the receiver to CPU 0, query worker to 2
  and writers to 4, 6 and 8. Redis 8.0.5 uses the same five logical
  CPUs, with commands on 2 and four I/O threads. Each Redis instance
  starts empty, loads the same generated keys and values and disables
  persistence. The comparison uses the same generator with a RESP
  adapter. Six generator threads drive 128 persistent connections.
* Each virtual client has its own window, capped at 16 live requests.
  Writes never combine different connections. Clients generate work
  only when their window permits it. The ceiling limits attempts.
  Client refusals, unissued demand and silently refused GETs reduce
  measured throughput. The deadline is 2 ms. A late answer is counted
  once, and the answer p99 includes all verified replies, even late
  ones. See [client timing](../../DESIGN.md#what-the-client-measures).
* Every twentieth attempt per stream misses just above the largest key.
  The remaining queries hit 4 KiB values. The file has eight equal
  tables. Table number is the numeric key modulo eight. A newer
  table often spans the target key even when the hit is in an older
  one. A directory can rule out all tables for these deliberately
  out-of-range misses. In-range misses still require probes. The
  [collision tests](../../src/server/worker/fences.rs) cover all gaps
  in a four-page table with identical prefixes.
* Each result uses the second phase of two equal-length phases.
  Per-thread CPU samples cover that phase except the first and last
  100 ms. Thread percentages include polling. Logical
  reads, page visits and advice counts include the warmup because
  they come from server shutdown counters. The read-byte counter
  covers process I/O from before client startup to the last CPU sample.
  Raw data includes late, unanswered and locally rejected counts.
* The [trial checker](bench.py) reconciles every sent request with the
  clients and servers, validates reader settings, CPU affinity, lock
  sizes, ring counts, advice, errors and returned credits. The [guest
  verifier](verify_flash.py) additionally checks storage state. The
  [archive](results/measurements.zip) preserves the experiment plans
  and per-trial data, including the poorly performing policies.
