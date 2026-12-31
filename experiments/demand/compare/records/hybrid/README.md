# Reading the first copy and mapping the next

The [native follow-up](../native/README.md) compares these readers
with direct mmap on the host and tests how one cold request affects
other clients. The results below were collected in KVM.

**The buffered first read helped during startup.** With a locked
index and a directory, the change delivered 5.1% more timely replies
at 700k GETs/s offered over the first two seconds. In the following
two seconds the difference was −0.05%. Both readers then satisfied
most hits with the same mapped loads.

**Cold starts showed fewer missed deadlines in both boots at 128 KiB
read-ahead.** At 32 connections the hybrid had fewer late replies in
35 of 36 matched trials. The full-run p99 varied enough that we cannot
count on meeting 2 ms at the 99th percentile.

[Offline interactive report](report.html) ·
[Matched TCP trials](trials.csv) · [Paired changes](pairs.csv) ·
[Queue trace](trace.csv) · [Fixed work](probe/summary.csv) ·
[Buffered index](buffered/summary.csv) · [Disk tests](storage/summary.csv) ·
[Reproduce](../../REPRODUCE.md#first-read-followed-by-mapped-reuse)

## What changed

The [temporary server](../../whole.patch) supports three strategies
for a matching eight-byte prefix. All check the full key and copy a
4 KiB value into the same type of pooled response frame.

| Reader | First candidate access | Subsequent accesses |
| --- | --- | --- |
| `reuse` (then the Rust default) | Submit `MADV_POPULATE_READ` on the ring and use the mapped bytes on success | Use mmap |
| `hybrid` | Submit one buffered 4,112-byte read on the ring and use the returned buffer for this GET | Use mmap |
| `whole` | Submit one buffered 4,112-byte read and use the returned buffer | Issue the same read again |

The hybrid holds the row number in the lookup until the entire read
completes. It sets one bit for that table and row after checking the
key and record bounds. The first reply keeps the buffer until a frame
is available. It never touches the record mapping for that read.
Simultaneous first accesses can each issue a read before a bit is set.
Both reuse strategies trust a past success. Neither locks record pages.
Eviction can still stall the query worker on a later mapped load.

In this experiment the two buffered whole-record paths required the
fixed numeric fixture and an exact hit for every prefix match.
The current [warm policy](../../../../../docs/lsm.md#choose-the-lsm-reader)
also handles variable-sized candidates, prefix collisions, tombstones
and empty values.

## Warm TCP traffic with the index locked

The file is already cached when traffic starts. Each fresh server has
an empty history bitmap. Each load uses 12 independent arrival schedules
shared across the three readers. We rotated trial order and used the
[same bursty Poisson traffic](../README.md#what-the-tcp-trials-measure)
as the earlier study. A correct hit or miss counts as timely if received
within 2 ms of scheduled arrival. Answer p99 includes late replies.
Requests skipped by the generator or never answered have no latency
sample and reduce the fraction served.

The table shows the median **within-schedule** change from `reuse` to
`hybrid`. Positive throughput and negative p99 changes favor hybrid.
Each window contains both first and repeated accesses.

| Mean GETs/s | First 2 s, timely/s | First 2 s, p99 change | Next 2 s, timely/s | Next 2 s, p99 change |
| ---: | ---: | ---: | ---: | ---: |
| 100,000 | +0.95% | −64 µs | +0.00% | −3 µs |
| 200,000 | +4.51% | −107 µs | −0.16% | −1 µs |
| 700,000 | +5.14% | −191 µs | −0.05% | −3 µs |
| 1,000,000 | +6.68% | −131 µs | −0.19% | −6 µs |

At 700k/s, startup p99 improved in all 12 pairs and timely throughput
improved in 11. The [separate arm medians](summary.csv) went from
333,203 timely GETs/s at 383 µs p99 to 351,235 at 189 µs. The later
window gave 369,426 at 155 µs and 369,944 at 154 µs respectively.
Ratios between separate medians can differ from the paired result.
Always reading (`whole`) gave 367,869 at 1,022 µs in that later window.

At these overload rates the generator was itself a constraint. At
700k/s the hybrid missed the 50 µs launch allowance for 46.2% of the
second window's scheduled arrivals. It served 53.8% of all scheduled
arrivals within budget. The experiment measures this host and traffic
generator together. It cannot establish peak server capacity.

**Check on dispatch.** In the separate 700k/s trace, the hybrid served
65,539 hits from the buffer and 1,318,190 from mmap. None of the 65,539
ordinary reads went to `io-wq`. With `reuse`, all 65,548 populations
did. The counts cover both windows. Different backpressure changes which
requests make it onto the wire. No trace run contributes to the timings.

## Warm TCP traffic with the default index

The tested Rust version defaulted to ring reads without a directory.
Current [warm tables](../../../../../docs/lsm.md#rust-index-options)
lock the indexes and keep the page directory by default.
Here the record strategy matters even in the second two seconds.
At a mean 200k/s offered, the hybrid served 64.9% of its hits through
repeat mapped accesses over the full run. With the locked index and
directory at that load, it served 90.3% that way. The slower search
processes fewer keys in the same time. The second window should not
be treated as a fully warmed bitmap.

Each cell under a reader gives **timely GETs/s · answer p99 in µs** in
the second window. The rightmost changes are medians across the
12 [paired schedules](buffered/pairs.csv) at each rate.

| Mean GETs/s | `reuse` | `hybrid` | Change in timely/s | Change in p99 |
| ---: | ---: | ---: | ---: | ---: |
| 20,000 | 17,100 · 1,038 | 18,448 · 745 | +6.96% | −321 µs |
| 50,000 | 25,895 · 1,371 | 28,159 · 1,469 | +7.68% | +103 µs |
| 200,000 | 43,081 · 1,623 | 46,787 · 1,770 | +9.36% | +158 µs |

During startup, the paired timely throughput changes were +9.68%,
+15.83% and +20.49% respectively. The hybrid won on throughput in
all 36 startup pairs. At both higher loads it also increased p99 in
all 12 startup pairs and 11 of 12 later pairs. At 200k/s, the hybrid
served about 24% of scheduled demand on time in the later window.
Higher timely throughput can coexist with slower delivered replies.

The [buffered trace](buffered/trace.csv) saw no queued reads for
either reader on this warm file. All 58,911 populations in the
`reuse` arm went to workers. The hybrid issued 59,495 whole-record
reads and served the remaining 96,678 hits from the mapping.
Its total of 4,015,560 reads also includes all buffered index pages.

## Where the second lookup pays

The [fixed-work experiment](../../probe.py) isolates record delivery
without TCP, admission, bitmap checks or index traversal. Each process
starts with all 66,057 file pages in the guest cache and zero present
entries in its private mapping. It visits all 65,536 records in the
same shuffled order three times. Every operation copies the 4 KiB
value into a reply buffer. Each pass ends before the next one starts.

Cells give median elapsed **µs per hit** over eight schedules at each
batch size. The total is the median time per record for all three
visits, computed before rounding. Each group waits for all its completions.
The TCP service can interleave other lookups while it waits.

| Hits in flight | Method | First | Second | Third | Total |
| ---: | --- | ---: | ---: | ---: | ---: |
| 1 | `reuse` | 6.315 | 0.324 | 0.325 | 6.943 |
| 1 | `hybrid` | 1.695 | 0.545 | 0.321 | 2.565 |
| 8 | `reuse` | 2.275 | 0.303 | 0.292 | 2.872 |
| 8 | `hybrid` | 1.055 | 0.521 | 0.289 | 1.865 |
| 32 | `reuse` | 1.821 | 0.311 | 0.306 | 2.453 |
| 32 | `hybrid` | 1.026 | 0.544 | 0.320 | 1.884 |

After the hybrid's first sweep, **zero** record pages had present
page table entries in this mapping. The second sweep took a median
4,120 minor faults. With `reuse`, the same count occurred on the first
sweep. Both paths had every record mapped by the end of the second
sweep. There were no major faults. One fault can map neighboring cached
pages, consistent with Linux's [fault-around code](https://codebrowser.dev/linux/linux/mm/memory.c.html#5673).

The [direct mmap control](probe/summary.csv) at batch eight took
0.54 µs on first access and 0.30 µs on the second. That is attractive
when every page is already resident. It exposes the query thread to a
blocking storage fault from the first lookup if that assumption fails.

## What happens when the record pages start cold?

With 32 connections, hybrid cut first-pass p99 from 3.02 ms to
1.67 ms in the first boot. The fraction over 2 ms fell from 9.29% to 0.60%. Most
of the hybrid's late replies came from a single burst. The slowest
hybrid reply took 43.38 ms, compared with 5.01 ms for `reuse`.

These are [closed-loop tests](storage/summary.csv) on a read-only
ext4 image in KVM. For each of 12 seeds a fresh server starts with
just the 264 locked index pages in the guest cache. The client issues
one GET per connection, collects all replies, then starts the next
burst. It visits 512 distinct records and repeats the same order twice.
Each cell below covers **6,144 first visits**. We measure each TCP write
to complete reply, including late replies. Server admission uses a
50 ms target so we can observe delays past the 2 ms client budget.
All requests were answered and verified. This measures latency at fixed
concurrency. The earlier open workload measures timely throughput.

The first guest uses **128 KiB of disk read-ahead**, matching the host's
NVMe setting. The host uses direct I/O for the disk image. Device and
controller caches may still be warm. The last two columns are averages
from the guest block device over the entire first pass.

| Connections | Reader | p50 µs | p99 µs | Over 2 ms | Reads/GET | KiB/GET |
| ---: | --- | ---: | ---: | ---: | ---: | ---: |
| 1 | `reuse` | 320 | 936 | 8 | 1.70 | 33.0 |
| 1 | `reuse-random` | 315 | 900 | 13 | 1.99 | 8.0 |
| 1 | `hybrid` | 170 | 286 | 0 | 1.00 | 8.0 |
| 8 | `reuse` | 426 | 1,296 | 8 | 1.70 | 32.9 |
| 8 | `reuse-random` | 424 | 1,079 | 18 | 1.99 | 8.0 |
| 8 | `hybrid` | 303 | 914 | 8 | 1.00 | 8.0 |
| 32 | `reuse` | 989 | 3,017 | 571 | 1.70 | 32.7 |
| 32 | `reuse-random` | 1,024 | 2,162 | 117 | 1.99 | 8.0 |
| 32 | `hybrid` | 441 | 1,666 | 37 | 1.00 | 8.0 |
| 32 | `whole` | 431 | 1,154 | 6 | 1.00 | 8.0 |

The [random-access control](../../random.patch) applies `MADV_RANDOM`
once to the record mapping. This reduces the extra bytes read by the
[mmap read-ahead path](https://codebrowser.dev/linux/linux/mm/filemap.c.html#3321).
With 32 connections, both `hybrid` and `reuse-random` found both pages
absent for 99.43% of targets just before the burst. Both read about
8 KiB per hit. The buffered read covered the two pages with one guest
disk operation on average. The population needed almost two. The
latency advantage survived matching the read volume. These counters
cannot separate the cost of extra I/O from dispatch and fault handling.

In the [individual trials](storage/trials.csv), the first burst of
seed 63004 at width 32 took 43.17–43.38 ms for all 32 hybrid replies.
At width eight the first burst of seed 63010 took 42.60–42.65 ms for
all eight. The delays remain unexplained. Both `whole` and `hybrid`
perform the same I/O on first access. Treat small differences between
their first-pass results cautiously.

**Repeats.** The second and third passes read zero sectors in every arm.
At 32 connections the hybrid's second-pass p99 was 226 µs against
156 µs for `reuse`. By pass three both were 156 µs. The hybrid query
thread took 6,143 minor faults on pass two and zero on pass three.
The warm-start control at the same width gave 307 µs for hybrid and
616 µs for `reuse` on pass one. No test here forces eviction between
the buffered first read and the later mapped access.

### Does the cold result repeat?

We repeated the 32-connection test in a [fresh guest](repeat/summary.csv)
at 128 KiB read-ahead with the same 12 key orders followed by 12 new
orders. These results pool 12,288 first visits per reader.

| Reader | p50 µs | p99 µs | Max ms | Over 2 ms | Late fraction |
| --- | ---: | ---: | ---: | ---: | ---: |
| `reuse` | 982 | 3,200 | 47.77 | 1,191 | 9.69% |
| `reuse-random` | 1,026 | 2,031 | 43.99 | 132 | 1.07% |
| `hybrid` | 458 | 3,064 | 43.01 | 263 | 2.14% |
| `whole` | 456 | 1,713 | 3.26 | 79 | 0.64% |

Hybrid had fewer late replies than `reuse` in 23 of 24
[paired trials](repeat/trials.csv), and lower p99 in 22. The original
43 ms burst did not recur for seed 63004. Similar first-burst delays
occurred in `reuse`, `hybrid` and `reuse-random` on different seeds.
For hybrid, 229 of 263 late replies came from seed 63019 and another
32 from the first burst of seed 63020. The longer repeat confirms the
drop in median latency and overall deadline misses relative to `reuse`.
The size of the p99 gain varied, and `reuse-random` had fewer deadline
misses than hybrid in this repeat.

## How much does the virtual disk matter?

The [second boot](virtio/summary.csv) retained the virtual disk's
default **8 MiB** read-ahead. With `reuse` each 512-key sweep read
about 256 MiB of a 258 MiB file. By the time we issued each burst,
87.6% of targets at width 32 already had both pages in cache, up from
4.2% at 128 KiB read-ahead. The resulting low median conceals long
delays. Keep these results separate from the host-matched setting.

| First pass, 32 connections | p50 µs | p99 µs | Over 2 ms | KiB/GET |
| --- | ---: | ---: | ---: | ---: |
| `reuse` | 349 | 61,521 | 23.97% | 512.6 |
| `reuse-random` | 1,021 | 2,886 | 3.56% | 8.0 |
| `hybrid` | 455 | 3,611 | 3.74% | 8.0 |
| `whole` | 455 | 1,294 | 0.18% | 8.0 |

In this boot all 230 late hybrid replies at width 32 came from
[one seed](virtio/trials.csv), 63011. Hybrid had lower first-pass
p99 than `reuse-random` in 11 of 12 paired trials, yet a higher
p99 when pooling the individual replies. Pooling shows what clients
experienced across the runs. The pair count shows how often one
method won on the same key order.

## Decision

This experiment preceded the [native comparison](../native/README.md).
We kept `reuse` while the buffered first read was limited to a numeric
fixture. The gains largely disappear when both
readers serve most hits through mmap. For the buffered index, check the
trade-off between timely replies and answer p99 at the target load.
The current `warm` policy handles variable records and prefix
collisions. The effect of reclaiming previously read pages on other
clients remains open.
