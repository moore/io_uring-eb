# First experiment · December 26, 2026

For fresh measurements against Redis and a file-backed LMDB adapter, see the
[database comparison](COMPARISON.md).

**At 60,000 offered GETs/s, allowing four queued or active requests per
connection delivered 44,833 correct replies/s before the 2 ms deadline.
Allowing sixteen delivered 822/s.** The request sequence, record sizes,
deadlines and other resource limits were the same.

The smaller limit protected useful work by shedding earlier. It did not keep
goodput perfectly flat. At a sustained 100,000 offered GETs/s it retained
about 86% of the peak observed in the rate sweep. About 60% of clients'
requests timed out at that load. These are measurements of one userspace
worker on loopback.

## Offered load and useful work

Each point is the median of three runs. Goodput counts verified on-time hits
and correct misses. Timeout rate uses all scheduled GETs as its denominator.
Latency percentiles include only on-time results. The 100k row shows the first
two seconds at that load. The next two seconds delivered 39,915 versus 620
on-time GETs/s.

| Offered GETs/s | Goodput, limit 4 | Goodput, limit 16 | Timeout, limit 4 | Timeout, limit 16 | p99, limit 4 | p99, limit 16 |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 20,000 | 19,999.5 | 20,000 | 0.003% | 0.00% | 113 µs | 112 µs |
| 35,000 | 35,000 | 35,000 | 0.00% | 0.00% | 342 µs | 446 µs |
| 45,000 | 44,871.5 | 42,949 | 0.29% | 4.56% | 778 µs | 1,501 µs |
| 50,000 | 46,225 | 1,930.5 | 7.55% | 96.14% | 857 µs | 1,999 µs |
| 60,000 | 44,833 | 821.5 | 25.28% | 98.63% | 929 µs | 1,999 µs |
| 80,000 | 42,254.5 | 747.5 | 47.18% | 99.07% | 1,010 µs | 1,999 µs |
| 100,000 | 39,834.5 | 632.5 | 60.17% | 99.37% | 1,182 µs | 1,998 µs |

![Goodput, p99 among timely responses, and timeout rate for server limits of 4 and 16](results/initial/sweep.svg)

### Where the budget went

At 60k/s the three runs delivered **44,108.5–45,390** timely GETs/s with
the smaller limit, versus **788–849.5** with the larger limit. The successful
record bodies tell an even stronger story. Only 5% of scheduled lookups were
absent, yet most timely responses at the larger limit were misses.

| 60k/s measurement | Limit 4 | Limit 16 |
| --- | ---: | ---: |
| On-time record hits/s | 42,275 | 67.5 |
| Useful body MiB/s | 165.14 | 0.26 |
| On-time p50 / p99.9 | 732 / 994 µs | 1,929 / 2,000 µs |
| Client-observed late replies as share of starts | 0.00% | 44.63% |
| Mean time in the server FIFO | 37 µs | 999 µs |
| Mean dispatch-to-completion time for sent hits | 620 µs | 1,095 µs |
| Admitted/s | 44,834 | 55,582 |
| Drops at capacity/s | 15,164 | 4,418 |
| Suppressed after dispatch but before output/s | 0 | 27,928 |
| Pipes discarded with residual data/s | 0 | 27,611 |

The server estimated 5 µs of queue wait and 30 µs of service. These fixed
estimates were too optimistic under load. With sixteen slots per stream,
the queue alone consumed about half the deadline. Many reads then filled a
pipe only for the server to discard it, and many sent replies arrived late.
Replacing nonempty pipes also costs work. This run cannot separate that cost
from queueing and worker scheduling.

Each row uses the median of its own measurement. The 2,000 µs p99.9 rounds
up from just below the deadline. Server counters use the
closest 100 ms samples to phase boundaries. Their clock and population differ
from the client start cohorts. A server completion cannot establish that the
client received a timely reply.

### Recovery and bounds

The load fell from 100k/s to 20k/s at 18 seconds. Recovery required two
consecutive 100 ms intervals meeting the [predefined goodput, p99 and
backlog thresholds](scripts/PLAN.md). The four-slot runs confirmed recovery
after 300, 200 and 200 ms. The sixteen-slot runs all confirmed it after
300 ms. This test cannot resolve recovery faster than 200 ms.

![Timeline of offered and timely GETs with matching queued and active counts](results/initial/recovery.svg)

Across the six rate sweeps, the four-slot runs used at most 32 queued
requests, 31 concurrent read batches and 32 pipes. With sixteen slots, the
maxima were 96, 32 and 64 respectively. Limits were 128, 32 and 64. All
servers finished with zero queued work, active transfers, read reservations
and outbound bytes, and all 64 pipes available.

## Other comparisons

**Window-limited clients.** At four outstanding GETs per client, the two
server limits both delivered about 48.9k timely GETs/s. Increasing the client
window to 16 produced 86,824 offered and 42,013 timely GETs/s with the smaller
server limit. With the larger limit it produced 63,824 offered and 1,433
timely GETs/s. A timeout holds a slot, so identical windows can produce
different offered loads. The fixed-rate sweep above controls for that effect.

**Full linked transfers.** With exactly one outstanding request per stream,
the file-to-pipe, header and pipe-to-socket chain delivered **50,786.5 GETs/s**
versus **42,783.5** with the first splice submitted independently, an 18.7%
increase. These are medians of two measured seconds per repetition after
warmup. Neither mode timed out in those intervals. A full chain reserves the
stream while the file read is pending. Independent fills remain essential
when a later ready response must pass a stalled read.

**Storage.** The matched 512 MiB fixture runs used 4 KiB records and a
four-request limit. The table averages the two consecutive 500 ms steps at
60k/s within each repetition, then takes the median across repetitions.

| Initial file residency | Final residency | Partition reads during 3 s | On-time GETs/s at 60k |
| ---: | ---: | ---: | ---: |
| 0% | 36.9% | 189.1 MiB | 29,741 |
| 50% | 70.2% | 103.6 MiB | 35,338 |
| 100% | 100% | 0 MiB | 44,295 |

The fixture warmed up during the test. Residency measures pages in memory.
Individual cache hits were not instrumented. Partition counters include other
host activity.

**Record size and popularity.** At 60k/s in separate resident runs, 512 B,
4 KiB and 16 KiB records delivered 45,967, 44,979 and 42,632 timely GETs/s
respectively. Directing 80% of the non-miss draws to the first 1% of the
4 KiB keys delivered 45,046/s. The small change in that last comparison
does not establish a benefit from skew.

## What limit would I use?

For this eight-stream workload with a 2 ms budget, start with
`--per-connection 4`. In the follow-up, four and eight slots delivered
similar goodput at 60k/s, but four kept the p99 of timely responses at
1.02 ms versus 1.67 ms. Two slots traded a little more throughput for a
537 µs p99.

The follow-up crossed three deadlines with five server limits. Each cell is
the median number of verified on-time GETs/s in three separate one-second
steps. This shorter schedule is separate from the main sweep above.

| Deadline | Offered/s | Limit 1 | Limit 2 | Limit 4 | Limit 8 | Limit 16 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 500 µs | 60,000 | 38,042 | 40,699 | 2,665 | 515 | 459 |
| 500 µs | 100,000 | 29,775 | 19,007 | 783 | 38 | 10 |
| 2 ms | 60,000 | 38,028 | 42,976 | 44,487 | 44,624 | 1,051 |
| 2 ms | 100,000 | 31,223 | 38,843 | 39,652 | 39,633 | 736 |
| 10 ms | 60,000 | 38,126 | 43,024 | 44,516 | 44,811 | 44,355 |
| 10 ms | 100,000 | 31,151 | 38,704 | 39,621 | 39,793 | 38,318 |

At 500 µs the highest measured goodput came from two slots at 60k/s and
one at 100k/s. At 10 ms the wider limits had enough time to finish most
admitted work. These are observations from one host. The [feedback
experiment](ADMISSION.md) compares fixed limits with a shared limit that
adapts to measured time in the queue and in service.

## Test conditions and verification

- The recorded release build ran as UID 1000 on Ubuntu with Linux
  `7.0.0-44-generic`, ext4 and NVMe storage. The CPU was an AMD Ryzen 9
  5900HX. The reactor used logical CPU 4 and the client used CPU 8 on a
  separate physical core. Kernel workers handled asynchronous splice work.
  No root access, extra capabilities or system setting changes were required.
- Eight persistent loopback TCP streams shared one FIFO. The main fixture
  held 4,096 immutable 4 KiB records, fully resident in the page cache.
  Every twentieth request was absent. The remaining keys were uniform unless
  varied. Each fixed-rate deadline began at its scheduled start. The client
  regenerated and compared the expected bodies, including late replies.
- Three paired repetitions used seeds 42–44. The second reversed case order.
  Each main rate step lasted 2 s. The first 2 s were warmup. Same-stream
  output was serialized, with independent file reads in all pipelined tests.
- All 6,360,000 scheduled GETs in the six main sweeps were sent. The highest
  per-phase p99 generator lag was 98 µs. At and above 50k/s, server process
  CPU time was about one CPU-second per second. The busy-polling generator
  consumed another core. At limit four, median whole-run loopback traffic
  was 137 MiB/s, including requests and transport overhead. No physical
  network was exercised. Kernel copy counts and kernel worker costs were
  not isolated.
- The 45 initial runs sent 16,178,298 requests. All 10,516,136 complete
  frames matched the client's checks, including 1,087,433 late replies.
  No I/O or protocol errors were observed. Capacity shedding was silent.
  The explicit rejection path was exercised in a correctness test.
- The 45 follow-up runs scheduled 10,800,000 requests. The generator left
  95 unsent during warmup, counted as timeouts. Across all 90 runs the
  server counted 17,184,673 completed frames, exactly matching the client's
  verified replies. Of those, 1,611,446 arrived late.
- Nine portable tests and seven live integration tests passed. The live
  tests covered gated out-of-order completion, exact file ranges, an
  unaligned splice that broke a link, partial headers, empty and multi-chunk
  hits, misses, admission, expired data, backpressure and disconnection.
  The sandbox denied ring setup. Live tests and measurements ran in the
  ordinary host account outside it.
- The kernel's BTF data lacked `io_uring_bpf_ops`,
  `bpf_io_uring_get_region` and `bpf_io_uring_submit_sqes`. Unprivileged BPF
  was disabled. No eBPF attachment or executor comparison was attempted.
  The experiment establishes feasibility and performance for the userspace
  path on this host only.

See the [build and run instructions](README.md), [measurement plan](scripts/PLAN.md),
[CSV definitions](results/README.md), [initial summaries](results/initial/summary.csv)
and [limit sweep summaries](results/limits/summary.csv). The directories
also contain per-repetition data, 100 ms traces and the build digest.
