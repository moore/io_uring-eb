# Where the extra GETs go at higher demand

[Explore 72 schedules](report.html) · [Medians](summary.csv) ·
[216 trials](trials.csv) · [Paired comparisons](pairs.csv) ·
[Burst states](periods.csv) · [Workload controls](workloads.csv) ·
[Reproduce](../REPRODUCE.md)

**At 1M scheduled GETs/s the locked mmap reader delivered 353,028
timely GETs/s with a 758 µs reply p99.** That is within 1% of the
[earlier paced result](#was-there-an-mmap-regression). The small page
directory was in RAM in both tests. At a mean of 200k/s, there was too
little demand between bursts to sustain that rate.

Redis answered more requests within the deadline, reaching 422,726/s
at 1M. The current buffered eBPF search leveled off near 61k/s. The
generator itself missed many opportunities at high loads. These results
describe the full client and server running together on warm data.

## Throughput and latency

Each cell shows **timely GETs/s · share of scheduled demand answered
within 2 ms · reply p99 in µs**. Each number is the median across 12
schedules. A verified hit or miss counts as a reply. Latency starts
at scheduled arrival and includes late replies. Unsent and unanswered
GETs reduce coverage and have no reply latency.

| Mean GETs/s | mmap | eBPF | Redis |
| ---: | ---: | ---: | ---: |
| 200,000 | 167,954 · 85.83% · 783 | 52,475 · 26.75% · 1,241 | 180,281 · 93.88% · 1,237 |
| 300,000 | 206,601 · 70.24% · 812 | 58,163 · 19.78% · 1,292 | 232,831 · 78.72% · 1,768 |
| 400,000 | 241,996 · 61.32% · 798 | 60,470 · 15.38% · 1,317 | 266,501 · 68.51% · 1,776 |
| 500,000 | 278,332 · 56.56% · 775 | 61,085 · 12.38% · 1,320 | 305,075 · 61.71% · 1,795 |
| 700,000 | 333,042 · 48.25% · 770 | 61,461 · 8.91% · 1,221 | 367,364 · 53.39% · 1,798 |
| 1,000,000 | 353,028 · 36.22% · 758 | 60,996 · 6.16% · 1,108 | 422,726 · 43.43% · 1,795 |

From 300k through 1M, Redis delivered more timely replies in all 60
matched comparisons with mmap. Mmap had the lower reply p99 in all 60.
At 1M, the median paired differences favored Redis by 69,313 timely
GETs/s and mmap by 1,040 µs at p99. Mmap served a different subset of requests.
The lower p99 comes with lower coverage.

We repeated the [first comparison](../README.md) at 200k/s. With the
same binaries and demand schedules, mmap went from 161,490 to 167,954/s
and Redis from 184,842 to 180,281/s across boots. All comparisons above
use the new 200k/s measurement. The variation matters when interpreting
small differences.

## Why the rate matters

With [combined demand](../../../../docs/demand.md), the background
offers half the nominal mean and a burst offers 2.5 times the mean.
Bursts last 5 ms on average and the intervals between them average
15 ms. Raising the mean from 200k to 700k increases the background
from 100k to 350k/s. That alone is close to the throughput of the
earlier paced mmap tests.

The pairs below give **GETs/s between bursts / GETs/s during bursts**.
Demand shows the two nominal rates. Each backend column counts timely
replies, grouped by the scheduled arrival of the GET. A GET scheduled
during a burst still belongs to that burst if its reply arrives later.
We pool the 12 runs and divide each count by the seconds in that state.

| Mean GETs/s | Demand between / during | mmap | eBPF | Redis |
| ---: | ---: | ---: | ---: | ---: |
| 200,000 | 100,000 / 500,000 | 99,501 / 380,476 | 49,075 / 60,502 | 98,563 / 438,356 |
| 300,000 | 150,000 / 750,000 | 147,601 / 378,080 | 56,319 / 59,483 | 149,444 / 482,164 |
| 400,000 | 200,000 / 1,000,000 | 193,996 / 371,583 | 58,699 / 59,793 | 198,690 / 481,576 |
| 500,000 | 250,000 / 1,250,000 | 240,265 / 379,294 | 60,819 / 61,142 | 246,746 / 481,479 |
| 700,000 | 350,000 / 1,750,000 | 316,967 / 376,586 | 61,070 / 61,057 | 333,796 / 468,346 |
| 1,000,000 | 500,000 / 2,500,000 | 350,590 / 359,604 | 60,904 / 61,169 | 414,590 / 450,811 |

**Between bursts, mmap went from 99,501 to 316,967 timely GETs/s**
as mean demand rose from 200k to 700k. During bursts it stayed close to
380k/s. Already at the 200k/s setting a burst asked for 500k/s.

Whole milliseconds between bursts accounted for 70.71% of measured
time, whole burst milliseconds for 20.11% and transition milliseconds
for 9.18%. The timing was identical at each load. Dividing each state's
change in timely replies by the full 24 measured seconds gives the
[contribution to mean throughput](periods.csv). For mmap, those
contributions from 200k to 700k were +153,766/s between bursts,
−782/s during bursts and +10,348/s in transitions. Thus **94% of the
gain came between bursts**. This calculation uses the arithmetic mean
so that all contributions add up.

At 1M, even the background asks for 500k/s. Mmap then delivered
351k/s between bursts and 360k/s during them. Going from 700k to 1M
raised the median rate of timely replies by only about 20k/s. It also
lowered the share of demand met on time from 48% to 36%.

## Which GETs reached the server?

The generator checks whether it can start an opportunity on time
before checking the client's send window, backoff and remaining
budget. A late generator skips that opportunity. A client with no room
also skips the opportunity. Neither sends a request later.

These are medians per column. **Timely / sent** uses only GETs that
reached TCP. The other percentages use all scheduled opportunities.
Other gates here were client budget checks. A timeout is a sent GET
with a late or missing answer.

| Mean/s | Backend | Sent/s | Timely / sent | Generator late | Window full | Backoff | Other gates | Timed out |
| ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 200,000 | mmap | 168,322 | 99.76% | 2.16% | 11.51% | 0.30% | 0.00% | 0.21% |
| 200,000 | eBPF | 53,690 | 97.77% | 0.00% | 28.61% | 44.26% | 0.00% | 0.61% |
| 200,000 | Redis | 180,582 | 99.85% | 5.86% | 0.04% | 0.00% | 0.00% | 0.14% |
| 700,000 | mmap | 334,104 | 99.69% | 20.70% | 28.56% | 2.41% | 0.00% | 0.15% |
| 700,000 | eBPF | 62,703 | 97.95% | 0.17% | 34.76% | 56.31% | 0.00% | 0.19% |
| 700,000 | Redis | 369,310 | 99.53% | 35.94% | 9.48% | 0.00% | 1.08% | 0.26% |
| 1,000,000 | mmap | 354,132 | 99.69% | 31.50% | 28.18% | 3.51% | 0.00% | 0.11% |
| 1,000,000 | eBPF | 62,367 | 97.90% | 0.49% | 31.23% | 62.06% | 0.00% | 0.13% |
| 1,000,000 | Redis | 424,763 | 99.54% | 46.08% | 10.17% | 0.00% | 0.22% | 0.20% |

At 1M the median realized demand was 986,316/s. Mmap's clients sent
354,132/s and received 99.69% of those answers on time. The generator
missed its 50 µs dispatch allowance or ran out of time on 31.50% of
all opportunities. On Redis, that share was 46.08%. During whole burst
milliseconds the medians rose to 49.30% and 68.21% respectively.
Because the generator checks lateness first, some of those opportunities
could also have hit a full window. We cannot count them as server
refusals or infer how many would have succeeded with a faster driver.

For eBPF, generator misses stayed below 1% at all six rates by median.
At 1M the clients skipped 62% of scheduled demand during backoff and
31% because a window was full. The eBPF query thread occupied almost
one logical CPU and visited about 24 index pages per completed GET.
The mmap query thread occupied a similar amount of CPU while visiting
about 4.28 pages per GET. Its receiver was at 98% and the three writers
together at 176%. CPU time includes polling. These numbers alone cannot
identify the limiting stage. The earlier [reader controls](../README.md#is-mmap-faster-because-of-the-directory)
separate the effects of the directory and mapped access.

For a follow-up measurement of warm mmap throughput, 700k/s with
combined demand reproduces much of the earlier throughput while
preserving visible burst and recovery intervals. The 1M point shows
what happens under near-continuous overload. To compare server
capacity directly, the generator would need to sustain the bursts
with fewer late launches.

## Was there an mmap regression?

The small [page directory](../../../../src/server/worker/fences.rs)
lives on the Rust heap. It used 6,976 bytes for table metadata, vectors
and boundary keys, excluding allocator overhead. It is separate from
the 1,056 KiB of [mapped index pages](../../../../src/server/worker/mapped.rs)
locked with `mlock`. The directory itself has no separate memory lock.
In the native replay, both the locked memory and resident snapshot
mapping measured exactly 1,056 KiB in each trial. Full-key probes and
values still go through `io_uring`.

We repeated the earlier 700k/s paced ceiling with the **current
server and the original client**. Then we changed the environment,
client, rate and arrival pattern in separate steps. The table uses the
same 65,536-key fixture size and 128 connections. All rows use locked
mmap with the directory. The first row comes from the
[earlier study](../../../index-residency/README.md#final-release-comparison).
The other six rows are [fresh measurements](workloads.csv), five per row.

| Environment | Server | Client | Demand | Rate/s | Timely GETs/s | Reply p99 µs |
| --- | --- | --- | --- | ---: | ---: | ---: |
| Native | Earlier | Original | Paced | 700,000 | 353,821 | 820 |
| Native | Current | Original | Paced | 700,000 | 368,482 | 733 |
| KVM | Current | Original | Paced | 700,000 | 361,896 | 668 |
| KVM | Current | Current | Paced | 700,000 | 363,677 | 744 |
| KVM | Current | Current | Paced | 200,000 | 200,000 | 59 |
| KVM | Current | Current | Poisson | 200,000 | 199,783 | 108 |
| KVM | Current | Current | Combined | 200,000 | 168,422 | 797 |

The current server reproduced the earlier throughput under the
earlier test. These small differences between runs do not establish
that the server got faster. With the current KVM client, combined
demand at 700k/s delivered 333,042 timely GETs/s, 8.4% below the
363,677/s paced result. The two tests use different numbers of runs
and different ways of handling backpressure.

At 200k/s, the most direct comparison is
Poisson against combined. Both use the independent generator and its
50 µs launch allowance, with the same nominal mean and key seed.
The shared rate changes make a substantial difference.

The paced rate is a ceiling. Backpressure can defer new demand, and
the latency clock starts at submission. Independent schedules count all
opportunities, including those skipped during backoff, and the latency
clock starts at the scheduled arrival. The paced and independent
latencies therefore have different start points. The older paced
client also used 100 ms reporting bins and key seeds 59100–59104.
Independent trials used 1 ms bins, key seed 42 and arrival seeds
60100–60104. The 200k/s controls were independent repetitions with
five seeds. The main comparison above uses twelve.

## Method and scope

Each backend uses the [same settings as the first comparison](../README.md#what-ran).
Both LSM servers and Redis use the same release binaries in both sweeps.
Each trial starts a fresh server and runs a 2 s warmup followed by 2 s
of measurement over TCP loopback. The file is warm in a RAM-backed
ext4 filesystem. Redis keeps the same keys and values in memory.
These data do not predict cold-storage performance.

The 200k/s through 700k/s loads share a KVM boot, with the order
shuffled within each seed. The 200k/s point is a fresh run.
We added 1M/s in another boot so the background alone would offer
500k/s. All six loads use the same kernel, executable digests, CPU
assignments, 128 connections and six generator threads. All six
backend orders occur twice at each load. Every scheduled arrival
targets a specific connection and opportunity ordinal. Each backend
faces the same demand within its group, while feedback determines
which requests make it to TCP.

Arrival seeds 60100–60111 control the random arrival schedule.
A separate random stream controls the shared burst state. We checked
that every seed produced the same ON time in every millisecond across
rates. We also regenerated each schedule with one thread and verified
the fingerprint, per-connection counts and individual millisecond bins.
The controller, 16-request per-connection ceiling and 2 ms deadline
are unchanged. Each send starts one GET. No retries or timed writes
were added.
