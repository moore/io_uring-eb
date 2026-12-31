# mmap, eBPF and Redis under combined demand

For the current table policy, see the [native comparison of warm
uring-kv and Redis](warm-redis/README.md). The results below used
the earlier split reader in a KVM guest.

[Explore the 60 arrival schedules](report.html) · [Medians](summary.csv) ·
[180 trials](trials.csv) · [Paired differences](pairs.csv) ·
[Bursts](bursts.csv) · [Reproduce](REPRODUCE.md)

The [higher-rate follow-up](high/README.md) repeats 200k/s and raises
the mean to 1M/s. It also reruns the original paced test to explain
the throughput difference.

The [whole-record experiment](records/README.md) keeps the locked
index and page directory, then changes how Rust obtains the full key
and value. All mmap rows below use the original two-read record path
(`--lsm-records read`). The current `warm` policy reads the whole
candidate on its first visit and uses mmap on repeats.

**At a mean 100k GETs/s, mmap and Redis both answered about 99.9% of
scheduled demand within 2 ms.** The current eBPF reader answered 42.41%.
At 150k/s and 200k/s Redis delivered the most timely replies in all
12 pairs at each rate. At 200k/s mmap returned fewer answers with a
lower p99 in all 12 pairs.

## Results

Each cell gives **timely GETs/s · percentage of scheduled demand served
within 2 ms · answer p99 in µs**. Each number is a median across 12
schedules. A correct hit or miss counts as an answer. Latency runs from
scheduled arrival to full reply, including late replies. An unsent or
unanswered request counts against coverage and has no reply latency.

| Mean GETs/s | mmap | eBPF | Redis |
| ---: | ---: | ---: | ---: |
| 20,000 | 19,248 · 98.89% · 93 | 18,921 · 96.36% · 419 | 19,149 · 98.48% · 99 |
| 50,000 | 48,210 · 97.76% · 75 | 31,645 · 64.89% · 1,172 | 47,832 · 97.08% · 91 |
| 100,000 | 98,493 · 99.92% · 158 | 41,011 · 42.41% · 1,223 | 97,830 · 99.88% · 183 |
| 150,000 | 143,041 · 96.85% · 721 | 47,742 · 32.54% · 1,233 | 145,615 · 98.49% · 471 |
| 200,000 | 161,490 · 83.12% · 791 | 52,440 · 26.65% · 1,243 | 184,842 · 93.87% · 1,352 |

Because the actual number of opportunities varies by seed, subtracting
the throughput medians can be misleading. At 100k/s, the median
within-seed difference was only 29 timely GETs/s in favor of mmap.
At 200k/s the median gain for Redis was 19,666/s, or 9.95 percentage
points of scheduled demand. The gain ranged from 8.41 to 13.63 points.

The median hides occasional long backoffs. At 100k/s, mmap coverage
ranged from 92.34% to 99.94%. In the lowest run (seed 60109), 1,446
of 1,466 timeouts and 8,792 of 8,887 skips due to backoff fell in the
first 500 ms of measurement. Its answer p99 was still only 321 µs.
That run remains in every summary. These are short synthetic trials,
so these percentiles are unsuitable as production guarantees.

At 20k/s and 50k/s, every stream in all 72 runs peaked at one
outstanding GET. The [window growth rule](../../../src/client/adaptive.rs)
requires a nominal inter-arrival time shorter than the deadline.
With 128 connections that means more than 64,000 GETs/s. This helps
explain how coverage can improve at 100k/s despite higher demand.

## Where requests went at 200k/s

Each client reacts to its own replies and timeouts. The offered
schedule stays fixed across servers. The subset of GETs that reaches
TCP changes with congestion. At the highest load, the median schedule
contained 197,254.5 opportunities per second.

The third column counts timely replies as a share of sent GETs. All
other percentages use scheduled opportunities. Other client
gates include the budget estimate, shared cap and socket availability.
A timeout is a sent GET that was late or never answered. Columns are
separate medians and need not add up exactly.

| Backend | Sent/s | Timely / sent | Window full | Backoff | Other client gates | Generator late | Timed out |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| mmap | 161,908 | 99.75% | 14.30% | 0.41% | 0.00% | 1.42% | 0.21% |
| eBPF | 53,595 | 97.79% | 28.72% | 44.11% | 0.00% | 0.00% | 0.60% |
| Redis | 184,886 | 99.93% | 0.07% | 0.00% | 0.00% | 5.76% | 0.07% |

A short p99 and high success rate on sent GETs can coexist with a
large application shortfall. On mmap, windows filled during bursts.
On eBPF, backoff alone prevented about 44% of all opportunities.
Redis had a different limit. The generator missed its launch
allowance on 5.76% of scheduled GETs. These measurements compare the
whole systems under this demand model. They cannot establish a maximum
server throughput or predict what would happen if every GET were sent.

## During and after a burst

These percentages count timely answers against scheduled demand in
whole 1 ms bins inside each state. Bins containing a transition remain
in the overall results. At 200k/s the two states have nominal rates of
500k/s during a burst and 100k/s between bursts.

| Mean/s | Backend | During bursts | Between bursts |
| ---: | --- | ---: | ---: |
| 100,000 | mmap | 99.87% | 100.00% |
| 100,000 | eBPF | 24.05% | 67.92% |
| 100,000 | Redis | 99.81% | 100.00% |
| 150,000 | mmap | 94.56% | 99.93% |
| 150,000 | eBPF | 16.01% | 57.00% |
| 150,000 | Redis | 97.44% | 100.00% |
| 200,000 | mmap | 71.88% | 99.26% |
| 200,000 | eBPF | 12.09% | 49.15% |
| 200,000 | Redis | 89.56% | 99.99% |

At **100k/s mean**, demand falls from 250k to 50k/s after a burst.
The first three data columns below show timely coverage. The last
column counts opportunities skipped by the eBPF clients specifically
because backoff was active. Later bins come from longer quiet intervals.
The groups describe what followed bursts in the recorded traces. They
do not measure a fixed recovery time. Values shown as 100% are rounded.

| State | mmap | eBPF | Redis | eBPF in backoff |
| --- | ---: | ---: | ---: | ---: |
| In burst | 99.87% | 24.05% | 99.81% | 36.68% |
| OFF ms 1–2 | 100.00% | 58.82% | 100.00% | 35.81% |
| OFF ms 3–10 | 100.00% | 66.34% | 100.00% | 31.16% |
| OFF ms 11–20 | 100.00% | 68.82% | 100.00% | 28.61% |
| OFF ms 21 onward | 100.00% | 73.82% | 100.00% | 23.25% |

## Is mmap faster because of the directory?

The primary comparison gives mmap a small page directory. The current
eBPF reader has no equivalent. We ran [50 more trials](controls/trials.csv)
to separate the directory from the cost of reading an index page. These
were fresh runs at 200k/s in another boot. Use the matching mmap and
eBPF rows **within this table** to compare control variants.

Each row is the median over the same ten schedules. Page visits and
read-ring entries per completed GET include warmup. An entry here
means a submission from userspace to a read ring. The eBPF callback
can submit more work while in the kernel. Query CPU measures time
scheduled on one logical CPU, including polling.

| Reader | Timely/s | Timely / demand | Answer p99 µs | Index pages/GET | Read entries/GET | Query CPU |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Buffered Rust | 46,375 | 23.54% | 1,734 | 24.04 | 2.92 | 99.4% |
| Buffered Rust + directory | 113,332 | 57.35% | 1,003 | 4.28 | 1.47 | 95.5% |
| Locked mmap | 159,100 | 80.43% | 828 | 24.05 | 0.55 | 87.4% |
| Locked mmap + directory | 167,169 | 84.86% | 789 | 4.28 | 0.55 | 86.8% |
| eBPF | 52,260 | 26.14% | 1,247 | 24.04 | 0.54 | 94.2% |

Three [paired results](controls/pairs.csv) help interpret this table.

1. **Mapping is the larger advantage on this warm index.** With the
   directory disabled, mmap and eBPF visited about 24 pages per GET
   and used similar numbers of read-ring entries. Mmap delivered
   3.07× as many timely GETs/s by median paired ratio and won all ten
   pairs. A mapped index hit lets the query thread inspect bytes in
   place. The buffered reader goes through the read and completion path
   for each logical page. Batching entries into the kernel still leaves
   work to do inside it.
2. **eBPF helps the full buffered walk.** It delivered 12.35% more
   timely GETs/s by median paired ratio than buffered Rust. It won
   eight of ten throughput pairs and had lower p99 in all ten.
3. **The directory helps most when each page costs a read.** It
   multiplied buffered Rust throughput by 2.43× and improved locked
   mmap by 5.32% by median paired ratio. Locked mmap with the
   directory won nine of ten pairs over plain locked mmap.

These controls measure the complete request path. They do not time
individual kernel instructions or measure an eBPF implementation
with a directory. Client backpressure can amplify the effect of cheaper
lookup work.

For the next warm-data scaling experiment, keep locked mmap with the
directory and use Redis as a reference. The 150k/s and 200k/s points
expose the difference during bursts. At 200k/s the mmap query worker
and receiver used 87% and 83% of their respective logical CPUs, while
the three writers used 105% combined. Those averages include polling
and quiet intervals. They cannot identify which stage fills first in
a 5 ms burst. A measurement of queue depth during individual bursts
would answer that more directly.

## What ran

- The three servers ran one at a time in a single diskless KVM guest
  with 4 GiB RAM, Linux 7.3.0-27-generic and `kvm-clock`. The controls
  used a second boot with the same kernel, CPU map and server binaries.
  The host was a Ryzen 9 5900HX with eight cores and two threads per core.
  No host BPF load or external network was involved.
- Each vCPU was pinned to the corresponding logical host CPU. The
  uring-kv receiver ran on 0, query on 2 and three writers on 4, 6, 8.
  Redis 8.0.5 used its main thread on 2 and four I/O helpers on 0, 4, 6,
  8. Six client workers shared the remaining three physical cores with
  their SMT siblings. All clients used TCP loopback inside the guest.
- A fresh server faced 128 persistent connections. Each trial ran for
  2 s of warmup and 2 s of measurement at the same nominal mean. The
  independent demand schedule and client controller continued across
  the boundary. The client sent one GET per write with a per-connection
  ceiling of 16 and no shared cap. The two LSM servers used a 700 µs
  admission target. All clients enforced 2 ms from scheduled arrival.
- The 65,536 numeric keys have deterministic 4 KiB values. A staggered
  one in 20 scheduled opportunities per client targeted the same missing
  key just beyond the largest key. Hits use a pseudo-random selection
  from the fixture. Each verified reply must match the status and full
  payload expected for the key. There were no timed writes or compactions.
- The [mmap reader](../../../docs/lsm.md#rust-index-options) uses
  `--lsm-index locked --lsm-fences`. It locks 1,056 KiB of index pages
  and keeps 6,976 bytes of page boundaries in the process. Full-key
  probes and payloads still use `io_uring`. The eBPF build searches
  the same eight-table file using buffered page reads and an in-kernel
  callback. The file was preloaded on a RAM-backed ext4 filesystem.
  Redis used the same logical keys and values in its in-memory dictionary
  with persistence disabled. These tests say nothing about cold flash.
- [Combined demand](../../../docs/demand.md) has a continuous Poisson
  background and a shared random burst state. Rates switch between
  0.5× and 2.5× the mean. Quiet intervals average 15 ms and bursts
  average 5 ms. The generator discards opportunities that miss the
  50 µs dispatch allowance. The model is synthetic.
- Arrival seeds 60100–60111 each ran at all five loads. The key and
  backoff seed was 42. Loads were shuffled per seed. Each group of three
  servers replayed the same schedule consecutively. Each of the six
  possible orders ran twice per load. The diagnostic suite used the
  first ten seeds, with each reader appearing in each position twice.
  No measured runs were excluded.

## Comparability with earlier measurements

The [earlier native test](../README.md) and the KVM comparison overlapped
on 20 combined schedules. The Rust executable digest, per-client offer
counts, arrival fingerprints and all 80,000 one-millisecond bins matched.
At 200k/s across those five seeds, the native and guest mmap medians
were 84.32% and 83.93% timely. Their generators missed **13.49% and
1.60%** of demand respectively. Different amounts of demand actually
reached the client controller. The host used HPET and the guest used
`kvm-clock`. Multiple conditions changed, so the comparison does not
isolate the cost of a clock read.

The [older KVM sweep](../../uring-bpf/perf/server/README.md) used
4,096 keys and a paced workload. Its peak GET rates answer a different
question. Here arrivals continue when a server falls behind and skipped
opportunities count against coverage.
