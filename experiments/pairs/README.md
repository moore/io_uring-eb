# Why we retired SMT pairing for queries and replies

**Decision · 2026-12-31** · [Interactive charts](report.html) · [Archived trials](#trial-matrix) · [Verify the results](REPRODUCE.md)

We removed the paired-worker scheduler and its benchmark runner. The
[server](../../DESIGN.md#bounded-resources) again has one query worker
and one to eight writers. The existing [CPU map](../../docs/autotuning.md#cpu-placement)
still lets operators choose where those threads run.

**The small increase in throughput came with consistently higher tail
latency.** On the same four physical cores, we compared two query
workers and two writers on separate cores with four query workers and
four writers using simultaneous multithreading (SMT). The receiver
kept its own fifth core. Four pairs returned more answers within 2 ms
in 228 of 240 matched comparisons. Their answer p99 was higher in
**all 240**. The largest median throughput gain in any of the 20
workload settings was 2.84%.

There were two reasons to try this layout. A writer might make progress
while its query worker waited for memory. It might also find the 4 KiB
reply in the L2 cache shared by the two hardware threads. More workers
changed queueing, wakeups and batch sizes at the same time. We therefore
tested the cache locality idea separately by moving only the writers.

## Does sharing the producer's core help?

In the [placement trials](results/placement/matched.csv), four query
workers and four writers occupied the same eight logical CPUs in all
three configurations. Each query handed its replies to its own writer.
We changed which two roles shared each physical core.

* **Own writer** placed a query worker and the writer consuming its replies
  on sibling hardware threads.
* **Rotated** paired each query worker with another query worker's writer.
  This preserved the mix of work on each core while moving the handoff.
* **Split** ran the four query workers on two cores and the four writers
  on two others. This also changed which roles competed for core resources.

Each row shows the median change from the alternative to own-writer
placement with uniform traffic and mapped record reuse. The range
covers all six matched schedules. A positive latency change is worse.

| Offered GETs/s | Alternative | Timely GETs/s change | Range across seeds | Answer p99 change |
| ---: | --- | ---: | ---: | ---: |
| 200k | Rotated | +0.15% | −0.06% to +0.82% | +24.8 µs |
| 200k | Split | −0.07% | −0.32% to +0.14% | −18.7 µs |
| 700k | Rotated | +0.03% | −1.76% to +0.28% | +3.4 µs |
| 700k | Split | −0.15% | −1.92% to +0.27% | −28.5 µs |

At 700k, using the query's own sibling instead of a rotated writer
gained a median of 102 timely GETs/s out of roughly 376,000. Answer
p99 improved in three trials and worsened in three. That gives us
little reason to require this placement. SMT stayed enabled throughout
these trials. They isolate the placement of the writer. The broader
comparison below changes both thread count and core sharing, so it
cannot establish the effect of disabling SMT system-wide.

## What helped when the query worker was busy?

With separate key and value reads, two pairs on separate cores improved
both timely throughput and answer p99 over the single-query server in
all 96 matched comparisons from 200k through 1M offered GETs/s. Four
pairs improved both in 95 of 96. Most of the gain was already available
using one hardware thread per core. For mapped record reuse, the
single-query layout had the lowest median p99 in nine of ten settings.
If separate reads become important again, the two-query result is a
reason to revisit parallel search independently of SMT.

Each cell shows **timely GETs/s · coverage · answer p99 in µs** at a
nominal 700k GETs/s. Each number is the median over 12 schedules. The
[full tables](#trial-matrix) also include 100k, 200k, 400k and 1M.
Read `classic` as one query worker and three writers. The two-pair
case puts all four workers on separate cores. The four-pair case
puts each query worker and its writer on sibling hardware threads.

| Demand and record access | Classic | Two pairs | Four pairs |
| --- | ---: | ---: | ---: |
| Uniform, reuse | 369,784 · 53.6% · 131 | 371,108 · 53.7% · 262 | 373,964 · 54.3% · 737 |
| Uniform, read | 330,076 · 47.8% · 752 | 369,568 · 53.5% · 276 | 372,968 · 54.1% · 595 |
| Rotating, reuse | 368,327 · 53.5% · 138 | 373,995 · 54.3% · 165 | 382,126 · 55.4% · 211 |
| Rotating, read | 336,448 · 48.7% · 753 | 375,709 · 54.5% · 191 | 381,535 · 55.4% · 220 |

At this rate and uniform demand, the median within-seed gain from two
pairs was [12.2% with separate reads](results/uniform-read/pairs.csv)
and [0.23% with reuse](results/uniform-reuse/pairs.csv). For four pairs
those gains were 13.1% and 1.22%. At 1M offered GETs/s, four pairs
improved separate reads by 22.9% under uniform demand and
[32.0% under rotating demand](results/rotating-read/pairs.csv). With
reuse the gains at 1M were 2.5% and [6.0%](results/rotating-reuse/pairs.csv).
The percentages compare layouts within each seed before taking medians.
They can differ from ratios of the displayed values.

The [reader controls](results/controls/pairs.csv) support the distinction.
At 700k, the resident hash index gained only 1.3% with four pairs and
answer p99 rose from 130 to 761 µs. The advisory reader gained 14.8%
and p99 fell from 1,260 to 273 µs. Two pairs gained 14.6% on advisory
with p99 of 312 µs. Splitting that cache also changes the effective
number of distinct hot pages. The controls establish how the whole
configurations perform here.

## Where did the time go?

The following [reuse](results/uniform-reuse/roles.csv) and
[separate read](results/uniform-read/roles.csv) CPU samples use the
same uniform 700k runs. The busiest query and writer percentages are
the medians of each trial's maximum across that role. The last two
columns are percentages of **all offers** in the measured phase.

| Access | Layout | Receiver | Busiest query | Busiest writer | Generator late | Client gated |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| Reuse | Classic | 98.9% | 99.7% | 94.6% | 46.4% | 0.0% |
| Reuse | Two | 97.8% | 95.6% | 97.8% | 46.3% | 0.0% |
| Reuse | Four | 96.0% | 53.2% | 84.9% | 45.1% | 0.0% |
| Read | Classic | 98.4% | 100.0% | 66.9% | 20.2% | 31.9% |
| Read | Two | 97.6% | 97.7% | 97.6% | 46.5% | 0.0% |
| Read | Four | 95.8% | 87.8% | 77.3% | 45.9% | 0.0% |

**Separate reads put real pressure on the query worker.** With polling
disabled, the [classic query](results/polling/summary.csv) still used
99.5% of a CPU with separate reads. Under reuse it used 79.7%.
Dividing the read work lets writers handle more replies. As completion
speeds up, fewer clients run into their window or pacing limits and
more opportunities arrive too late for a busy generator to dispatch.
Almost every GET that actually made it to TCP got a timely reply at
700k. This loopback test cannot establish peak server capacity.

**The slow tail with four pairs persists after dispatch.** Timing from
the first write lowered uniform reuse p99 from 737 to 692 µs with
four pairs and from 131 to 86 µs with classic. The busiest pair handled
only 1.01 times the mean completed count across the run. During fully
busy 1 ms bins, the median share of bins with p99 above 500 µs was
19.2% with four pairs and zero with classic and two. During fully quiet
bins it was 0.8% with four. With rotating traffic, the four-pair busy
share fell to zero. The cutoff is a diagnostic chosen after examining
the runs. Each eligible millisecond gets one vote, with at least one
answer and no state transition. The phase p99 weights replies instead.

**Polling alone cannot explain that tail.** Turning off polling in
the four-pair reuse control took median query CPU across the four
threads from 213% to 185% while p99 rose from 752 to 791 µs. In the
main uniform reuse runs, four pairs parked query threads 0.445 times
per completed GET, versus 0.003 for classic. Socket ring entries rose
from 0.104 to 0.255 per GET. There were more handoffs through sleeping
threads and more ring entries. These counts suggest investigating
wakeups and send grouping during bursts. They do not locate the
delay of a particular request.

## What did the hardware counters show?

The [query task counters](results/pmu/summary.csv) give another view.
The PMU boot measures uniform reuse at 200k. Values below are sums
across query threads divided by the estimated number of replies in the
sample window, then medians over six seeds.

| Layout | Instructions per answer | Cycles per answer | L2 data misses | L2 instruction misses | Instructions/cycle |
| --- | ---: | ---: | ---: | ---: | ---: |
| Classic | 8,768 | 8,862 | 145 | 59 | 1.00 |
| Two | 8,209 | 9,056 | 152 | 94 | 0.90 |
| Four | 9,327 | 14,474 | 181 | 162 | 0.64 |

The [AMD L2 events](../uring-bpf/perf/cores/pmu.rs) measure demand
misses. They cannot tell us how long the CPU waited for DRAM. Counts
include polling and synchronous kernel work on the query tasks. Writers,
the receiver and asynchronous kernel workers are outside the counts.
The denominator uses scheduled bins inside the sample, so a few
requests can cross either boundary. The PMU boot changed the observed
throughput and timing substantially. Use the ordinary runs for timing
and treat the counters as diagnostic. They offer no evidence that four
pairs made the query side cheaper per answer.

## Can routing fix imbalance?

Under [rotating demand](results/routing/summary.csv), the busiest
worker handled 1.15 times average completions when the initial choice
was permanent. Rechecking after drain reduced that to 1.003. Static
modulo placement also balanced well here. The two groups deliberately
contain 12 streams each, and neither group forces all its work onto one
server pair. Rechecking moved connections about 145 times per thousand
completions. Median throughput differed from the static control by
only 0.03%.

With 80% of offers aimed at one connection, the busiest worker handled
2.95 times average under initial assignment, 2.92 under static assignment
and 1.72 with rechecking. The last policy delivered about 108,418 timely
GETs/s, up 0.44% against static. The hot stream accounted for about 65%
of actual sends. Its generator was responsible for virtually all stale
offers. The stream had opportunities to drain here. An uninterrupted
stream of outstanding requests stayed on one pair and could still
overload it.

## What changes between layouts?

The archive records the following logical CPU assignments. In every
case CPU 0 received requests. On this host logical CPUs 2 and 3 were
siblings, as were 4 and 5, 6 and 7, and 8 and 9.

| Archive label | Query CPUs | Writer CPUs | Assignment |
| --- | --- | --- | --- |
| `classic` | 2 | 4, 6, 8 | One query worker feeding all writers |
| `two` | 2, 6 | 4, 8 | Two pairs on four separate cores |
| `paired` | 2, 4, 6, 8 | 3, 5, 7, 9 | Each writer on its own query worker's sibling |
| `rotated` | 2, 4, 6, 8 | 5, 7, 9, 3 | Writer on the next core |
| `split` | 2, 3, 4, 5 | 6, 7, 8, 9 | Like roles sharing each core |

The prototype chose the eligible pair with the fewest outstanding
GETs on first admission. Work stayed on that pair until the receiver
processed the last send or cancellation receipt. On the next GET a
drained connection could move if the previous pool was blocked or its
load was at least two GETs above the minimum. Each pair owned its
queues, file ring, response buffers and writer. The receiver kept a
global admission window and 700 µs mean target. Adding pairs divided
the original buffer budget. These private pools and the connection
handoff rules were additional complexity for a small gain with reuse.

## Workload and measurement boundaries

The guest ran Linux 7.3.0-27-generic on a Ryzen 9 5900HX with eight
physical cores and two threads per core. Six generator threads on
10, 12, 14, 11, 13 and 15 shared the three remaining cores. They used
128 persistent loopback connections, one GET per write and independent
windows of up to 16 live requests. The server and client start fresh
each trial. The guest keeps the RAM-backed ext4 file warm. There is
no physical NIC or flash latency in this workload.

Each file has 65,536 numeric keys, 4 KiB values and eight interleaved
tables. One in twenty scheduled opportunities per stream targets an
absent key outside all table ranges. Main runs lock the 1,056 KiB of
index pages and use full-key page fences. `reuse` populates the entire
candidate via the file ring on first access and then reads its mapping.
`read` submits separate key and value reads. The hash control resolves
a value offset in memory and reads its payload. The advisory control
shares a total budget of 96 eligible index pages between workers.
The advisory and locked tests both use record reuse.

The [combined demand model](../../docs/demand.md) switches a Poisson
stream between 0.5 and 2.5 times the nominal mean. Mean quiet and busy
periods last 15 and 5 ms. Uniform demand spreads offers over all sockets.
Rotating demand concentrates 80% on one of two groups of 12 connections,
alternating every 250 ms. The routing stress test sends 80% of offers to
one connection. Skew applies to offers. Backoff, window limits, stale
opportunities and generator scheduling can change the actual send mix.
A hot stream can still drain. Client IDs and server accept order need
not match.

Each trial warms for two seconds and measures for two more. All layouts
see the same scheduled times and streams within a workload and seed.
The three-layout comparisons balance execution order over permutations.
Four-way polling comparisons use a balanced four-order schedule. These
are repeated timings on one machine. Different rates and access modes
run in separate blocks or boots. Compare layouts within each workload.

* **Timely GETs/s** counts verified hits and correct misses within
  2 ms of scheduled arrival. **Coverage** divides these by all scheduled
  offers. The generator discards an opportunity if it is over 50 µs late.
  It never queues an unsent request to catch up.
* **Answer p99** measures scheduled arrival to complete, verified reply,
  including late replies. An unanswered GET has no latency sample. See
  `wire_answer_p99_us` for the same answers timed from first write.
  Read either alongside coverage and the numbers sent and unanswered.
* **CPU** uses per-thread runtime between guest snapshots about 100 ms
  inside the measurement boundaries. 100% means one logical CPU for
  the sample. It includes unsuccessful polls. Summing sibling CPU times
  measures scheduled time, not physical cores of useful work. The
  reported helper time covers only kernel workers seen in both snapshots.
* **Balance** uses total completed GETs per pair across both phases.
  The busiest pair's count divided by the mean is 1 for a perfect split.
  A run average can hide short imbalances. The client and server have
  separate counters for unsent offers, refusals and late answers.

## Trial matrix

| Suite | Design | Trials |
| --- | --- | ---: |
| [Uniform reuse](results/uniform-reuse/summary.csv), [uniform read](results/uniform-read/summary.csv), [rotating reuse](results/rotating-reuse/summary.csv), [rotating read](results/rotating-read/summary.csv) | Three layouts, five rates, 12 seeds in each suite | 720 |
| [Reader controls](results/controls/summary.csv) | Hash and advisory, three layouts, 200k and 700k, six seeds | 72 |
| [Placement](results/placement/summary.csv) | Four pairs, three CPU maps, 200k and 700k, six seeds | 36 |
| [Routing](results/routing/summary.csv) | Three policies, three profiles at 200k, six seeds | 54 |
| [Polling](results/polling/summary.csv) | Two layouts and two record modes at 700k with and without polling, four seeds | 32 |
| [Query counters](results/pmu/summary.csv) | Three layouts with reuse at 200k, six seeds in a separate boot | 18 |

Only the routing and polling studies used the laboratory server. Routing
compares connection ID modulo pair count (`static`), least loaded on
first admission (`initial`) and rechecking after drain (`drain`).
The parked arms set receive polls, query spins and writer spins to zero.
All other parameters followed the server's own calibration. Each archive
contains the exact startup decisions and a final breakdown by role.
