# Keeping time off the GET path

[Run the server](README.md#try-a-100-ms-admission-clock) ·
[Measurement plan](scripts/COUNTER-ADMISSION-PLAN.md) ·
[Raw data and verification](results/README.md#100-ms-admission-clock)

**The individual FIFO recovered more than the entire gain from sharing
clocks.** At 450,000 scheduled GETs/s and a 2 ms client deadline, it
delivered **435,962 verified answers/s** with no reactor clock reads.
It beat the shared-clock server on all six paired seeds. The tradeoff is
that the server can spend time on work the caller has already abandoned.

The [follow-up](HYBRID-ADMISSION.md) tests two changes separately.
Use spare capacity to measure a subset of GETs accurately, and compare
the resulting forecast with each budget **before** admitting work.
The [retirement experiment](RETIREMENT.md) removes the helper and
updates the limit whenever the last outstanding GET retires or every
10,000 retirements under continuous demand.

## Throughput at 2 ms

![On-time GETs per second, CPU cost and reactor clock reads at 450k offered. The individual 100 ms FIFO delivered 436k and grouped I/O delivered 441k.](results/counter-admission/main/stages.svg)

| Server | On time/s at 300k | On time/s at 450k | On time at 450k | Timely p99 at 450k |
| --- | ---: | ---: | ---: | ---: |
| Individual FIFO, per-GET checks | 182,684 | 180,370 | 40.08% | 1,646 µs |
| Grouped FIFO, shared clocks | 299,791 | 341,757 | 75.95% | 954 µs |
| Shared clocks and grouped I/O | 299,929 | 352,408 | 78.31% | 918 µs |
| **100 ms, individual FIFO** | **299,540** | **435,962** | **96.88%** | **921 µs** |
| 100 ms, grouped I/O | 299,557 | 441,164 | 98.04% | 966 µs |
| Pipelined Redis 8.0.5 | 218,105 | 219,403 | 48.76% | 1,481 µs |

These are [medians](results/counter-admission/main/summary.csv) over
six runs per cell. Each run used one second of warmup and ten measured
seconds. The p99 is the worst one-second p99 among timely answers per
run, then the median across runs. Every scheduled start counts in the
success fraction. Each server had one CPU, shared with its helper.
Four other physical cores generated work on eight persistent loopback
connections. Values were 4 KiB, fully resident, with 5% scheduled misses.
The server started at 32 slots with a 128-GET ceiling and a 700 µs mean
target. The timed controls used a fixed 128-slot limit.

At 450k/s, the individual 100 ms FIFO delivered a median **26.0% more**
than shared clocks and **98.0% more** than Redis in
[matched pairs](results/counter-admission/main/paired.csv). It recovered
[155% of the gain](results/counter-admission/main/gains.csv) over the
original FIFO. Adding grouped I/O to the 100 ms mode changed throughput
by +1.05% in the median pair and won three of six. At 300k/s the faster
paths were already near the offered rate.

The process CPU cost per completed reply fell from 5.55 µs for the
original FIFO to 2.93 µs with shared clocks and 2.31 µs with the 100 ms
FIFO. That includes warmup and drain. This host has unusually expensive
monotonic reads. Results on a fast vDSO clock or with cold data may differ.

### Above the offered ceiling of the first test

The [600k/s block](results/counter-admission/headroom/summary.csv)
used the same binary, clients, deadline and initial limits, with fresh
seeds. The higher rate left room to see improvements above 450k/s.
These are medians over six runs per server.

| Server | Timely GETs/s | Timely share | Server CPU per reply |
| --- | ---: | ---: | ---: |
| Original FIFO | 181,919 | 30.32% | 5.50 µs |
| Shared clocks | 338,628 | 56.44% | 2.95 µs |
| 100 ms, individual FIFO | 433,517 | 72.25% | 2.33 µs |
| 100 ms, grouped FIFO | 442,079 | 73.68% | 2.28 µs |
| 100 ms, grouped I/O | 444,694 | 74.12% | 2.26 µs |
| Pipelined Redis | 219,382 | 36.56% | 4.53 µs |

Grouping only the FIFO changed throughput by a median +0.36%
in [paired runs](results/counter-admission/headroom/paired.csv)
against the individual 100 ms FIFO and won three of six. Grouping
the I/O too changed it by +2.19% and won four. The individual FIFO
beat Redis in all six pairs, by +97.63% at the median. At this load
Redis's timely answers had a lower worst-second p99, 1,517 µs
versus 1,837 µs. The success fractions differ substantially.

### Where the losses occurred

At 450k/s, the FIFO's [27 million measured starts](results/counter-admission/main/outcomes.csv)
included 955,544 local skips, 18,116 unanswered transmissions and 82
verified late answers. The other 26,026,258 finished on time. Client
skips accounted for most losses. Of 18,198 timeouts, 18,192 fell in
the [first two measured seconds](results/counter-admission/main/seconds.csv).

The cap took a median **2.7 seconds** to reach 128 at 450k/s. For
the [one-second burst](results/counter-admission/burst/summary.csv)
from 20k to 450k/s, starting at 32 delivered 337,646 on time/s.
Starting at 128 delivered 426,030/s. Shared clocks delivered 341,981/s.
A single one-second spike can end before feedback reaches the right
limit. Higher initial concurrency helped here with a warm file and
ample headroom. Slower storage could make that choice too aggressive.

### Short budgets

At 300k/s with a 500 µs deadline and a 175 µs mean target, the
[individual FIFO](results/counter-admission/tight/summary.csv)
delivered **288,503 on time/s**. Grouped I/O delivered 289,584/s,
shared clocks 165,836/s and Redis 136,983/s. The adaptive client used
eight live and four waiting GETs per stream with at most four per write.
Its behavior can amplify slowdowns. The original timed FIFO varied
from 5,630 to 73,164 on time/s in this test. These figures describe
the full client and server system.

At [100k/s with a 500 µs deadline](results/counter-admission/light/summary.csv)
the client used its original 16-live, 16-waiting ceilings. Every
server's median was between 99,930 and 99,990 timely answers/s.
The individual 100 ms FIFO used 5.61 µs of CPU per completed reply,
compared with 6.63 µs for shared clocks and 8.68 µs for Redis. Its
median worst-second timely p99 was 311 µs, versus 365 and 433 µs.

One [shared-clock run](results/counter-admission/light/seconds.csv)
averaged only 45,892/s. In repetition two the client reduced both
live slots and write size to one per stream. The final five measured
seconds delivered 536–589 timely answers each. The server's
[whole-run counts](results/counter-admission/light/trials.jsonl.gz)
include 423,103 responses discarded before output. We kept that
run in the comparison. The trace shows the client and server
reactions but cannot establish what triggered the slowdown.

### Why sample more carefully at light load

In the [main FIFO runs](results/counter-admission/main/controllers.csv)
at 300k/s, 200 of 660 windows with completions had zero outstanding GETs
at both endpoints. At 450k/s that happened in 19 of 660. None of these
windows could be used to establish the real mean from occupancy alone.
At neither rate did the 700 µs controller contract.

In a separate [placement comparison](results/counter-admission/placement/controllers.csv)
at 300k/s, moving the sampler from CPU 4 to CPU 6 reduced empty-boundary
windows from 29.8% to 8.3%. Throughput was within 0.02% at that offered
rate. The same-core helper consumed around 0.01% of one CPU. A second
core changed the observations without eliminating the sampling problem.
At 200 GETs/s, both observations missed all work in 236 of 236
[audited intervals](HYBRID-ADMISSION.md#does-direct-measurement-help-under-light-load).
This motivated timing a small sample when the server has spare capacity.

### How far can we lower the mean target?

The [target sweep](results/counter-admission/targets/summary.csv)
held the client deadline at 2 ms, offered 450k GETs/s and started
these five variants at 128 slots. Each cell is a six-run median.

| Target | Average limit | On time/s | Timely p99 | Client skips | Timeouts |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 700 µs | 128.0 | 437,491 | 784 µs | 2.78% | 0.00% |
| 250 µs | 123.1 | 438,198 | 792 µs | 2.55% | 0.07% |
| 125 µs | 69.6 | 417,126 | 1,141 µs | 6.60% | 0.71% |
| 75 µs | 21.2 | 189,150 | 1,746 µs | 50.74% | 7.23% |
| 40 µs | 11.4 | 114,963 | 1,753 µs | 62.64% | 11.81% |

The controller did shrink the queue. At 40 µs it reached a limit of
one in at least one run. In this regime the client skipped most starts
and the remaining timely answers had a **higher** p99. The server also
saw [empty endpoint pairs](results/counter-admission/targets/controllers.csv)
in 67.4% of busy windows. A lower estimated mean on a smaller admitted
population does not guarantee a shorter end-to-end tail. The 250 and
700 µs settings had similar throughput in this experiment.

## What the server does

`--clock admission --target-us 700` starts a helper when the first
connection arrives. The reactor reads a limit, checks capacity and
publishes changes in the number of admitted GETs. It has **no clock
origin**. It never checks the helper's time, even when the FIFO is
long or a socket stalls. The single-threaded reactor still owns the
connections, FIFO, jobs, buffers and ring.

| Point in a GET | With `--clock admission` |
| --- | --- |
| Parse | Preserve the request ID, key and wire format. Zero remaining time is already expired. The capacity control skips wait and service estimates. The optional [budget test](HYBRID-ADMISSION.md) adds a single comparison here. |
| Admit | Check the current limit on queued plus active GETs, per-stream limit and FIFO space. Shed excess before enqueue. Overload is silent by default. |
| Queue and dispatch | The ordinary FIFO has one entry per GET. An entry stays until capacity opens, the stream closes or it is dispatched. There is no expiry scan. |
| File read | Look up each key and reserve space. A nonempty hit can start I/O even if its client has timed out. Misses need no file read. |
| Output and retirement | Send available frames, finish partial writes or close the connection. Keep outstanding slots until release. Shrinking the limit leaves existing work intact. |
| Client | Measure from the original scheduled start. Validate every frame and count a hit or miss only if all bytes arrived before the deadline. |

The test retains batched **client sends** and server **socket writes**
in all native modes. Individual FIFO entries still allow many independent
reads to reach the kernel in one ring submission. The separate `full`
variant also groups the FIFO, publishes several SQEs together and
tracks ready siblings. [Follow a GET through those steps](TRANSACTIONS.md).

The earlier `--clock sampled` only reuses a helper timestamp for arrival.
It retains server expiry checks. Reusing a 100 ms tick as an arrival
timestamp would consume a 2 ms budget most of the time. The new mode
does no such calculation.

## Estimating mean time from the counters

The reactor publishes cumulative admissions and the outstanding GET
count together in one 64-bit atomic word. Every tick the
[sampler](src/admission.rs#L421) reads that word once and measures the
actual interval. Call the two populations `N0` and `N1`. Exits include
admitted work released on disconnect. Attempts shed before admission
and rejection frames stay outside the population.

```text
exits             = new admissions + N0 − N1
mean outstanding  ≈ (N0 + N1) / 2
mean residence    ≈ mean outstanding × elapsed microseconds / exits
```

For example, 64 outstanding at both boundaries and 20,000 exits in
100 ms give an estimated **320 µs**. With a 175 µs target and pressure,
the next cap is 35 GETs. That is 200,000 exits per second multiplied
by 175 µs. A [test](src/admission.rs#L677) checks that calculation.

The [feedback rule](src/admission.rs#L192) is unchanged. Above 110% of
target, with refusals or substantial occupancy, shrink toward the
observed exit rate times the target, at most halving the limit.
Below 90% with refusals, add one sixteenth of the limit, at least one.
An idle window holds. If there are outstanding requests but no exits,
the stall rule can reduce the limit while reserving room for another
stream. The cap can never exceed the configured ceiling.

This estimates **admission through release**, including work that has
left the FIFO and is waiting on a file or socket. The client also pays
for local backlogs, transit and parsing. A pair of instantaneous samples
can miss a whole burst. Zero at both boundaries yields a zero estimate
even with thousands of completions. A sample with no departures has no
latency estimate. Neither case says how long any particular GET took.

## Verifying the clock reads

The [per-thread trace](results/counter-admission/clock-check.json)
ran on this host's `hpet` clocksource. The control confirms monotonic
reads were visible to `strace`. On machines where the vDSO serves time
in user space, a syscall trace alone cannot prove their absence.

| 1.2 s traced workload | Verified replies | Reactor time calls | Helper time calls | Ticks |
| --- | ---: | ---: | ---: | ---: |
| Receive clock, individual FIFO | 7,357 | 23,490 | 0 | 0 |
| Admission clock, individual FIFO | 30,237 | **0** | 12 | 11 |
| Admission clock, grouped reads | 30,172 | **0** | 12 | 11 |

One helper read establishes the origin. Each completed tick takes one
more. The control has 23,488 policy reads plus first accept and final
report. Tracing changes performance, so these counts are excluded from
all throughput results.

The first implementation used `park_timeout`. The helper made 24
clock calls in 11 ticks because the wait also needed time. The final
[relative poll](src/admission.rs#L402) blocks in the kernel for 100 ms.
Closing the other end of its private pipe wakes it for shutdown. CPU
accounting comes from resource usage at shutdown.

`--control-trace` records up to 8,192 windows on the helper. The
server rejects `--profile`, `--trace-ms`, `--batch-audit` and any
`--control-us` other than 100000 in this mode. The standalone
`--server-batch clock` experiment requires timed requests. The
admission clock supports `off`, `queue` and `full`.
