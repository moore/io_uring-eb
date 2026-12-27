# Grouping GETs inside the server

[Try it](README.md#try-server-batching) ·
[Follow a group](TRANSACTIONS.md#how-the-grouped-fifo-works) ·
[Reproduce](scripts/SERVER-BATCH-PLAN.md#reproduce) ·
[Check the data](results/README.md#server-batching)

In the [follow-up experiment](COUNTER-ADMISSION.md), only a 100 ms
admission thread reads time. That test includes this shared-clock path
as a control and measures what grouping still contributes.

**Sharing the two deadline checks across a bounded group produced
nearly all the gain.** At 450,000 offered GETs/s, the full path
returned **352,834 correct answers/s before 2 ms**, up from 181,996
with individual FIFO entries. Redis returned 219,111/s. Sharing clocks
while still publishing each read individually reached 353,510/s.

For the **2 ms** workload I would use **`--server-batch clock`** as
the simpler throughput baseline on this machine. Under heavy overload
with a **500 µs** deadline, I would try **`full` with eight live GETs
and four waiting per client stream**. [The shorter queue](#confirming-the-short-queue)
left more time for the server to answer. Both paths are opt-in.

[Queue structure](#how-the-server-groups-gets) ·
[One run in detail](#one-run-from-client-writes-to-kernel-entries) ·
[Sustained load](#sustained-load) ·
[Group width](#how-wide-should-a-group-be) ·
[Deadline checks](#what-the-shared-clock-check-can-miss)

## Where throughput changed

![Timely GETs at 450k/s. Grouped queues alone deliver about 180k/s. Sharing clocks brings both grouped modes above 350k/s.](results/server-batch/stages/stages.svg)

Each cell below is a median across ten runs with fixed server admission
and the adaptive client. Each run had one warmup second and ten measured
seconds. The p99 is the worst one-second p99 of **timely replies** in a
run, then the median across runs. The last column includes skipped and
expired starts in the denominator.

| Server | On time/s at 300k | p99 | On time/s at 450k | p99 | Answered on time at 450k |
| --- | ---: | ---: | ---: | ---: | ---: |
| Individual FIFO entries | 181,396 | 1,599 µs | 181,996 | 1,587 µs | 40.44% |
| Grouped FIFO | 180,994 | 1,552 µs | 180,194 | 1,613 µs | 40.04% |
| Also share clocks | 299,875 | 752 µs | **353,510** | **831 µs** | **78.56%** |
| Also group reads and ready jobs | 299,777 | 805 µs | 352,834 | 859 µs | 78.41% |
| Redis 8.0.5 | 218,366 | 1,457 µs | 219,111 | 1,474 µs | 48.69% |

At 450k/s, `full` beat both the original FIFO and Redis on **all ten
seeds**. The median changes within pairs were **+93.4%** and **+61.8%**
respectively. At 300k/s the advantage over Redis was 37.1%. Both
shared-clock modes came close to the 300k/s offered rate. The higher
rate gives a clearer comparison of their capacity.

At 450k/s, all lost starts in `full` and `clock` were client skips.
At 300k/s, `full` had 48,637 skips and 338 timeouts across 30 million
starts. `clock` had 26,623 skips and 5,550 timeouts. Those timeouts
occurred in two runs, including 2,775 starts that expired before
transmission. A low p99 among timely replies can coexist with a burst
of losses. [Every measured second](results/server-batch/stages/seconds.csv)
is saved alongside the [runs](results/server-batch/stages/runs.csv).

### Why the clock matters here

All five modes kept the same 16-GET live and batch limits in the
measured client control windows. Each averaged about 16 GETs per
request write in those windows. The server changed how much work
each group required.

| Change at 450k/s | Median paired change | Range of differences in GETs/s | Wins |
| --- | ---: | ---: | ---: |
| Group the FIFO | −0.43% | −6,410 to −51 | 0/10 |
| Then share dispatch and pre-read clocks | +96.16% | +157,082 to +181,294 | 10/10 |
| Then group read submission and ready jobs | −0.45% | −23,245 to +20,890 | 4/10 |

The `queue` → `clock` change saved 1.80 policy clock samples and
2.70 µs of CPU per reply in the median pair. That is about **1.50 µs
per avoided sample**. A [separate clock loop](results/server-batch/clock-cost.csv)
on this host measured 1.354 µs per `Instant::now()` with one reader and
1.413 µs with five. This agrees with the [earlier clock diagnosis](DIAGNOSIS.md#1-clock-reads-cost-enough-to-change-the-ranking).
It supports the clock-cost explanation. Reserving buffers together also
changes the order of work, and a host with cheaper timestamps may see
a much smaller gain.

`full` raised the number of first reads per SQ publication from 1 to
10.50 at 450k/s. **All four native paths already submitted about 32
reads per kernel call** and sent about 9.48 replies per socket output
call. Together these measurements explain why grouping the remaining
operations produced little change. They do not separate the cost of
the ready queue from the cost of publishing reads.

[Run medians](results/server-batch/stages/summary.csv) ·
[Paired differences](results/server-batch/stages/paired.csv)

### When does batching help?

In the [rate sweep](results/server-batch/sweep/summary.csv) the
client sent individual requests at 60k/s. Even `full` averaged one
GET per entry and 3.95 clock reads per reply. At 150k/s it averaged
7.90 GETs per entry and at 250k/s it averaged 15.70. The grouped
paths first fell below 99% of offered load at the 350k/s point.
These are short samples, four runs of 1.5 measured seconds per rate.

| Offered/s | Individual FIFO | Shared clocks | Full grouping | Redis |
| ---: | ---: | ---: | ---: | ---: |
| 60,000 | 60,000 | 60,000 | 60,000 | 60,000 |
| 150,000 | 150,000 | 150,000 | 149,989 | 150,000 |
| 250,000 | 181,968 | 250,000 | 250,000 | 212,412 |
| 325,000 | 180,139 | 324,852 | 324,536 | 215,952 |
| 350,000 | 177,429 | 340,403 | 334,844 | 217,967 |
| 375,000 | 178,106 | 355,895 | 343,711 | 218,032 |
| 400,000 | 181,207 | 358,675 | 337,875 | 218,369 |
| 500,000 | 183,441 | 359,113 | 354,993 | 220,806 |

After [one second at 450k/s](results/server-batch/burst/runs.csv)
the load returned to 20k/s. Shared clocks, full grouping with feedback
and Redis all confirmed recovery in **200 ms** on every seed. Fixed
`full` took 200 ms four times and 400 ms once. Individual entries took
200–300 ms. Confirmation requires two successive 100 ms bins with
at least 95% of pre-burst throughput and timely p99 below the larger
of 250 µs and twice its pre-burst value. The earliest possible recorded
recovery is 200 ms.

## Sustained load

At **200k/s** the client sets the ceiling for the faster modes.
Five new 30-second runs per server show how often each kept up.
`clock` and `full` each won three of five throughput pairs against
Redis, with median paired gains below 0.1%. Their timely p99s were
roughly half a millisecond lower.

| Server | On time/s | Timely p99 | Seconds ≥175k/s | Seconds ≥198k/s | Slowest second |
| --- | ---: | ---: | ---: | ---: | ---: |
| Individual FIFO entries | 181,901 | 1,569 µs | 131/150 | 0/150 | 170,555 |
| Grouped FIFO | 178,226 | 1,623 µs | 130/150 | 0/150 | 169,614 |
| Shared clocks | 199,941 | 920 µs | 150/150 | 150/150 | 198,126 |
| Full grouping | 199,938 | 928 µs | 150/150 | 146/150 | 186,922 |
| Redis | 199,857 | 1,397 µs | 150/150 | 127/150 | 196,492 |

The [four slower full-group seconds](results/server-batch/sustained/seconds.csv)
are in repetitions 4 and 5. The worst one lost 5,782 starts to skips
and 7,296 to timeouts. Both runs recorded a maximum server FIFO wait
over 6 ms, longer than the 2 ms budget. The counters cannot locate
the cause of a pause. Over 30 million starts per mode, the [run totals](results/server-batch/sustained/runs.csv)
show 18,659 timeouts with `full`, 3,527 with `clock` and 48 with Redis.
Redis skipped more starts. The timely p99 alone misses this distinction.

At **300k/s** we repeated the 30-second test on fresh seeds, including
the adaptive server with full grouping. All three shared-clock variants
beat Redis in each of the [five paired runs](results/server-batch/confirm/paired.csv).

| Server | On time/s | Timely p99 | Seconds ≥297k/s | Slowest second |
| --- | ---: | ---: | ---: | ---: |
| Individual FIFO entries | 178,101 | 1,546 µs | 0/150 | 173,651 |
| Shared clocks | 299,738 | 918 µs | 143/150 | 295,713 |
| Full grouping | 299,770 | 866 µs | 147/150 | 283,078 |
| Full grouping with feedback | 299,868 | 870 µs | 149/150 | 296,978 |
| Redis | 216,469 | 1,461 µs | 0/150 | 213,176 |

Feedback started at 32 and averaged a cap of 126.5 out of 128.
It estimated **98 µs of server residence** against a 700 µs target.
The separate FIFO wait counter averaged 29 µs. Dequeue ends the
queue wait, while the residence estimate includes the active job.
Across 45 million starts per mode, `full` with feedback saw 413 timeouts
and 23,568 skips, compared with 7,644 and 39,278 with fixed admission.
The [rate difference](results/server-batch/confirm/summary.csv) was small,
and the [worst second](results/server-batch/confirm/seconds.csv) varied
more than the per-run medians.

### Does server feedback help at saturation?

At 450k/s in a [separate four-pair block](results/server-batch/feedback/summary.csv),
`full` delivered 342,401/s with a fixed limit and 334,191/s with
feedback. The median [paired change](results/server-batch/feedback/paired.csv)
was −3.1%. The feedback limit averaged 128 and the controller estimated
342 µs of residence against a 700 µs target. The controller never saw
pressure in the measured full-group windows. Its helper shares the
server CPU. These trials include the cost of collecting its inputs
and trace, so they cannot separate those costs from host variation.
At 200k/s and 300k/s the median paired differences were below 0.2%.

## How wide should a group be?

**Use 16 for the saturated 2 ms workload.** The width test kept `full` enabled and
changed only `--server-batch-size`. At 450k/s offered the adaptive
client still sent about 16 GETs per write. Increasing server width won
on every paired seed at each step. The gain diminished as the server
amortized more of the clock cost.

| Width | On time/s | Gain over previous width | Clocks/reply | CPU µs/reply | Reads per SQ publication |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 175,583 | — | 2.25 | 5.71 | 1.00 |
| 2 | 234,273 | +34.5% | 1.31 | 4.28 | 1.85 |
| 4 | 285,695 | +21.0% | 0.82 | 3.51 | 3.49 |
| 8 | 317,793 | +11.7% | 0.57 | 3.15 | 6.30 |
| 16 | 346,801 | +5.8% | 0.45 | 2.89 | 10.49 |

This [separate block](results/server-batch/width/summary.csv) used five
5-second runs per width after one warmup second. Width 1 still pays for
the group machinery. Changes in the table are [medians within pairs](results/server-batch/width/paired.csv).
The hard limit of 16 live GETs per connection stayed fixed.

## How the server groups GETs

One reactor owns a FIFO shared by all connections. Its original
`VecDeque<Waiting>` stores one record per GET. In grouped modes a
`VecDeque<usize>` stores handles into a preallocated `Slab<Group>`.
Each group holds up to 16 GETs from a single receive on one stream.
The server never waits for more frames to fill a group. No lock, wire
format change or client coordination is needed.

| `--server-batch` | FIFO entry | Dispatch and first-read timestamps | SQ publication | Ready queue |
| --- | --- | --- | --- | --- |
| `off` (default) | One GET | Per GET | Per read | Per job |
| `queue` | Group | Per GET | Per read | Per job |
| `clock` | Group | Per slice | Per read | Per job |
| `full` | Group | Per slice | Together for all eligible first reads | One entry per run of ready group members |

A **slice** is the prefix of an entry the server can dispatch now.
With 16 hits ready to dispatch and sufficient read depth, a
[controlled test](src/server/live/batching.rs#L171) observes 33 policy
clock reads in `queue` through read preparation. One timestamps the
receive, 16 check dispatch and 16 check the first reads. In `clock` and
`full` this falls to **three**. `full` also publishes all 16 reads to
the submission queue (SQ) in one operation. The kernel still sees
16 independent requests and returns 16 completions.

The shared limit is **128 GETs**, including pending and active work.
Each GET consumes its own credit, deadline, lookup and reply. If only
part of the group fits the read depth, the suffix keeps its place and
its original time budget. A single slow read cannot hold the other
members back. Once a reply has started, its bytes must finish before
another frame starts on that stream.

## One run from client writes to kernel entries

The first `full` trial at 450k/s used seed 4101. These are **whole-run**
counts over 11 seconds, including the one-second warmup. They show how
the size of a group changes between stages. The client kept eight
connections open throughout.

| Boundary | Count | What crossed it |
| --- | ---: | --- |
| Scheduled starts | 4,950,000 | 1,037,678 were skipped locally before transmission |
| Request writes | 247,883 | 3,912,322 GETs sent |
| FIFO entries | 245,142 | 15.96 admitted GETs per entry |
| Dispatch slices | 354,035 | 11.05 GETs per nonempty prefix |
| Misses | 198,126 | Header only, with no file read |
| SQ publications | 353,690 | 10.50 independent reads per publication |
| Kernel submission calls | 116,077 | 32.00 reads per call on average |
| File read completions | 3,714,196 | One 4 KiB read per hit |
| Ready runs | 412,709 | A group can become ready in several waves |
| Socket output calls | 412,705 | 9.48 frames per call |
| Verified on time | 3,912,322 | Every transmitted GET in this trial |

TCP can combine or split writes, so client groups need no server-side
identifier. The FIFO peaked at 96 waiting GETs and 10 queued groups.
All 245,142 groups were released. The 3,714,196 hits plus 198,126
misses account for every admitted GET. The [raw trial](results/server-batch/stages/trials.jsonl.gz)
also records the high-water marks of 32 file reads, 64 buffers and 128
outstanding GETs.

## What the shared clock check can miss

Every hit must pass its own budget check against the fresh pre-read
timestamp. An interruption while preparing the SQEs could make that
timestamp stale. In 32 separate [instrumented trials](results/server-batch/audit/runs.csv),
`--batch-audit` sampled time again immediately after preparing each
read group. The extra sample changes throughput, so these runs are
excluded from the performance comparison.

| Instrumented mode | Groups checked | First reads checked | Expired by second sample | Largest gap |
| --- | ---: | ---: | ---: | ---: |
| Shared clocks | 1,423,482 | 12,154,981 | 0 | 27 µs |
| Full grouping | 1,386,532 | 11,786,667 | 0 | 23 µs |

This covers the gap through SQ publication. The reactor can still
process more work before flushing, and the kernel can schedule reads
later. The check gives no hard guarantee of a timely kernel start.

## What changes at 500 µs

At **100k/s** the [ordinary tight-deadline comparison](results/server-batch/deadline/summary.csv)
ran each mode seven times for ten seconds after warmup. With the default
adaptive client settings for this experiment, all six native modes
cleared 95k/s in [all 70 measured seconds](results/server-batch/deadline/seconds.csv)
per mode. Redis did so in 69. The median measured client limits were
eight live GETs and four per write.

| Server | On time/s | Timely p99 | Slowest second |
| --- | ---: | ---: | ---: |
| Individual FIFO entries | 99,958 | 450 µs | 99,017 |
| Shared clocks | 99,999 | 369 µs | 99,208 |
| Full grouping | 99,990 | 361 µs | 97,850 |
| Individual entries with feedback | 99,934 | 448 µs | 99,156 |
| Shared clocks with feedback | 99,998 | 370 µs | 99,769 |
| Full grouping with feedback | 99,974 | 382 µs | 96,970 |
| Redis | 99,970 | 437 µs | 67,087 |

### A separate failure under severe overload

At 300k/s with **500 µs** deadlines the eight diagnostic runs delivered
only **five timely replies across 9.6 million measured starts**. Few
GETs even reached a file read. In all 32 generator traces, consecutive
20 ms windows began with live/batch limits of 8/1, 4/4, 2/2 and 1/1.
The [client](src/client/adaptive.rs#L35) halves its live cap when less
than a quarter of sent requests complete on time in a window.

The waiting FIFO still allowed 16 GETs. Mean wait for queued attempts
was about 468 µs, leaving roughly 32 µs of the original budget before
accounting for other delays. The server's configured feasibility check
requires 35 µs. Including warmup, it classified 9,378,698 of 10,739,930
received GETs as infeasible (87.3%). A client that rarely sends a
group gives the server little opportunity to share work.

The [uninstrumented repeat](results/server-batch/stress/runs.csv)
confirmed the collapse. Across four 4-second observations per server,
the original adaptive client delivered 48 timely GETs with `full`,
13 with `clock` and zero with the original FIFO and Redis. Each server
faced 4.8 million measured starts. All four settled at one live GET
per stream. The problem also occurred without a server-side group.

Holding the client at **8 live GETs** allowed about 4,100 timely GETs/s
with full grouping. A target write size of either four or eight
still produced about **one GET per write**. Queued attempts waited
284 µs on average, beyond the 250 µs collection timer. With 16 live
and an eight-GET write target the client averaged 6.80 per write and
`full` reached 38,050 timely GETs/s. That still lost 87% of starts.
See the [four client policies](results/server-batch/stress/summary.csv).

A [gentler start](results/server-batch/ramp/summary.csv) also failed.
The adaptive client received 1,594,361 timely replies for 1.6 million
starts during the one-second warmup at 100k/s across 16 runs.
After the jump to 300k/s,
all 64 generator traces ended at one live GET and one per write.
Across the last three seconds of each run, only 29 of 14.4 million
starts received timely answers.

### Shortening the client queue

The next [four-pair experiment](results/server-batch/backlog/summary.csv)
kept the client write ceiling at four. Within each pair only the
number of waiting slots per stream changed. Results below are median
timely GETs/s with 300k/s offered and 500 µs deadlines.

| Client | Waiting slots | Full grouping | Redis | Native client wait | GETs per native write |
| --- | ---: | ---: | ---: | ---: | ---: |
| Fixed 8 live | 16 | 4,118 | 0 | 284 µs | 1.00 |
| Fixed 8 live | 4 | **200,907** | 117,628 | 110 µs | 4.00 |
| Adaptive up to 16 live | 16 | <1 | 0 | 468 µs | 1.00 |
| Adaptive up to 16 live | 4 | 97,548 | 126,587 | 152 µs | 3.04 |

With fixed limits on the full path, the smaller queue moved losses
earlier. The client skipped 31.66% of starts before sending, while
timeouts fell from 98.63% to 1.36%. The mean waiting time fell below
the 250 µs timer, and the client could again send four GETs together.
The adaptive result ranged from 6,312 to 149,212/s. Two of those
four runs had generators spend long periods at one live GET.

### Confirming the short queue

We repeated the 300k/s, 500 µs workload with **four waiting slots
and at most four GETs per client write**. The server still allowed
16 GETs per stream and 16 per group. Each cell is the median in
**thousands of timely GETs/s** across five new 10-second runs.

| Client live limit | Individual entries | Shared clocks | Full grouping | Full with feedback | Redis |
| --- | ---: | ---: | ---: | ---: | ---: |
| Fixed 8 | 14.7 | 201.4 | 193.4 | 156.1 | 113.1 |
| Adaptive up to 8 | 6.4 | 188.5 | **202.4** | 156.2 | 137.8 |
| Adaptive up to 16 | 6.7 | 164.8 | 168.4 | 168.4 | 130.1 |

With the eight-live adaptive limit, `full` delivered 196,875–209,737/s
across runs. It beat Redis on all five seeds and the 16-live adaptive
client on three. The median outcome was 67.47% on time, 31.96% skipped
and 0.57% timed out. The [slowest measured second](results/server-batch/tight-confirm/seconds.csv)
still delivered 194,285/s.

This setting is a candidate for this workload. The same eight-live
client with `clock` had one run at 76,123/s. Three of its four
generators ended at one live GET. The contraction rule can still
trap a generator at low concurrency. With `full` and server feedback,
estimated residence came close to its 175 µs target at 171 µs, yet
20.94% of starts timed out. Earlier shedding at the client avoids
sending requests that may otherwise go unanswered.

[Client command](README.md#try-the-short-client-queue) ·
[Summary](results/server-batch/tight-confirm/summary.csv) ·
[Individual trials](results/server-batch/tight-confirm/runs.csv) ·
[Server pairs](results/server-batch/tight-confirm/paired.csv)

## Scope and checks

The 13 [measurement blocks](results/README.md#server-batching) contain
644 trials using the same release executable. The host used a Ryzen 9
5900HX with the `hpet` clock source. The
ordinary user (UID 1000) ran io_uring and Redis 8.0.5 on the same
logical CPU in turn. Four generators on separate cores used the same
client policy, schedule, seed and response verification within each
server comparison. They sent
native GETs to the prototype and pipelined single-key RESP2 GETs to
Redis. One in 20 scheduled keys was absent. The 4,096 4 KiB records
were resident in the file cache or in Redis memory. The servers used
different protocols and storage paths. These measurements apply to
this warm, local workload.

Only a complete, correct hit or miss received before its scheduled
deadline counts. A client skip, timeout or rejection earns zero. The
adaptive client can transmit different subsets of the same scheduled
starts. The [offline verifier](scripts/server_batch_report.py)
replays controller decisions, checks the original schedule and per-GET
totals, reconciles group and ring counters and checks final drain.

The [group tests](src/server/live/batching.rs) cover partial input,
overload, expiry, split dispatch, a gated read, disconnect with reads
in flight, a short write across group boundaries and larger values
that need multiple reads. The original splice path remains available.
