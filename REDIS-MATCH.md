# io_uring and Redis with the same adaptive client

This comparison used **one server FIFO entry per GET**. The follow-up
[server batching experiment](SERVER-BATCH.md) reruns Redis alongside
grouped queues, shared timestamps and grouped read submission.

[Explore the measurements](results/redis-match/explore.html) ·
[Run the comparison](scripts/REDIS-MATCH-PLAN.md#reproduce) ·
[Check the data](results/README.md#per-get-redis-match)

The [design overview](DESIGN.md) describes the measured read path.
[One full run](TRANSACTIONS.md#one-run-from-starts-to-replies) follows
the counts from scheduled starts to verified replies.

**At 200,000 GETs/s, the prototype delivered 91.0% of Redis throughput
with fixed admission and 88.5% with feedback.** Redis won every paired
run. The fixed server stayed above the 175k/s goal in 178 of 180
measured seconds. Feedback met that goal less consistently, even though
its median run also cleared 175k/s.

## Sustained load at 200k/s

Each server ran six times for 30 measured seconds after one second of
warmup. The same adaptive client used eight persistent connections,
4 KiB values and a 2 ms deadline. Rates are medians of correct replies
received on time. The p99 column gives the median of each run’s worst
one-second p99 among on-time replies.

| Server | On time/s | p99 | Skipped at client | Timed out | Seconds ≥175k/s | Slowest second |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Redis 8.0.5 | **199,058** | 1,405 µs | 0.47% | <0.01% | 180/180 | 195,782 |
| io_uring fixed | **181,177** | 1,617 µs | 9.41% | <0.01% | 178/180 | 173,704 |
| io_uring feedback | **176,173** | 1,728 µs | 11.51% | 0.41% | 123/180 | 164,990 |

The gap came almost entirely from **skips at the client**. Out of
[36 million measured starts per server](results/redis-match/sustained/runs.csv),
the client skipped 3,470,065 for fixed admission and 145,907 for Redis
when its queues filled. Only 78 and 87 timed out, respectively.
Both clients sent nearly 16 GETs per write. Among requests that queued
at the client, the mean wait was 406 µs for fixed admission and 323 µs
for Redis.

All six fixed runs averaged at least 175k/s. Five feedback runs did.
Feedback kept an average limit of 126 out of 128 and estimated 655 µs
on the server against a 700 µs target. Unanswered requests accounted
for 0.39% of scheduled starts, most of its timeouts. For this steady
workload, fixed admission is the better throughput baseline.

[Run summaries](results/redis-match/sustained/summary.csv) ·
[Paired differences](results/redis-match/sustained/paired.csv) ·
[Every measured second](results/redis-match/sustained/seconds.csv)

## Where throughput separates

The 200k/s test limits Redis to 200k/s even if it can handle more.
With 300k/s offered, Redis delivered **19.9% more on-time GETs than
the fixed prototype**. The prototype delivered **83.4% of Redis
throughput** with fixed admission and **81.8%** with feedback.
Redis led fixed admission by 33,418–40,599/s across the
[six pairs](results/redis-match/saturation/paired.csv).

### Ten seconds at 300k/s

| Server | On time/s | Timely p99 | Skipped at client | GETs per client write | Server CPU per reply |
| --- | ---: | ---: | ---: | ---: | ---: |
| Redis | **217,553** | 1,483 µs | 27.48% | 16.00 | 4.60 µs |
| io_uring fixed | **181,409** | 1,649 µs | 39.53% | 16.00 | 5.52 µs |
| io_uring feedback | **177,894** | 1,617 µs | 40.68% | 15.92 | 5.63 µs |

Each server used nearly one full CPU. Fixed admission cost about
**0.93 µs more CPU per reply** than Redis. Client writes were already
full. The measured group sizes above use complete client control windows
after warmup. Counting only timely 4 KiB hits, Redis returned 806 MiB/s,
fixed admission 673 MiB/s and feedback 660 MiB/s.

**An open question was the cost of reply batching.** The prototype
completed 9.48 replies per output call with fixed admission. Redis
reported 15.97 replies per INFO write event. These counts cover the
whole trial and use different definitions, so they cannot establish
the cause of the gap. To isolate the cost, compare
how many replies are ready together and how much CPU the prototype
uses when it sends them individually or in groups. Keep the client,
deadline checks and file reads unchanged.

[Overload measurements](results/redis-match/saturation/summary.csv) ·
[Individual trials](results/redis-match/saturation/runs.csv) ·
[Earlier write grouping experiment](DIAGNOSIS.md#3-pipelining-helps-more-when-replies-share-a-write)

### Short runs across eight rates

In the [short rate sweep](results/redis-match/sweep/summary.csv) both
Redis and the fixed-admission prototype delivered the entire offered
rate in the median run through 150k/s. At 150k/s their timely p99s
were 687 µs and 695 µs respectively. At 180k/s they still came
within 201 GETs/s of each other. Redis had lower timely p99 there,
1,051 µs versus 1,291 µs. Above that point the prototype stayed
near 180k/s and Redis continued to gain throughput.

Each row shows median **correct GETs/s before the 2 ms deadline** over
six trials per server. These are fresh two-second trials with the first
500 ms excluded. A hit needs the correct 4 KiB body. A confirmed miss
also counts. Skips, timeouts and refusals earn zero.

| Offered/s | Redis | io_uring fixed | io_uring feedback | Fixed as % of Redis |
| ---: | ---: | ---: | ---: | ---: |
| 60,000 | 60,000 | 60,000 | 60,000 | 100.0% |
| 100,000 | 100,000 | 100,000 | 99,974 | 100.0% |
| 150,000 | 150,000 | 150,000 | 149,971 | 100.0% |
| 180,000 | 180,000 | 179,799 | 177,477 | 99.9% |
| 200,000 | 199,972 | 180,280 | 177,184 | 90.2% |
| 220,000 | 212,563 | 181,898 | 178,575 | 85.6% |
| 250,000 | 215,749 | 183,379 | 179,170 | 85.0% |
| 300,000 | 220,005 | 180,708 | 179,244 | 82.1% |

In [all six matched runs](results/redis-match/sweep/paired.csv) at each
rate from 180k/s through 300k/s, Redis completed more GETs on time than
either native mode. The 180k gap was small. By 300k, Redis led the fixed
server by 36,126–41,089/s across the six pairs.

## Did adaptive batching close the gap?

**It narrowed the gap, and Redis also benefited.** The earlier
[180,799/s Redis result](BATCHING.md) used eight live slots per
connection with immediate refills. Comparing that number to our new
181k/s would mix two client policies. We reran the eight-slot client
on the current build and compared it to the adaptive client on the
same short schedules and seeds.

| At 200k/s, 2 ms | Earlier client | Adaptive client | Gain | Timely p99, earlier → adaptive |
| --- | ---: | ---: | ---: | ---: |
| Redis | 180,627/s | 199,972/s | +10.7% | 1,168 → 1,150 µs |
| io_uring fixed | 145,654/s | 180,280/s | +23.8% | 1,080 → 1,478 µs |
| io_uring feedback | 147,146/s | 177,184/s | +20.4% | 1,043 → 1,541 µs |

Fixed admission rose from **80.6% to 90.2%** of the Redis median
at 200k/s. It rose from 75.6% to 82.1% at 300k/s. The adaptive client
delivered more on-time GETs on every matching seed for each server at
150k, 200k and 300k/s. The two policies ran in separate blocks.
Changes in host conditions may account for some of the difference.
The policies also changed the waiting queue, live limit and collection
timer together.

[Earlier client](results/redis-match/refill/runs.csv) ·
[Adaptive client](results/redis-match/sweep/runs.csv) ·
[Separate test of concurrency and group size](ADAPTIVE-CLIENT.md#which-matters-more-live-slots-or-group-size)

## Recovery from a burst

On a separate 20k → 300k → 20k/s schedule, the same connections stayed
open for all three one-second steps. During overload, Redis delivered
216,663/s, fixed admission delivered 178,937/s and feedback delivered
173,949/s. All 18 trials recovered. Redis met the recovery test at
200 ms in every trial, the earliest possible confirmation. Both native
modes confirmed by 300 ms in every trial.

Recovery means two consecutive 100 ms intervals reaching 95% of the
pre-burst rate with p99 no higher than twice the baseline or 250 µs,
whichever is greater. The [last 500 ms at 20k/s](results/redis-match/sweep/runs.csv)
delivered the full offered rate in the median run for all three modes.

## Half a millisecond to reply

In the [short trials](results/redis-match/sweep/paired.csv) with 100k/s
offered and a 500 µs deadline, feedback edged out Redis in all six
pairs by a median of just 39 GETs/s. Fixed admission had a 99,730/s
median but fell to 62,131 and 57,580/s in two trials. We repeated this
case on fresh seeds with a longer measurement period to check how
stable that ranking was.

| 100k/s offered, 500 µs | On time/s | Timely p99 | Seconds ≥95k/s | Slowest second |
| --- | ---: | ---: | ---: | ---: |
| Redis | 99,945 | 433 µs | 59/60 | 71,809 |
| io_uring fixed | 99,933 | 451 µs | 50/60 | 529 |
| io_uring feedback | 99,908 | 447 µs | 60/60 | 95,958 |

The longer tests showed **similar medians and very different failure
patterns**. Feedback beat Redis in three of six pairs and had the most
consistent results. Fixed admission averaged just 5,469/s in
[run four](results/redis-match/deadline/seconds.csv). The client got
fewer than 600 timely replies in each of the last nine seconds. All four
generators reduced the live limit from eight to four, then two, then
one, and stayed there. Redis saw a similar reduction in its first run
and recovered within that second. The traces show the initial loss
of timely replies preceded the reductions. They cannot tell us what
triggered that loss.

### Holding the client limits steady

We repeated the same seeds in a [separate set of runs](results/redis-match/pin4/summary.csv).
The client kept eight live slots per connection and aimed for four
GETs per write, the settings it normally chose at this rate. We kept
the same waiting queue and flush rules. **Both prototype modes met
95k/s in all 60 seconds**. Redis met it in 59. The medians were
99,899/s for fixed admission, 99,965/s for feedback and 99,843/s for
Redis. The lowest second for fixed admission rose from 529 to 96,167.

For this 500 µs workload I would use server feedback. It met the
per-second goal with both client policies. Holding the client limits
steady also looks promising. This follow-up ran later and began with
groups of four immediately, so the result cannot isolate the effect of
changing limits or rule out another stall.

[Adaptive client](results/redis-match/explore.html#longtight) ·
[Static client](results/redis-match/explore.html#pintight) ·
[Static results by second](results/redis-match/pin4/seconds.csv)

## What the comparison measures

The [six archives](results/README.md#per-get-redis-match) cover 306
trials and 296,280,000 scheduled starts, including warmup. The runner
checked every returned value and reconciled client and server counts.

- Each server ran alone on the same logical CPU on a Ryzen 9 5900HX.
  The io_uring sampler shared that CPU when enabled. Four other physical
  cores ran the same Rust load generator. Eight TCP connections persisted
  throughout each trial on loopback. Runs used the ordinary user account
  outside the restricted sandbox.
- Each trial started a fresh server. Redis 8.0.5 ran without persistence
  with one I/O thread. We loaded the same 4,096 keys and values into its
  private instance. The prototype used its resident 16 MiB data file,
  buffered io_uring reads and grouped socket writes. Its file data
  was already in cache. Every twentieth scheduled GET used a missing key.
- **Fixed** allows 16 queued plus active GETs per connection and 128
  overall. **Feedback** starts at 32 total with the same hard limits.
  It targets 700 µs of mean server time with the 2 ms budget, and 175 µs
  with the 500 µs budget.
- The [adaptive client](ADAPTIVE-CLIENT.md) uses the same policy for
  both databases, capped at 16 live and 16 waiting per connection with
  groups of up to 16 independent GETs per write. It uses RESP2 for
  Redis and the native protocol for the prototype. The key schedule and
  logical start times match within a repetition. Which requests make it
  onto the wire depends on replies and available slots.
- The prototype receives the remaining time budget with each GET and can
  drop work at the server. Redis receives ordinary GETs. The client
  applies the same deadline to replies from either server. A request
  releases its client slot on reply or expiry, even if a late response
  is still outstanding.
- The client verifies every returned frame, including late replies. It
  measures latency from the original scheduled start, including client
  waiting. Timely p99 is the median across runs of each run's worst
  measured phase p99. It excludes failed requests. Read it together
  with on-time throughput, skips and timeouts.
- Server CPU per reply divides process CPU time by the number of
  replies, including late ones. It covers warmup and drain. The Redis
  counters come from INFO snapshots around the client run. This
  measure includes protocol handling and any polling. It cannot isolate
  the cost of a lookup or an io_uring read.
- The six repetitions cover every ordering of the three configurations.
  Throughput percentages divide server medians. Paired differences
  subtract Redis within each repetition before taking the median.
  Measurements within a run share the same queues and history. This
  experiment covers warm reads on one host. It cannot predict cold
  storage, write traffic, longer network round trips or the best
  independently tuned configuration of each server.
