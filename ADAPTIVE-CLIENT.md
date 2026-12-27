# Adaptive batching on the GET client

[Explore the measurements](results/adaptive-client/explore.html) ·
[Run the client](README.md#try-adaptive-client-batching) ·
[Experiment design](scripts/ADAPTIVE-CLIENT-PLAN.md) ·
[Audit the archive](results/README.md#adaptive-client)

The [matched Redis comparison](REDIS-MATCH.md) applies the recommended
16-slot ceiling and adaptive grouping to both databases. The fresh
30-second trials found similar median throughput, with more seconds
below 175k/s when server feedback was active. See the
[per-second comparison](REDIS-MATCH.md#sustained-load-at-200ks).

## Recommendation

**Use `--adaptive-client --max-live 16` with this server and the 2 ms
deadline.** Each connection has room for one full group of 16. With
server feedback and 200,000 offered GETs/s, this setting delivered
**177,583 verified on-time GETs/s** in the median 30-second run. All five
runs averaged above 175k/s. **140 of 150 seconds** cleared the target.
The cost was higher latency among successful requests and more arrivals
declined at the client.

For this steady workload, the fastest tested combination was the same
adaptive client with the **server fixed at 128**, delivering **182,116/s**
in a separate paired check. Keep server feedback as a separate decision.
Only the feedback mode targets mean server time as load changes. Neither
mode guaranteed 175k every second. The new client behavior is opt-in.

[Explore the two ceilings](results/adaptive-client/explore.html#cap200) ·
[Paired runs](results/adaptive-client/ceiling/runs.csv) ·
[Every measured second](results/adaptive-client/ceiling/seconds.csv) ·
[Compare server modes](results/adaptive-client/explore.html#server200)

### The test that changed the recommendation

The initial experiment allowed 32 live requests per connection. A
[separate comparison](#which-matters-more-live-slots-or-group-size)
showed that 16 live slots could fill groups of 16. We then changed
only the adaptive client's `--max-live` setting and repeated the
comparison with five new seeds and the adaptive server. Neither the
server nor the client had advance knowledge of the next rate.

| 200k/s offered, 2 ms deadline | 16 live | 32 live |
| --- | ---: | ---: |
| Median on-time GETs/s | **177,583** | 174,075 |
| Range of 30-second averages | 176,310–178,178 | 173,625–174,916 |
| Runs averaging at least 175k/s | **5/5** | 0/5 |
| Seconds at or above 175k/s | **140/150** | 39/150 |
| Slowest second | 162,958 | 167,896 |
| Timely p99 | 1,656 µs | **1,361 µs** |
| Skipped at the client | 11.17% | 0.52% |
| Timed out | **0.07%** | 12.45% |
| GETs per request write | 15.74 | 15.89 |

The smaller ceiling increased throughput in every pair. The difference
between the two throughput medians was 3,508/s. Computing the difference
within each pair first gives a [median gain of 3,379/s](results/adaptive-client/ceiling/effects.csv).
Timely p99 here is the median of each run's worst one-second p99.
Every failed start still counts against throughput. Percentages are
separate medians of shares of scheduled starts.

**The benefit came from limiting excess work while keeping writes full.**
The server accepts up to 16 requests per connection. A 32-slot client
could get well ahead of that. With 16, the median count of server drops
for lack of room fell from 770,188 to 5,458 per trial including warmup.
The smaller ceiling kept more requests waiting locally and skipped new
arrivals when the FIFO filled. Among requests that queued locally, mean
wait increased from 326 to 422 µs. For this workload the trade was
more on-time replies and fewer timeouts at the expense of higher p99.

At [60k/s](results/adaptive-client/explore.html#cap60), **both clients
delivered every scheduled GET** in the measured intervals, three million
per policy. Median worst-second p99 was 307 µs with 16 and 316 µs with
32. The 16-slot variant met the 400 µs goal in 49 of 50 seconds, peaking
at 402 µs. The 32-slot variant passed in all 50. Both used eight live
slots and sent individual GETs at this load.

On the [continuous ramp](results/adaptive-client/explore.html#capsteps),
16 live delivered 177,887/s during the 300k/s burst, versus 172,680/s
with 32. Both confirmed recovery within 300 ms in all five runs per
policy. The smaller ceiling also had one weak 150k/s step at 144,248/s
with 1,676 µs p99. Its median there was 149,886/s with 619 µs p99.

**Where the dips remain.** In all ten below-target seconds with the
16-slot client the server changed its admission limit, while client
settings held steady. In the slowest second, the server limit reached
97 and the measured client windows averaged 12.94 GETs per write.
The server also adjusted in 33 successful seconds. That correlation
prompted a final control with the same client and fixed server admission.

### Does the 16-slot client still need server feedback?

For steady throughput on this host, **fixed admission won all five
pairs**. We held the adaptive client ceiling at 16, offered 200k/s and
changed only the server mode. Both servers had a hard cap of 128.
These [30-second runs](results/adaptive-client/server/summary.csv) used
fresh seeds, so their feedback control differs slightly from the earlier
ceiling comparison. Each mode met the run-average target five times.

| Server admission | Median on time/s | Seconds ≥175k | Slowest second | Timely p99 | Skipped |
| --- | ---: | ---: | ---: | ---: | ---: |
| Adaptive, 700 µs target | 177,799 | 130/150 | 166,274 | 1,658 µs | 11.07% |
| Fixed at 128 | **182,116** | **147/150** | 168,626 | 1,636 µs | 8.94% |

The [paired gain](results/adaptive-client/server/effects.csv) from
fixing the limit ranged from 41 to 7,204/s with a median of 3,502/s.
The direction of the p99 difference varied. In the feedback runs,
the sampler consumed a median 1.08% of the shared CPU, the average
limit was 127.6 and the server estimated 656 µs of mean queued plus
active time. This test includes both sampling and the effect of changing
the limit. It cannot isolate their respective costs.

In the [feedback traces](results/adaptive-client/server/seconds.csv),
14 of 55 seconds with admission changes fell below target, compared with
6 of 95 without changes. Fixed admission missed three seconds as well.
Slow service can itself trigger a limit change. The experiment supports
fixed admission for this particular sustained workload. It leaves open
how well a fixed cap would protect latency during slower storage, a
changing mix of requests or a larger population of clients.

## How the original 32-slot ceiling performed

The first four suites used the opt-in mode's default ceiling of 32 live
GETs per connection. At 200,000 offered GETs/s, the median over five longer
trials was **174,799 verified on-time GETs/s**. One run averaged at least
175k and 72 of 150 measured seconds met that target. At 60k/s the same
configuration served every request in the longer checks and stayed under
400 µs p99 in all 50 measured seconds. With both controllers enabled,
the client met the recovery criterion within 400 ms in all ten overload
tests.

The client sent individually at light load, grouped eight at moderate
load and collected up to 16 GETs per write at high load. The new mode
is opt-in. The original eight-slot refill client still offers lower
latency under overload when peak throughput matters less.

### Ten seconds versus thirty

At 200,000 scheduled GETs/s with a 2 ms deadline, the adaptive client and
adaptive server delivered **175,847 verified on-time GETs/s** in the median
ten-second run. That was 17.0% above the eight-slot client. Four of five
runs averaged at least 175k. **40 of the 50 measured seconds** cleared
that mark. The slowest second delivered 167,247, so treating 175k as a
minimum would overstate what we measured.

The [longer check](results/adaptive-client/holdout/runs.csv) used fresh
seeds, the same executable, a one-second warmup and the same settings.
At 200k/s, the five 30-second averages ranged from 172,680 to 175,654/s.
The mean over all 150 seconds was 174,448/s, with a low of 165,773/s.
Median timely p99 was 1,371 µs. The client skipped 0.47% of starts and
12.13% timed out. Each statistic is a separate median across runs.

At 60k/s, each light-load check ran ten measured seconds. Both the adaptive
and the eight-slot clients delivered all three million scheduled GETs per
policy. The median of the worst one-second p99 per run was **259 µs**
for adaptive and **363 µs** for eight slots. The highest one-second p99
was 308 and 462 µs respectively. Both clients sent individual requests
at this rate, so the observed difference could reflect run variation.

### How the limits work

The client uses only past traffic on each generator. It starts with eight
live slots per connection and sends immediately. Every 20 ms it estimates
what group will fit from recent arrivals and how many slots the stream
can use from timely completions, actual writes and FIFO wait. The server
independently adjusts its admission limit roughly every 4 ms. It still
permits at most 16 active plus waiting requests per stream and 128 total.
A client slot can also represent work in transit or a silent drop awaiting
the original deadline.

## What changed at steady load

The [sustained comparison](results/adaptive-client/sustained/summary.csv)
crossed four client policies with two server modes. All figures below
use five paired runs with a one-second warmup and ten measured seconds.
The p99 column is the median of the worst one-second p99 in each run.
Only full, correct hits and confirmed misses received before expiry count
toward the rate. The denominator includes every scheduled arrival.

| Client | Server feedback, on time/s | Fixed server, on time/s | Timely p99 with feedback | Seconds at ≥175k with feedback |
| --- | ---: | ---: | ---: | ---: |
| 8 live, immediate refills | 150,308 | 151,743 | 986 µs | 0/50 |
| 32 live, early refills | 169,241 | 175,549 | 1,344 µs | 10/50 |
| 32 live, prefer full groups | 175,037 | 177,299 | 1,369 µs | 18/50 |
| Adaptive, up to 32 live | **175,847** | **177,702** | **1,317 µs** | **40/50** |

**Fuller writes account for much of the gain.** The eight-slot client
refills slots whenever they open. The early-refill control raises the
window and collects up to 16 GETs, but a freed slot can still trigger
a small send under pressure. The full-group control waits briefly for
enough room on a stream. It has the adaptive client's dispatch and idle
rules with both limits frozen at their maxima. It almost matched the
adaptive median at 200k/s.

With server feedback, the eight-slot and adaptive clients averaged 4.96
and 15.70 GETs per write respectively across the full trials. Server CPU
per completed reply fell from 6.66 to 5.70 µs. The cost was a higher p99
and more work sent to the server. The eight-slot client skipped 24.85% of
starts locally with a median timeout rate of zero. The adaptive client
skipped 0.41% and timed out on 11.66% of scheduled requests. The throughput
gain includes both kinds of loss.

### Did the two controllers interfere?

At a steady 200k/s the client usually settled at 32 live and 16 per group
and the server's time-weighted limit was 127.9. The server estimated
591 µs of mean queued plus active time against a 700 µs target. In eight
of the ten [seconds below target](results/adaptive-client/sustained/seconds.csv),
neither controller changed its limits in the complete windows measured
inside that second. The slowest second did see changes in both controllers,
with the server limit briefly reaching 89. These observations do not
establish which event caused the slowdown.

The [30-second trials](results/adaptive-client/holdout/seconds.csv)
tell a similar story. In 66 of 78 below-target seconds neither limit
changed in the complete windows. All 78 averaged at least 15.93 GETs
per write in the measured client windows. Median server time was 599 µs
in below-target seconds and 592 µs in the rest. Since writes were already
nearly full, repeatedly retuning the client is unlikely to close the
remaining gap on its own.

In the [paired comparisons](results/adaptive-client/sustained/effects.csv),
enabling server feedback with the adaptive client changed throughput by
a median of −1,548/s, with differences from −7,720 to +2,341/s. To check
interaction, we compared the adaptive client's advantage over the
full-group control with each server mode, then subtracted those two
advantages within each repetition. The median difference was +2,135/s.
It was positive in three of five pairs. The direction varied and the
server was usually near its ceiling, so this offers little evidence for
a reliable benefit from running both loops at a constant rate.

## Which matters more, live slots or group size?

**Give a batch enough room to start. Additional live slots can hurt.**
In the [fixed-limit comparison](results/adaptive-client/limits/summary.csv)
we kept the queue at 16 per stream, the shared ceiling at 256 and the
collection limit at 1 ms. Each client used the full-group rule and the
same feedback server. We varied the live slots per stream and maximum GETs
per write at 200k/s. These are five-run medians with five measured seconds
after one second of warmup. Actual write size includes warmup and drain.

| Live slots | Group limit | GETs per write | On time/s | Timely p99 | Skipped | Timed out |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 8 | 8 | 7.96 | 165,733 | 1,293 µs | 17.13% | 0.00% |
| 16 | 8 | 7.14 | 167,434 | 1,722 µs | 15.80% | 0.87% |
| 16 | 16 | 15.74 | **177,531** | 1,539 µs | 11.22% | 0.04% |
| 24 | 8 | 6.75 | 161,996 | 1,568 µs | 3.80% | 15.20% |
| 24 | 16 | 15.87 | 177,311 | 1,497 µs | 6.46% | 4.93% |
| 32 | 8 | 7.88 | 157,452 | 1,196 µs | 0.02% | 21.26% |
| 32 | 16 | 15.99 | 174,890 | 1,329 µs | 0.50% | 12.12% |

Doubling group size increased throughput in **all 15 pairs**. The
[median paired gains](results/adaptive-client/limits/effects.csv) were
9,816/s at 16 live, 15,757/s at 24 live and 17,510/s at 32 live.
Holding group size at 16 and increasing the live ceiling from 16 to 32
reduced throughput in four of five pairs, by a median 2,569/s. It also
reduced timely p99 by 233 µs. With groups of eight, increasing the same
ceiling cut throughput in all five pairs.

At 16 live the client can fill a write the size of the server's entire
per-connection allowance. At 32 live it can start another group while
the first is in flight. This helps the client empty its queue sooner,
but the server can already be full. The resulting timeouts tie up slots
until expiry. That explains why a higher send rate can coexist with fewer
timely responses. The smaller ceiling moved most losses to the client.
Those skips count against throughput just like timeouts.

## Where adaptation helps with a 32-slot ceiling

The [short rate sweep](results/adaptive-client/steady/summary.csv) used
server feedback and measured three 500 ms phases after 500 ms of warmup.
Each row shows medians over five trials. Limits are per connection.
The last two columns give the worst measured phase p99 per run, summarized
in the same way as throughput.

| Offered GETs/s | Deadline | Adaptive live / group limits | Adaptive on time/s | Adaptive p99 | Fixed full-group p99 |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 20,000 | 2 ms | 8 / 1 | 20,000 | 53 µs | 53 µs |
| 60,000 | 2 ms | 8 / 1 | 60,000 | 145 µs | 173 µs |
| 100,000 | 2 ms | 20 / 8 | 100,000 | 866 µs | 1,317 µs |
| 150,000 | 2 ms | 24 / 8 | 149,990 | 786 µs | 1,219 µs |
| 200,000 | 2 ms | 32 / 16 | 176,775 | 1,308 µs | 1,321 µs |
| 300,000 | 2 ms | 32 / 16 | 174,245 | 1,475 µs | 1,492 µs |
| 100,000 | 500 µs | 8 / 4 | 99,983 | 442 µs | 431 µs |

At 100k and 150k/s, **groups of eight saved about 450 µs of tail
latency** against always aiming for 16, at nearly identical throughput.
At 100k/s the simpler eight-slot refill client still delivered 99,997/s
with 692 µs p99. That is a better trade if the workload stays there.
At 150k/s the adaptive client beat the refill client in all five pairs
on throughput and lowered the median p99 from 891 to 786 µs.

The idle rule matters at low rates. At 60k/s each connection receives a
GET about every 133 µs. A gap of about 118 µs is enough to flush the
full-group and adaptive clients, so both sent one GET per write. The
early-refill client collected eight and recorded 1,316 µs p99. The
adaptive client met the 400 µs goal in four of five short runs. In the
outlier, p99 reached 478 µs despite immediate sends and zero client
queueing. The server dropped one request.

With a **500 µs deadline** the controller selected the same eight live
slots and four GETs per group as the hand-tuned timer client. All five
adaptive runs exceeded 95k/s. The timer client delivered 99,988/s with
424 µs p99. Immediate refills delivered only 68,666/s. Their 290 µs
p99 excludes the 31.3% of requests that timed out.

## Recovery with a 32-slot ceiling

With both controllers active, the [continuous ramp](results/adaptive-client/changes/summary.csv)
went from 20k/s up to 300k/s, held there for one second, then returned
to 60k/s and finally 20k/s. A second schedule jumped directly from
20k/s to 300k/s and back. These tests retained the same connections,
queues and controller state across changes.

| Schedule | On time/s during overload | First 500 ms back, on time/s | First 500 ms back, p99 | Next 500 ms, p99 | Recovery, median / worst |
| --- | ---: | ---: | ---: | ---: | ---: |
| Ramp, return to 60k | 173,746 | 59,966 | 257 µs | 162 µs | 300 / 400 ms |
| Burst, return to 20k | 172,416 | 19,992 | 52 µs | 50 µs | 200 / 200 ms |

The [client traces](results/adaptive-client/changes/transitions.csv)
show all four generators back at eight live slots and individual sends
within **20.5 ms** of each drop. The server limit stayed at 128 during
the first 500 ms back in the median trial. The client can respond to
sparse traffic on its own, even when admission remains wide open.

The recovery test requires two consecutive 100 ms intervals reaching 95%
of the earlier rate at the same load, with p99 no higher than twice the
earlier value or 250 µs, whichever is greater. It passed within a second
in **all ten** adaptive client and server runs. Recovery measures the
first sustained return to that range. In burst repetition two, p99 rose
again to 899 µs in the third interval after the drop. The first 500 ms
p99 in that trial was 577 µs.

The fixed 32-slot full-group client also handled the ramp well. With
server feedback it delivered 173,978/s during overload, the same 59,966/s
on returning to 60k, and 254 µs p99 on return. Median recovery took
300 ms and the worst took 1,000 ms. The early-refill client delivered
137,667/s during overload and returned with 1,111 µs p99. Its relative
recovery test was easier to pass because its pre-burst latency was high.

## Scope and checks

The seven suites cover **340 trials and 382,950,000 scheduled starts**
including warmup. These are single-host loopback measurements on a
Ryzen 9 5900HX, Linux
7.0.0-44-generic and the HPET clock source. The real io_uring server and
client ran under the ordinary user account (UID 1000) outside the
restricted sandbox. The server and its sampler shared one logical CPU.
Four other CPUs ran four generators with two persistent TCP connections
each. The 16 MiB fixture was in the page cache. Values were 4 KiB and
every twentieth lookup was a miss. Each grouped write carried ordinary
GETs with independent IDs and deadlines.

The client charges each attempt to its original scheduled start, including
time in the local FIFO. A skip means the client declined an arrival at
capacity. A timeout can mean an expired start, a late reply or no reply
at all. With silent overload drops, these last requests occupy client
slots until expiry. The server's estimate of queued plus active time
excludes local waiting and the network. The two traces have slightly
different clock origins.

The runner rotated policy order, started a fresh server per trial and
checked every returned hit and miss, including late replies. The offline
checks replay both control algorithms, reconcile the client and server
counts, and reproduce the tables. Early pilot runs informed the idle
flush rule. All reported comparisons use the same release binary.
The five repetitions show run-to-run variation. Seconds inside one run
share its queues and history. They are not independent replications.
These results do not predict cold storage, other value sizes, network
round trips or the behavior of many independent clients.
