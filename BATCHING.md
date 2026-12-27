# Client queues and request batching

[Explore the comparisons offline](results/batching/explore.html) ·
[Client options](scripts/BATCHING-CLI.md) ·
[Experimental protocol](scripts/BATCHING-PLAN.md) ·
[Raw data and checks](results/README.md#client-pacing)

The [follow-up experiment](ADAPTIVE-CLIENT.md) compares these settings
with a client that adjusts its live limit and batch size as traffic changes.
The [matched Redis comparison](REDIS-MATCH.md) tests both client policies
on the same build. A [later experiment](SERVER-BATCH.md) also groups GETs
in the server queue.

**Start with eight live requests and eight waiting per connection for a
2 ms deadline.** Leave the timer off. This raised on-time throughput by
13.9% at 150k/s and 17.5% at 200k/s while keeping median p99 below 1 ms
in the original sweep. If a 150k/s workload can tolerate another 400 µs
of tail latency, try 16 waiting. For the 500 µs deadline at 100k/s, use a
four-request batch with a 250 µs timer. That delivered 99,895 on time
per second, above the 95,000 target.

## What the client does

The original client sends every scheduled GET individually. With a live
limit alone, it skips an arrival whenever all its slots are occupied.
The new **refill** client keeps up to eight live GETs and eight more
waiting per connection, with a 64-slot ceiling across all eight streams.
When a read returns multiple replies, it fills the available slots in a
single write of up to eight ordinary GETs. It can also collect a group for
a bounded time when slots are free. The collection timer is off by default.

## Steady rates with a 2 ms deadline

The [rate sweep](results/batching/steady/summary.csv) used the same
adaptive server throughout. Each cell counts correct, on-time GETs/s.

| Client policy | 150k/s offered | 200k/s offered | 300k/s offered |
| --- | ---: | ---: | ---: |
| Immediate, uncapped | 126,641 | 128,465 | 126,849 |
| Skip when eight slots fill | 116,554 | 120,931 | — |
| Queue and send individually | 135,021 | 136,150 | — |
| **Group refills with no timer** | **144,233** | **150,911** | **149,363** |
| Also collect up to eight for 250 µs | 139,023 | 147,331 | 150,209 |

At 150k/s, the refill policy improved throughput by **13.9%** over
immediate sends, **23.7%** over skipping and **6.8%** over queueing alone.
The range was 141,588–148,880/s, with a median 767/s below the 145k target.
Grouping averaged 4.12 GETs per successful socket write. Server CPU per
completed reply decreased from 7.91 to 6.97 µs. At 200k/s, grouped refills
improved throughput by **17.5%** over immediate sends and exceeded the
150k target. The range was 146,542–160,645/s. Percent changes compare medians.

### What happened to excess load

| Offered per second | Immediate timeouts | Refill client skips | Refill timeouts | Refill timely p99 |
| ---: | ---: | ---: | ---: | ---: |
| 150,000 | 15.57% | 3.84% | 0.00% | 925 µs |
| 200,000 | 35.77% | 24.54% | 0.00% | 883 µs |
| 300,000 | 57.72% | 50.21% | 0.00% | 988 µs |

At 300k offered, roughly half the scheduled requests were turned away
locally. Timely throughput held near 149k/s. A median of zero timeouts in
the measured interval still allows losses in individual trials and during
warmup. Each run includes the full accounting in its raw records.

### Matched client policy across databases

All three clients used grouped refills, eight live plus eight waiting per
connection, and zero deliberate collection delay.

| Offered per second | Prototype | Redis | LMDB TCP |
| ---: | ---: | ---: | ---: |
| 60,000 | 60,000 | 60,000 | 60,000 |
| 100,000 | 99,999 | 100,000 | 99,995 |
| 150,000 | 144,233 | 148,527 | 114,027 |
| 200,000 | 150,911 | 181,494 | 114,277 |
| 300,000 | 149,363 | 196,433 | 111,829 |

Redis retained a throughput advantage at the higher rates. With the
uncapped immediate client, Redis and LMDB answered every transmitted GET
at 200k and 300k but their replies arrived after the 2 ms deadline in
the post-warmup intervals. The matched limits prevented that backlog from
dominating the comparison. LMDB results include our TCP adapter.

### Light load

At 20k scheduled GETs/s, immediate sends and refills both had 52 µs
timely p99. At 60k, both delivered all 60k/s in the median trial, with
p99 of 170 and 146 µs respectively. A compulsory wait of up to 250 µs
raised p99 to 301 µs at 20k and 351 µs at 60k for the same throughput.
At 100k, the same timer let requests group and reduced p99 from 725 µs
with refills to 440 µs. The benefit depends on how quickly each stream
can assemble a group.

### Effect on adaptive admission

At 150k offered, the immediate client's mean server admission limit was
91.5 GETs. The controller estimated 693 µs of mean queued plus active time,
close to its 700 µs target. With grouped refills, the controller settled
at 66 slots and estimated 433 µs. A client with 64 live slots across the
connections usually limits work first. A client timeout can release its
slot while the server is still working.

The mean server FIFO wait fell from 331 to 130 µs. Among requests that
waited in the client FIFO, local wait averaged 281 µs. These means use
different populations. The end-to-end p99 includes local waiting and
changed from 946 to 925 µs. We left the controller algorithm and the
dispatch, file-read and output deadline checks unchanged.

## Should we allow more requests?

The first sweep fell just short at 150k/s. A [second sweep with fresh
seeds](results/batching/capacity/summary.csv) changed either the live
limit or the queue size. All four policies sent up to eight GETs per
write with no timer. Each cell gives **on-time GETs/s and timely p99 in µs**.

| Live and waiting per connection | 150k/s offered | 200k/s offered |
| --- | ---: | ---: |
| 8 live, 8 waiting | 145,929 / 926 | 148,271 / 961 |
| 8 live, 16 waiting | 147,914 / 1,367 | 150,515 / 1,406 |
| 10 live, 8 waiting | 144,907 / 1,104 | 151,602 / 1,206 |
| 12 live, 8 waiting | 143,891 / 1,224 | 146,514 / 1,278 |

The 16-entry FIFO met both median throughput targets. At 150k/s it
reduced local skips from 2.71% to 1.39%, but mean wait among queued
requests rose from 275 to 685 µs. At 200k/s it beat the shorter FIFO
in only two of five paired trials. Increasing the number of live requests
also had a cost. With 12 live at 150k/s, mean server queue time rose
from 127 to 326 µs.

### Independent check against the 2 ms targets

We picked the deeper queue after seeing the second sweep, then compared
the two FIFO sizes with [five new seeds](results/batching/holdout/summary.csv).
Both kept eight live slots per connection. **Neither queue size met both
throughput targets in this independent check.**

| Measure | Target | 8 waiting | 16 waiting |
| --- | ---: | ---: | ---: |
| Timely p99 at 60k/s | ≤400 µs | 301 µs | 194 µs |
| On-time GETs/s at 150k/s | ≥145,000 | 143,053 | **149,579** |
| Timely p99 at 150k/s | | 1,003 µs | 1,292 µs |
| On-time GETs/s at 200k/s | ≥150,000 | **151,480** | 148,501 |
| Timely p99 at 200k/s | | 938 µs | 1,401 µs |
| Recovery after 300k/s | ≤1 s | 200 ms | 300 ms |

At 150k/s the deeper FIFO beat the shorter one in all five pairs and
reduced skips from 4.63% to 0.28%. Its range overlapped Redis with the
same settings (149,148/s median). At 200k/s the shorter FIFO won three
pairs and met the target in four trials. Redis delivered 180,799/s and
LMDB TCP 114,007/s with that policy. Every recovery finished within 400 ms.
The light-load difference varied substantially across runs. Both clients
had enough free slots to send immediately most of the time.

## When the deadline is 500 µs

At 100,000 scheduled GETs/s on eight connections, the next request on the
same stream arrives 80 µs later. An eight-slot window never fills within
the deadline. The client has no natural pause in which to collect work.
A short, deliberate wait helped in this case.

The [timer sweep](results/batching/timers/summary.csv) measured the
following medians on the prototype. Each cell shows **on-time GETs/s**
followed by **timely p99 in µs**. Every configuration in this table uses
eight live slots and eight local queue entries per connection, with a
64-slot shared ceiling.

| Maximum wait | Up to 2 GETs | Up to 4 GETs | Up to 8 GETs |
| ---: | ---: | ---: | ---: |
| 0 µs | 69,108 / 279 | 70,334 / 273 | 69,901 / 273 |
| 50 µs | 70,587 / 332 | 69,939 / 327 | 70,677 / 320 |
| 100 µs | 94,743 / 343 | 93,465 / 362 | 93,611 / 368 |
| 150 µs | 94,441 / 337 | 92,593 / 407 | 94,983 / 412 |
| 250 µs | 95,904 / 334 | **99,895 / 427** | **99,988 / 439** |

Four GETs take about 240 µs to collect. With the 250 µs timer, both larger
settings averaged four GETs per write. A maximum of four lets the arrival
of the fourth GET trigger transmission. With a maximum of eight the timer
usually triggers first. The five-run ranges overlap, so this small
difference in throughput is weak evidence for a preference.

The four-request setting delivered 99,639–99,984 timely GETs/s. The
original immediate client delivered 71,143/s in the median run. Its
271 µs p99 describes only the successes. It lost 28.86% of arrivals to
timeouts, versus 0.10% with the four-request setting. For a lower p99, two
GETs and a 250 µs ceiling delivered 95,904/s at 334 µs, with 4.10% timeouts.

| Client at 100k/s | Prototype | Redis | LMDB TCP |
| --- | ---: | ---: | ---: |
| Immediate | 71,143 | 100,000 | 97,743 |
| Up to four, 250 µs | 99,895 | 99,988 | 96,173 |
| Up to eight, 250 µs | 99,988 | 99,957 | 98,477 |

These rates are limited by the offered load. All three engines saw the
same scheduled keys, arrivals and client options. Redis and the LMDB TCP
adapter answer every transmitted GET. The prototype can shed work. Each
client checks the bytes of every received frame, including late ones.

## Overload, recovery and slow readers

The [pressure trials](results/batching/pressure/summary.csv) went from
20k/s to 300k/s for one second and back to 20k/s. With grouped refills,
the prototype delivered 147,455 timely GETs/s during overload, versus
125,937 with immediate sends. Both policies confirmed recovery in
**200 ms in all five runs**, the earliest possible result. The rule
requires two consecutive 100 ms bins at ≥95% of the pre-burst rate and
p99 within twice the baseline or 250 µs, whichever is higher.

Redis and LMDB also recovered in five of five runs with grouped refills.
Their slowest confirmations took 300 and 600 ms respectively. Neither
recovered within one second with uncapped sends. They continued to
serve older requests that had already missed their deadlines.

In a separate 100k/s run, connection zero stopped reading for the first
second. The table shows median timely GETs/s on the prototype during the
second 500 ms of the pause, plus that connection's final 500 ms after
resuming. Each stream was offered 12,500/s.

| Shared slots | Other seven, normal reads | Other seven, one paused | Slowest of seven during pause | Resumed stream at end |
| ---: | ---: | ---: | ---: | ---: |
| 64 | 87,500 | 87,480 | 12,492 | 12,500 |
| 32 | 87,050 | 87,278 | 12,364 | 12,488 |

The paused stream delivered zero on time during the measured pause.
The smaller shared cap reached 32 while the eight individual limits
would have allowed 64. No live or waiting limit was exceeded. Timeouts
release client slots even when the server still owes a response.

## Larger files and cold starts

The [storage tests](results/batching/storage/summary.csv) used 512 MiB of
values and scheduled 60k/s for one second, including the first request.
With a resident file the prototype delivered 60,000/s with either client.
Grouped refills gave 60,000/s on Redis and 59,994/s on the LMDB adapter.

Starting with 0% of the private data file resident, the prototype did
slightly worse with refills. On-time throughput fell from 58,482 to
57,614/s and p99 rose from 882 to 1,024 µs. The five-run ranges overlap.
Roughly 37% of the file was resident at the end. This measures a cold
start followed by warming. It does not estimate sustained disk throughput.

The LMDB TCP adapter delivered only 44/s and 47/s on time from cold.
It did return all 60,000 replies per run, nearly all after the deadline.
The [adapter](src/lmdb_baseline.rs) runs one blocking worker per stream,
all pinned to one CPU. Requests on a stream wait behind earlier reads.
Redis was preloaded in memory and has no cold-file row.

## How to read these results

The six suites covered **965 trials and 250,800,000 scheduled GETs**.
The client sent 213,136,114 GETs and verified 206,868,117 complete replies.
The remaining 6,267,997 matched the prototype's silent drops. All client
and server limits held. No request write was partial or blocked in these
loopback runs. [Fault tests](src/client/tests.rs) separately exercised
blocked writes and every split position within four native or RESP GETs.

All performance figures use five paired trials per setting on this host.
The client counts a hit or confirmed miss only after receiving the complete
correct frame before the logical deadline. Skipped arrivals, expired local
work, server refusals, silent drops and late replies all earn zero.
The client clock starts at the scheduled arrival, even when batching.
Latencies describe timely replies. The reported p99 is the largest phase
p99 per run, followed by the median across runs.

The tests ran on loopback as UID 1000 outside the restricted sandbox on
Linux 7.0.0-44-generic, an AMD Ryzen 9 5900HX and an HPET clock. The
reactor and admission sampler shared CPU 4. Four load generators used
CPUs 8, 10, 12 and 14. The comparison used Redis 8.0.5 and the project's
LMDB TCP adapter. Each server instance used one CPU. Kernel work can run
elsewhere. The standard fixture held 16 MiB of 4 KiB records, with one
scheduled miss every twenty requests. Results on a different machine,
network, request pattern or value size may differ substantially.

The timer runner stopped after saving 162 trials. All 162 saved
records were revalidated against the same binary hashes, settings, seeds and
trial order before continuing. The interruption and resume are
[recorded](results/batching/timers/resumes.jsonl).
