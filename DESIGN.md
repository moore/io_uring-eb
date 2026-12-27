# The read-only GET server

**Design and results · 27 December 2026 UTC**

We built a Rust server that reads one immutable snapshot on Linux, a TCP
client that can keep several GETs in flight on each connection, and a
benchmark that checks every reply. The question is how much useful work
survives when demand exceeds capacity. A correct value or a confirmed
miss earns credit only if the complete reply reaches the client before
its original deadline.

The latest experiments move deadline decisions to **before enqueue**.
The client still applies its original deadline to each reply. With only
a [100 ms background clock](COUNTER-ADMISSION.md), one FIFO entry per
GET delivered **435,962 timely GETs/s** at 450k offered. Redis delivered
219,403/s in the same block. The [hybrid experiment](HYBRID-ADMISSION.md)
uses spare capacity to improve the latency estimate when the server is
frequently empty. A [retirement-driven controller](RETIREMENT.md)
uses the natural gaps between busy periods. It recomputes the estimate
on the last release or after 10,000 admitted GETs retire. This helped
most when the load jumped suddenly and the server needed to increase
its limit quickly. Plain `serve` keeps the original behavior.

[Follow two GETs](#one-connection-two-gets) ·
[Transaction boundaries](TRANSACTIONS.md) ·
[Measured results](#measured-results) ·
[Read your own values](README.md#read-your-own-values) ·
[Run the grouped server](README.md#try-server-batching) ·
[Run with the 100 ms admission clock](README.md#try-a-100-ms-admission-clock) ·
[Try predictive admission](README.md#try-predictive-admission) ·
[Try retirement feedback](README.md#try-retirement-driven-admission)

## One connection, two GETs

**One logical read has one ID.** A TCP connection carries many reads.
A socket write can contain several requests, and a socket read can
return just part of one. Each complete GET faces its own admission
decision and has its own deadline.

We checked this example against the running server. The client sent
**52 bytes in one write** on one connection with a generous 100 ms
budget per GET. ID 12 requested key 783. ID 20 requested key 4096,
just beyond the last key in the default fixture.

```text
Client                    Server reactor                  File I/O
  │                           │                               │
  ├── GET 12 + GET 20 ───────►│                               │
  │                           │ enqueue 12, then 20           │
  │                           │ dequeue 12, prepare a read    │
  │                           │ dequeue 20, find no key       │
  │◄── MISS 20 ───────────────┤                               │
  │                           ├── READ at offset 3,207,168 ──►│
  │                           │◄── 4,096 bytes ready ─────────┤
  │◄── HIT 12 + body ─────────┤                               │
  │    stream reusable        │                               │
```

The client received the 13-byte miss first, then the 4,109-byte hit.
The server admitted and dequeued two requests, submitted one file read,
processed one ring completion and finished two replies. It reserved
4,122 response bytes at the peak. The diagram shows logical order.
The reactor can send a ready miss before it flushes the prepared
reads to the ring. TCP preserves the order of the bytes the server
actually sends. The client matches frames by ID.

The diagram uses one FIFO entry per request. With `--server-batch full`,
if the same two requests arrive in one receive they use **one entry,
two GET credits and one read**. The miss can still leave first.
See [how the grouped FIFO works](TRANSACTIONS.md#how-the-grouped-fifo-works).

**When is the hit finished?** There are three separate answers.

- **File I/O** finishes when the kernel produces a completion. The
  reactor can release the read slot after processing it. The reply
  still owns its buffer and may wait for the socket.
- **Server output** finishes when the local socket accepts the last
  byte. The reactor can retire the job after processing that result.
  It has no confirmation that the client received the value.
- **The client** stops waiting on a complete reply or at its deadline.
  Only a correct, timely answer counts. A timeout can happen while
  either of the other two operations is still running.

[Step through the example and failure cases](docs/get-lifecycle.html) ·
[Reproduce the exchange](TRANSACTIONS.md#reproduce-the-two-get-example)

The walkthrough contains all nine examples and works offline. In a
preview that blocks JavaScript, expand each example to read its steps.
Opening the same file in a browser also gives you Previous and Next
controls and a table of the resources held at each step.

## What runs where

| Lifetime | Owner | Work |
| --- | --- | --- |
| Snapshot | [Offline builder and server](src/fixture.rs) | Write deterministic values and a separate index. At startup, validate ranges and unique keys, load the index into a hash map and keep the data file open read-only. |
| TCP connection | [Client](src/client.rs) and [server](src/server.rs) | Connect and accept once. Keep partial input, request limits and output progress across GETs. The benchmark opens its connections before starting the workload clock. |
| GET attempt | [Client generator](src/client.rs) | Schedule a start, reserve a place in a local queue if needed, send the remaining budget, then verify a hit or miss, record a refusal, or time out. No retries. |
| Admitted GET | [Server reactor](src/server.rs) | Enter the shared first-in, first-out queue (FIFO). The original policy checks feasibility again at its head. Look up the key, reserve resources and schedule work. Ready replies can pass slower reads. |
| Optional group | [Server queue](src/server/groups.rs) | Carry one receive's admitted GETs together. Keep any undispatched suffix at the head. In full mode, retain the group until every member has retired. |
| I/O operation | [Transfer layer](src/transfer.rs) | Submit a file read, collect its completion and advance the exact byte counts. One GET may need no read, one read or several reads. |
| Reply frame | [Per-connection writer](src/server.rs) | Serialize ready frames without interleaving bytes. The first byte commits the server to finishing that frame or closing the connection. |
| Control interval | [Client policy](src/client/adaptive.rs), [server helper](src/admission.rs) or [reactor](src/admission/retire.rs) | Use past traffic to change future client grouping or server admission. The client keeps the original deadline for each GET. |

The server uses one userspace reactor. It polls the listener, connected
sockets and ring, processes completions, reads requests and accepts new
connections. It gives existing writers a turn before dispatching more
work, tries ready writes again, then submits pending ring entries. Its
optional helper samples counters. It never handles a GET or moves data.

The benchmark used **eight persistent connections** split across four
generator threads. The separate `get` command opens one connection for
one lookup. The benchmark protocol has no authentication, session
negotiation or per-request connection setup.

## Which configuration the numbers describe

All variants ship in one binary. Running `serve` with no tuning flags
selects the original transfer path.

| Decision | Original defaults | Redis comparisons |
| --- | --- | --- |
| File data | io_uring splice into a pipe | io_uring read into a reusable slot buffer |
| TCP response | Ring header send and pipe-to-socket splice | Direct nonblocking send or grouped vectored write of ready frames |
| FIFO | One `Waiting` per GET | The same in `off`, up to 16 admitted GETs per entry in `queue`, `clock` and `full` |
| Time checks | Per-request policy and service timestamps | Share arrival time within one receive. In `clock` and `full`, share fresh dispatch and pre-read timestamps per slice. Check before starting output |
| Server capacity | 16 queued plus active per connection, no additional global GET cap | Same 16 per stream, with a fixed 128 total or feedback starting at 32 and capped at 128 |
| Fixed-rate client | Immediate individual sends, no live limit by default | Adaptive grouping, up to 16 live and 16 waiting per stream, up to 16 GETs per write |

`--clock admission` replaces the time checks in the third column.
The reactor applies capacity limits and preserves the zero-budget
rule. A helper alone measures elapsed time, once per 100 ms interval.
The [admission experiment](COUNTER-ADMISSION.md) uses the same buffer
and socket paths on the individual FIFO and grouped server.

`--clock hybrid` can additionally time selected GETs under light load.
It measures from admission to retirement. Those timestamps serve
future admission decisions only. With `--predict-budget` in either
mode, each GET needs enough remaining time to exceed the forecast
from the last control window. This never extends the client deadline.
It can lead to wasted work after admission or to declining a GET
that would have finished. The [comparison](HYBRID-ADMISSION.md)
measures the net effect on timely answers.

`--clock retire` keeps the same pre-enqueue comparison optional.
It needs no sampler thread. The reactor counts admitted work just
before each release. It estimates residence by multiplying that
average depth by the mean interval between retirements while busy.
There is no periodic wakeup while idle. Individual releases have no
timer unless they close an interval or the diagnostic audit is enabled.
The [optional midpoint](RETIREMENT.md#accounting-for-grouped-releases)
also tracks the depth when a run of releases begins. It adds no time
calls. In a [busy trace](results/retirement/midpoint-clock.json),
136,055 GETs took 16 reactor time calls including startup.

The current path still reads the immutable file even when it is resident
in the page cache. It uses the pipe pool to bound active nonempty hits
and size chunks, while the bytes go into buffers. The original
[`--linked` experiment](SPEC.md#transfer-and-ordering) reserves a writer
early and can chain a fill, header and drain for a small record. It was
designed for one outstanding GET per stream. The comparison used
independent reads and no linked chain.

### Two queues and two independent controls

1. **Before transmission**, each client stream has a FIFO of unsent
   attempts. The client can wait briefly to fill a write. A full FIFO
   causes a local skip. Every 20 ms each generator adjusts grouping and
   live slots from observed arrivals, timely replies, actual writes and
   queue time. At 200k/s, about 25k/s reach each stream. Sixteen nominal
   arrivals span 600 µs from the first to the last.
2. **After admission**, all streams share one bounded server FIFO.
   The reactor owns a Rust `VecDeque` and needs no lock. Grouped modes
   put handles to records in a preallocated slab in that queue. The
   128-GET queue bound counts individual requests in either representation.
   A fixed limit is the simplest baseline. Feedback estimates the
   mean time spent **waiting and active**. The original helper takes
   eight samples over about 4 ms per decision. `--clock admission`
   takes one every 100 ms. With `--clock retire` the reactor counts
   outstanding GETs at release and decides at the end of a busy
   interval or every 10,000 releases.
   Dequeueing moves a GET into service and keeps its share
   of the limit. A lower limit lets existing work drain.

The client deadline covers both queues and both network directions.
The server sees a remaining duration. It cannot see all the time spent
in transit. A 700 µs server target is a mean over admitted work. The
2 ms deadline applies to each individual GET. Only the client can
decide whether a verified answer arrived on time.

## Measured results

In the [retirement experiment](RETIREMENT.md#what-happens-when-demand-jumps),
the server delivered **429,880** timely answers during a one-second
jump from 20k to 450k GETs/s. Starting at the same 32-slot cap, the
100 ms helper delivered 340,170. In a [steady 450k comparison](RETIREMENT.md#how-often-do-we-actually-drain),
the two delivered 442,012/s and 431,231/s, splitting the four paired
wins. At low load the extra clock reads were affordable here. With
grouped writes, the [estimated server mean](RETIREMENT.md#checking-the-estimate-close-to-normal-speed)
could be about 30% too low. In [fresh validation](RETIREMENT.md#testing-the-midpoint-on-new-schedules),
using the midpoint reduced the largest median absolute error across
six rates from 31.2% to 7.1% at a 700 µs target. The client
measurements still include all scheduled GETs.

The [100 ms comparison](COUNTER-ADMISSION.md) reran all six variants
with fresh processes and identical client schedules within a repetition.
At 450k/s and 2 ms, the individual FIFO beat shared clocks on all six
seeds. Adding grouped I/O won three of six. At 300k/s and 500 µs the
same individual FIFO delivered 288,503/s with the short client queue.
The [burst](COUNTER-ADMISSION.md#where-the-losses-occurred) exposed
the cost of starting with a small cap.

### Earlier server batching with deadline checks

The [server batching comparison](SERVER-BATCH.md) used ten paired
10-second runs per offered rate with the same adaptive client, a fixed
128-GET admission cap on the prototype and a 2 ms deadline.

| Offered GETs/s | Individual FIFO | Grouped FIFO | Also share clocks | Also group I/O | Redis |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 300,000 | 181,396 | 180,994 | 299,875 | 299,777 | 218,366 |
| 450,000 | 181,996 | 180,194 | 353,510 | 352,834 | 219,111 |

These are median correct, on-time GETs/s. At 450k/s, sharing clocks
cut policy time samples from 2.25 to 0.45 per reply. Grouped reads
did little more because the original reactor already submitted about
32 independent reads per kernel entry. The host uses an expensive
`hpet` clock. See [the paired differences](results/server-batch/stages/paired.csv)
and [controls](scripts/SERVER-BATCH-PLAN.md).

Over [five 30-second runs](SERVER-BATCH.md#sustained-load) at 300k/s,
full grouping with feedback delivered 299,868 on time and met 99% of the
offered rate in 149 of 150 measured seconds. With fixed admission it
delivered 299,770/s. Redis delivered 216,469/s.

At the same rate with a 500 µs deadline, a client backlog of 16
could [consume almost the entire budget](SERVER-BATCH.md#a-separate-failure-under-severe-overload).
Full grouping with [eight live GETs and four waiting per stream](README.md#try-the-short-client-queue)
delivered 202.4k timely GETs/s at the median. These smaller limits
apply at the client. The server retained its 128-GET cap.

### Earlier baseline with one FIFO entry per GET

These are the [matched Redis trials](REDIS-MATCH.md) on a Ryzen 9
5900HX with one CPU assigned to each server in turn, four separate
generator cores and TCP loopback. The resident fixture held 4,096
values of 4 KiB each. Every twentieth scheduled key was absent. Redis
8.0.5 held the same values in memory, with persistence disabled. The
client used the same schedule, seeds and policy for each server. Its
decisions about which requests to send depended on the replies.

Each rate is the **median verified GETs/s before a 2 ms deadline**
over six runs. The 1.5 s measurements exclude 500 ms of warmup. The
longer ones exclude one second.

| Offered per second | Measured per run | Redis | Fixed admission | Feedback admission |
| ---: | ---: | ---: | ---: | ---: |
| 150,000 | 1.5 s | 150,000 | 150,000 | 149,971 |
| 180,000 | 1.5 s | 180,000 | 179,799 | 177,477 |
| 200,000 | 30 s | 199,058 | 181,177 | 176,173 |
| 300,000 | 10 s | 217,553 | 181,409 | 177,894 |

**Consistency at 200k/s.** Fixed admission reached at least 175k/s in
178 of 180 measured seconds. Feedback did so in 123 and Redis in all
180. Their timely p99 values were 1,617, 1,728 and 1,405 µs respectively,
taking the worst second of each run and then the median. Only successful
on-time GETs enter that percentile. The client skipped 9.41% of starts
with fixed admission, 11.51% with feedback and 0.47% with Redis.

**Overload and recovery.** At 300k/s, the fixed server delivered 673 MiB/s
of timely hit bodies and used 5.52 µs of CPU per completed reply. Redis
delivered 806 MiB/s at 4.60 µs. In a separate 20k → 300k → 20k/s burst
test, both prototype modes [confirmed recovery](REDIS-MATCH.md#recovery-from-a-burst)
within 300 ms in every trial. Redis did so in 200 ms.

**Short deadlines change the choice.** At 100k/s with 500 µs to reply,
all three medians were close to 100k/s. Feedback cleared 95k/s in 60 of
60 seconds, Redis in 59 and fixed admission in 50. In one fixed run the
client contracted to a single live slot per connection and stayed there.
The slowest second delivered just 529 timely GETs. Holding client limits
at eight live and four per write avoided that collapse in a
[separate check](REDIS-MATCH.md#holding-the-client-limits-steady).
The initiating cause remains unknown.

[Explore the measurements](results/redis-match/explore.html) ·
[Account for one full run](TRANSACTIONS.md#one-run-from-starts-to-replies) ·
[Reproduce the comparison](scripts/REDIS-MATCH-PLAN.md#reproduce)

## What to carry forward

- **Keep the ID across every handoff and each client deadline intact.** A timeout frees a
  client slot. It cannot cancel a submitted read, release a server
  buffer or prove that a key was absent.
- **Keep resource limits independent.** Queue slots, active jobs, read
  depth, response bytes and the stream writer have different lifetimes.
  Even a cache hit can wait for output. [Earlier calibration](ADMISSION.md#does-the-helper-measure-the-right-thing)
  found 184 µs in the buffered server FIFO and 684 µs in total.
- **Compare at the same client settings.** In [paired client tests](REDIS-MATCH.md#did-adaptive-batching-close-the-gap)
  at 200k/s, the current client lifted fixed admission by 23.8% and
  Redis by 10.7%. Our timely p99 rose by about 400 µs. The result
  includes changes in live limits, waiting space and grouping.
- **Preserve the fallback paths for comparison.** [Earlier transfer
  experiments](DIAGNOSIS.md#what-changed-in-practice) showed that
  buffering, grouped writes and fewer clock reads helped on this host.
  The grouped experiment measures these effects on a warm file over
  loopback. Cold storage and remote networks need separate trials.

This is a single-snapshot read experiment for a trusted network.
There is no online publication of new snapshots, mutation, transaction
log, crash recovery, replication or retry protocol. The scheduler runs
in userspace. The [initial specification](SPEC.md) also describes ideas
that remain unimplemented, including multiple scheduling queues,
concurrency leases and an eBPF executor.
