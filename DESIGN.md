# How a GET moves through the server

[Run the server](README.md) · [Step through the lifecycle](docs/get-lifecycle.html) ·
[Protocol](SPEC.md)

The client wants an answer before its deadline. The server controls
how much work it accepts. It estimates how long an admitted GET stays
on the server, including queueing, file I/O, socket output and the
return of the completion receipt.
This estimate guides **future admissions**. An admitted GET can run
past the client deadline.

## One connection, two GETs

We sent a 52-byte write over a single TCP connection to a hash fixture
with 4,096 records of 4 KiB each. ID 12 asked for key 783. ID 20 asked for
key 4096, just past the end. We received the 13-byte miss for ID 20
first, followed by the 4,109-byte hit for ID 12. The table shows the
case where the file read is still pending at the first socket write.

| Step | What happens | Outstanding on the server |
| --- | --- | ---: |
| Connect | Both endpoints open the stream. | 0 |
| Send | The client packs two requests, each with its own ID and remaining budget. | 0 |
| Enqueue | The server accepts ID 12 and starts timing. It accepts ID 20 into the same FIFO in the default single-worker case. | 2 |
| Dispatch | The index gives ID 12 a file offset. The miss for ID 20 is ready immediately. The FIFO is empty. | 2 |
| First write | The writer sends the miss and returns a receipt. The receiver records depth 2 and retires ID 20. | 1 |
| File completion | The kernel returns ID 12's buffer. Its reply still needs a socket write. | 1 |
| Last write | The writer finishes ID 12. Its receipt lets the receiver record depth 1, retire ID 12 and measure the interval. | 0 |

If the writer picks up both replies together, they can share **one
vectored write**. The miss still comes first in this example. When
the socket accepts all 4,122 bytes, the writer sends two receipts.
If the socket accepts only part of the hit, the writer saves its
offset and sends only the receipt for the miss.

A successful server write means the local socket accepted bytes. The
client still has to receive and verify the reply. A later GET can
finish first, so clients correlate replies by ID.

## Searching sorted tables

A [single-file snapshot](SPEC.md#static-lsm-file) changes the lookup
step. Before listening, the server uses positional reads to validate
the chain and each indexed record. It keeps the file open and retains
the file header. This pass can populate the Linux page cache.

After admission the job owns the key. Eight-byte keys fit inline.
Other LSM keys use exactly the received length in a separate allocation.
There is still **one job and one receipt per GET**. Both builds use
the same [Rust search](lsm-reader/src/lib.rs). Each read ring registers
the immutable snapshot once, then addresses it as fixed file 0.

One open file is one logical table. The operator chooses its
[access policy](SPEC.md#logical-table-policy) at `serve` time.
The selection stays fixed until the table is closed. It applies to
all sorted runs. The server never infers it from demand or memory
pressure. The hash fixture keeps its original path.

1. Start at the newest run. Find an index page through its page
   directory if present, or start at its first 4 KiB page.
2. Compare the query with the first and last keys on the page. If the
   query falls outside, exclude that page and those beyond it in the
   same direction. Read the middle page of the surviving range.
3. If the query falls inside, binary search the remaining slots on
   that same page. Equal prefixes at any step require the full key.
   Keep the page while waiting. A matching tombstone ends the search
   with a miss. A run with no exact match passes the search to the
   next run.
4. A nonempty hit needs a response buffer. While all buffers are
   busy, retain the result and its read slot. An empty hit or miss
   needs only a reply header.

Each search has at most one dependent read in flight. Independent
searches can submit their next reads together. A discarded index
page never needs to be read again within a search.

The [userspace driver](src/server/worker/runs.rs) uses the payload
ring for traversal. Each concurrent traversal can hold one reusable
4 KiB index page. A warm traversal can also own one packed candidate
of at most `264 + max_value` bytes, including the key. This scratch
space is separate from the response pool and bounded by ring depth.
The ring owns the buffer through the last completion, even after a
disconnect. A completed buffer is recycled after the key comparison
or after copying a matching value into a response frame.

Both Rust table policies use a page directory by default. The
directory built during validation provides table headers, minimum
keys and full page maxima. The first maximum at least as large as the
query identifies the only possible page. A miss there continues with
the next table. Completely excluded ranges cost no page visit.
This changes the search bounds without changing how ties are resolved.

A mapped page can satisfy a step immediately. A lookup keeps the page
identity across candidate reads and releases it on every exit path.
When a cache fill is in flight, the worker joins other lookups for that
page. Each extra waiter reserves one unit of ring capacity for its
continuation. Completion makes every waiter a borrower before any can
advance and trigger replacement. One lookup disconnecting cannot cancel
another's fill. Advice tokens retain the mapping until completion. A
failed population retries with independent buffered reads.

Both Rust policies [bound each candidate](docs/lsm.md#rust-record-options)
by the next index entry's offset. For the last slot of each page,
validation saves the end of its final record. That avoids an extra
page read even for a record spanning many pages.

**Mlock.** One read-only mapping covers the complete snapshot. The
server locks it and builds the page directory before it announces
readiness. It accesses all index and record data through that mapping.
No record bitmap, population requests or per-GET file reads are needed.

**Warm.** By default the server locks only the index pages, in a
separate mapping for each run. The [index options](docs/lsm.md#rust-index-options)
can change that lock budget and independently disable the directory.
The record mapping stays unlocked. A new candidate triggers one logical
buffered read for its header, key and value. The worker can handle
other GETs while waiting.
It checks the entire record, including the full key, from that buffer.
A valid candidate sets one bit for its run and row even when a prefix
collision continues the search. A nonempty hit keeps the returned bytes
until the worker can copy the value to a response frame. An incomplete
or malformed read cannot mark the row or produce a false miss.

On later visits the worker checks the mapped key and copies an exact
hit's value from the mapping. The history bit cannot guarantee that
Linux still holds the pages. Reclaim can cause a synchronous fault.
Writers never borrow either mapping or search scratch space.

**Cold.** Equal prefixes require a bounded read of the header and
full key, up to 264 bytes. Only a nonempty exact hit triggers a
separate payload read.

The [eBPF driver](src/server/worker/ebpf.rs) uses a second, single-issuer
ring for traversal. The pinned query thread attaches the embedded
program before the receiver announces readiness. It stages at most 16
admitted GETs, then enters the ring when the group fills or the worker
runs out of dispatchable work for this turn. It never waits for a new
arrival. The program can handle 16 starts or completions per callback,
submit the ready reads together and consume immediate completions.
One enter can run several callbacks.

The caller waits for the whole group, then checks each result and queues
nonempty hits on the shared payload path. A slow page read can therefore
delay other keys in the group. Disconnects during search are observed on
return. A short index read or corrupt lookup closes the affected peer.
A broken ring invariant stops the server. The [bridge](src/server/worker/ebpf.c)
copies keys into the ring region and keeps page and candidate scratch
there. A staged job reserves one read slot, as does a resolved hit
waiting for a response buffer. Neither can be dispatched a second time.

See the [matched TCP runs](experiments/uring-bpf/perf/server/README.md)
for the number of file operations and kernel entries per completed GET.

## When the server reads time

The receiver owns the [admission controller](src/admission.rs). There is
no sampling thread, periodic wakeup or per-request timestamp.

1. A positive-budget GET that fits the global and per-stream limits
   enters the FIFO. On the transition from zero outstanding to one,
   the server reads the monotonic clock.
2. For each receipt, the receiver samples the outstanding count
   immediately before releasing the GET. Canceled GETs occupied capacity
   and count toward this sample. Refusals are excluded.
3. On a **full drain** or the **Nth retirement** in the current
   interval, the server reads the clock and updates its estimate and
   limit. If work remains, this same reading starts the next interval.
   A drain resets the count and excludes idle time before the next GET.
   If both conditions coincide, the controller counts one drain.
   `--retire-every` sets N in the range 1 through 4,294,967,295
   (default 10,000).

For a fully drained run, clock reads equal twice the number of drains
plus the number of count boundaries with work remaining. Under
light load, each isolated GET gets a start and end reading. Under
sustained load, many GETs share each reading.

## Estimating mean server time

Let `n` be the number of retirements, `D` the sum of the sampled
depths and `T` elapsed busy time in microseconds, rounded down with
a minimum of one microsecond.

```text
estimated mean server time = (D / n) × (T / n)
```

The first factor estimates mean occupancy. The second is time per
retirement. In the example above, suppose the interval takes 100 µs.
Depths 2 and 1 give an estimated mean of 1.5 × 50 µs = **75 µs**.

This is an approximation. Batched receipts, uneven arrivals and slow
readers can bias the sampled depth. The target controls a mean, so
individual GETs can exceed it. If no GET retires, the controller has
no new measurement. The hard capacity limits still apply.

## Adjusting the admission limit

A startup probe estimates the initial limit from the target, the writer
count and the measured send cost. The target defaults to 700 µs.
Pressure means a positive-budget
arrival encountered the global limit during the interval and otherwise
had room on its stream.

- Ignore cancellations and sparse intervals without pressure when
  choosing a limit. They still count toward the mean residence estimate.
- Estimate variation as the midpoint of the previous estimate and the
  absolute change between two eligible interval means. Apply the previous
  estimate, capped at half the target, as a margin around the target.
- Above the margin, move halfway toward the observed retirement rate
  times the target, always keeping at least one slot. Below the margin,
  try increasing by at most the square root of the limit in proportion
  to the remaining headroom. Growth requires pressure.
- A reduction affects future arrivals. Existing GETs keep their slots
  until retirement. `admission.recent` records the last 32 changes.

At sustained pressure, [compare the completion rate](src/admission/capacity.rs)
after a trial increase with the previous interval. An increase without
an improvement rolls back. Repeated failures double the wait before
another trial. Losing pressure or canceling work invalidates the comparison.
The estimated rate times the target bounds the mean population. Round
that estimate up to a power of two to leave room for bursts. This only
limits growth. The absolute channel bounds always apply.

## Bounded resources

[The server](src/server.rs) uses one receiver, one to eight query workers
(one by default) and one to eight writers. The [startup probes](docs/autotuning.md#choosing-writers)
use disposable TCP sockets and an anonymous memory file. The automatic
writer estimate divides the lookup cost by the number of query workers,
then compares the slower of reception and lookup with the estimated
saving from another writer. It reserves CPU for the receiver and query
workers, counts physical cores in the allowed set, respects process
parallelism and starts at least one writer. Separate eight-bit masks
identify query workers and writers that need a wakeup.
The [placement options](docs/autotuning.md#cpu-placement) assign each
role independently. The query and writer lists determine worker counts.
A writer list prefixed with `auto:` lets calibration choose a prefix.
Unassigned roles inherit the original CPU mask. A complete assignment
limits calibration to the union of all listed CPUs. Each pinned thread
sets and verifies its mask at startup. The receiver publishes readiness
after every thread confirms startup. Placement requires no work on the
GET path.

[Routing](src/server/routing.rs) makes two independent decisions.

* At accept the receiver compares the connection ID modulo the writer
  count with a second writer. It prefers fewer outstanding GETs, then
  fewer connections, then the original choice. Each socket keeps one
  writer for life. The reader and writer have separate [epoll reactors](src/net.rs)
  that can both watch the same descriptor. Even a continuously busy
  socket can spread its searches across multiple workers.
* For each GET with multiple query workers the receiver samples two
  distinct choices and prefers the lower count of admitted GETs minus
  published results. The count includes in-flight searches and excludes
  replies already handed to the writer. Each worker publishes its
  progress once per turn. A stale count only affects placement. A pool
  entirely held by blocked sockets is skipped. If both choices are
  blocked, scan the remaining workers before refusing. An admitted
  job stays on its chosen worker, even if that pool blocks later.

1. The [receiver](src/server/receive.rs) runs on the main thread.
   It processes receipts before taking the next group of ready events.
   The size of that group tracks recent readiness. A listener event
   permits up to 64 accepts. Each readable stream gets one read using
   the receiver's 4 KiB scratch space. The read limit follows the bytes
   consumed and shrinks when other sockets are ready. Partial GETs
   stay on the connection without taking a slot. The receiver decides
   each complete GET immediately and enqueues only admitted GETs.
2. Each [query worker](src/server/worker.rs) owns its search state and
   [file ring](src/transfer.rs). It reaps completions, processes up to
   64 jobs and submits independent positional reads together. A hit
   with a nonempty value uses one read buffer. Misses and empty
   values need only a header. The worker passes all replies for a
   stream to its assigned writer and wakes only writers that got work.
3. Each [writer](src/server/send.rs) collects up to 64 replies per turn.
   It groups them by socket and gives each scheduled stream one send
   of up to 32 frames per round. The writer divides an estimated send
   buffer among the ready sockets and combines whole replies up to
   that share. Always try the first frame, even if larger than the
   allowance. Finish a partially sent frame alone on the next try.
   It [submits ready sockets](src/server/send/batch.rs)
   together on its own send ring. The working width tracks demand
   up to the calibrated cap. Each output turn schedules at most that
   many sockets before releasing receipts and checking for more
   replies. A singleton uses a direct vectored write. A cap of 1
   disables the socket ring. There is no delay to fill a group.
   Each ring send is nonblocking. It uses `SEND` for one frame and
   `SENDMSG` for a vector. The writer matches completions by slot and
   reaps the whole group before releasing frames. Each socket has at
   most one send in flight. A partial frame keeps its offset.
   `WouldBlock` parks just that stream until `EPOLLOUT` or disconnect.
   The writer returns completed buffers to the worker and sends a
   receipt to the receiver for each complete or canceled frame.

These are separate upper bounds. The receiver adjusts its accept
and receipt budgets independently. The worker adjusts job dispatch,
and each writer separately adjusts reply collection and output
scheduling. A turn ends as soon as work runs out. A limit that shrinks
leaves the remaining items queued for the next turn.

Each destination has a bounded channel. The receiver feeds one FIFO
per query worker. Each writer has one reply queue fed by all query
workers. The receiver collects receipts from all writers on one queue.
Each of these queues can hold the entire global GET ceiling, even if
every GET goes to a single destination. This reserves `M + K + 1`
queues of GET-sized capacity for M queries and K writers. A separate
buffer return queue per worker fits that worker's entire pool. Every
payload identifies its original pool, including parts of a vectored
send assembled from several workers. No thread waits for space on a
handoff. No refusal requires an extra slot.

The ceiling is the smaller of 4,096 and half the global buffer count
times the maximum connection count. The live admission limit changes
within that ceiling. A connection is also capped at half the smallest
worker pool, so one blocked connection cannot pin an entire pool.
Several blocked peers can still consume the global admission window.

At startup the server estimates the costs of an empty epoll wait, an
empty channel check and a thread wakeup. After admitting work, the
receiver can poll briefly before sleeping. The query worker and each
writer independently track idle gaps in their own flow of work.
A [local counter](src/server/idle.rs) compares checks spent with the
estimated cost of the wakes they avoided. Each adjustment takes effect
in the next gap, without timing individual GETs.

The empty queue checks take no lock. A processor spin hint between
checks leaves the thread runnable. Once it runs out of checks, it arms
its [eventfd](src/server/wake.rs) and rechecks the queues to cover a
racing arrival. Producers signal once per batch when the consumer has
armed the wakeup. An idle thread sleeps in `epoll_wait`. No periodic
timer drives admission.

| Thread | Work it performs | What can wake it from `epoll_wait` |
| --- | --- | --- |
| Receiver | Nonblocking accept and read, admission, retirement | Listener, readable sockets, receipt notification |
| Query worker | Index lookup and `io_uring` file reads | Read ring completion, new jobs, returned buffers or cancellation |
| Writer | Direct vectored write or a group of `io_uring` socket sends | New replies or a previously blocked socket becoming writable |

Each query worker watches its own file ring descriptor in its
[reactor](src/net.rs). The optional eBPF search ring drains within the
query thread's system call. Writers reap a submitted send group directly
from their send ring before returning to the idle path. Shutdown can
wake all three roles through their event descriptors.

| Resource | Default | Released when |
| --- | ---: | --- |
| Accepted connections | 4,096 | The peer disconnects and all receipts return. |
| Admitted GETs | Adaptive, at most 4,096 | The receiver processes each GET receipt. |
| GETs per connection | Adaptive, at most half the smallest worker pool | The same receipt returns the stream slot. |
| File reads in flight | Adaptive within the pool | A complete read or error is reaped. |
| Read buffers | Up to 2,048 | A finished or canceled value returns to the pool after the kernel releases it. |
| Response buffer budget | 64 MiB | Allocated payloads stay in the pool until shutdown. |

`--max-connections` bounds simultaneous streams, including those with
file reads still draining. The listener pauses at that limit or when
accept hits the process descriptor limit. Reclaiming a slot enables it
again. `--clients` is a separate lifetime count used to exit a benchmark.
The application accepts settings up to 65,536 simultaneous connections.
Each process also needs enough file descriptors for sockets and its other
open files. Input and reply storage grow on demand.

Divide `--outbound` bytes by the largest value length plus the 13-byte
header, round down and cap at 2,048 frames. Divide the total among
query workers, giving any remainder to the lowest worker IDs. Require
at least two frames per worker. Initially allocate enough
frames to cover the starting admission limit. Allocate an extra frame
only when a nonempty hit needs one and none is free. A snapshot with
only empty values needs no initial allocation. Empty hits and misses
use inline headers. The budget covers the pooled frames alone.

Split the smaller of the buffer and channel capacities over the file
rings with a minimum of one slot per worker. An empty-only hash
fixture uses one entry per worker. An LSM
still needs index reads for misses and empty hits. Resolved LSM hits
waiting for a response buffer retain their depth slots. Initially allow
half of the starting GETs to be reading at once, rounded up, with a
minimum of one per worker. Each worker
observes the pending reads plus deferred work with available buffers.
The [read limit](src/server/width.rs) grows when there is excess demand
and contracts after repeated underuse. When more outstanding GETs
stop helping throughput or residence rises above target, the receiver
publishes its new limit once per retirement turn. The worker caps its
next depth estimate at that limit. The ring never needs resizing.
Contraction leaves in-flight reads and their memory alone.

Short or interrupted file reads are resubmitted before the worker
can sleep. On disconnect the receiver stops reading and wakes every
query worker to cancel queued GETs. The writer discards unsent frames. Each in-flight read
keeps its buffer until its completion arrives. Only the final receipt
allows the receiver to reuse the connection ID. A finite `--clients`
run checks all credits and buffers after joining all helper threads.

The final `queries[]` reports individual resource shares, admitted counts,
query counters, index policy, read depth and idle and turn controllers.
The legacy `read_depth`, `query_idle` and `query_turn` describe worker zero.
Totals in `stats` sum work across workers. The `max_searches`, `max_reads`,
`max_buffers` and `max_queued` fields show the largest individual peak.
`peak_eligible` sums private cache peaks, which need not coincide.

## Refusing a GET

The receiver counts streams with outstanding GETs. When a stream
has all the work and a second socket is connected, leave one slot
for that neighbor if the limit exceeds one. With several active
streams, a peer above its equal share can borrow spare slots up to
the hard per-stream cap. Leave the last free credit for a stream
at or below its share. Each active stream already holds at least
one credit. Reserving a second round for every active stream broke
up useful bursts and triggered premature client backoff.
The check takes constant time and never scans idle connections.
The first GET on a stream can always compete for global capacity.
This preference does not guarantee an equal rate to every peer.

A stream whose previous write is still blocked cannot admit more GETs.
If every file buffer is held by blocked streams, dispatch cannot advance
even with spare admission credits. The server refuses new arrivals
until a buffer can make progress. It uses counters updated on writes and
completions, without looking up a key or reading the clock.

The receiver **consumes the frame and sends nothing**. It keeps
parsing later requests, including any remaining in the same read.
A refusal creates no job, lookup, writer wakeup, reply or receipt.
This leaves send capacity for answers. A refused GET has no retirement
and never triggers a policy clock read. If the global limit is reached,
the admission controller can still record pressure for its next update.

If the ring or file buffers are temporarily full, the worker holds
already admitted GETs in order. They retain their admission slots.
The worker can still cancel work from disconnected streams.

`rejected_full` counts capacity refusals. Three disjoint reasons add up
to this total. Count blocked output first in `rejected_blocked`, a full
stream next in `rejected_stream` and only the rest in `rejected_global`.
Only the last group can trigger growth. `pressure_windows` counts
measurement intervals with such arrivals and `busy_us` sums the measured
durations, excluding idle gaps.
`expired_on_arrival` counts zero budgets separately. `max_queued` samples
the job FIFO and held GETs. `max_outstanding` covers the whole admitted pipeline.
`blocked_writes` counts would-block events. `max_blocked_streams` and
`max_blocked_buffers` record the peak counts of each.

A fully drained server run must satisfy both identities.

- `received = admitted + rejected_full + expired_on_arrival`
- `retired = admitted = completed + canceled`

The client sees only a missing ID. It cannot distinguish a refusal
from a slow reply before its deadline. Compare server counters with
client totals only after a clean drain. A disconnect, cancellation or
an answer still in flight can also leave an ID unanswered.

## How the sender reacts

One [benchmark](src/client.rs) TCP stream represents one virtual
client. Each has its own allowance, [pacer](src/client/pacing.rs),
send window and [latency estimate](src/client/adaptive.rs). A generator
thread multiplexes sockets. It cannot move requests, unused demand
or congestion signals from one client to another.

### Independent application demand

With `--demand poisson`, `bursty` or `combined`, the
[schedule builder](src/client/demand.rs) draws times and assigns
clients before connecting. Each client gets `R / N` GETs/s in expectation.
All share the configured burst periods. The trace holds only time,
client and per-client ordinal. Suppressed arrivals retain their place
in the key sequence. No client can send future arrivals to fill a batch.

At an arrival, a blocked client counts one missed opportunity and
moves on. The generator also discards arrivals that exceed the lag limit
or cross the end of their phase. An eligible GET spends dispatch delay from its
deadline. Each turn can handle a scheduled arrival and a ready socket,
so a batch of replies does not monopolize the generator. Reads remain
level-triggered. The existing send window, reply checks, deadline heap
and timeout feedback apply. See [demand generation](docs/demand.md)
for the distributions, replay controls and exact counting rules.

### Paced demand and batching

For an aggregate rate `R` and `N` connections, each client gets
`R / N` GETs/s. Nominal starts are staggered in connection order.
If a phase has 201 starts across seven clients, five clients get 29
each and two get 28. Changing `--generators` leaves this split unchanged.
The worker keeps at most one scheduled wakeup per stream in a min-heap.

Below 10,000 GETs/s per client, the target is one GET per write.
Otherwise the target is one plus 700 µs of that client's demand,
rounded down. The ceiling is the smallest of the remaining allowance,
`--batch-size`, the client's own window, any explicit shared limit and
the number of 26-byte GETs that fit the initial TCP send MSS. An MSS
of 1,448 bytes fits 55 GETs. A 16-GET cap limits a write to 416 bytes.
TCP may still merge or split writes. The client never waits for a
packet to fill.

At 700k GETs/s across 4,000 clients each can send 175 GETs/s, or
one GET every 5.71 ms. At the same aggregate rate across eight clients,
each can generate a 16-GET write from its own demand. The former
worker-wide benchmark modeled a different source of demand.

### Before a paced GET goes on the wire

1. A client needs space for its next write. A full window or partial
   frame parks that client until a reply, timeout or writable event.
   Other sockets keep their own schedules. No unsent GETs accumulate.
   By default there is no shared concurrency cap. `--max-live-total`
   explicitly adds one for coordinated experiments.
2. When a submission is possible, the generator asks for its expected
   total delay. The estimate adds the remaining backoff to a smoothed
   time from write to verified hit or miss, including late answers.
   The first answer initializes the average. Each later sample gets
   weight 1/8. Silence contributes no sample. After the longer of
   100 ms or four budgets without a new answer, the estimate expires
   and only known pacing counts until another measurement arrives.
3. If the estimate reaches the remaining budget, the generator counts
   a local rejection and advances that client's schedule. It does the
   same if pacing would leave less than one whole microsecond. No ID,
   lookup key, live slot or packet is needed. If the pause fits, the
   scheduler retains the original offer time and checks again at wakeup.
   It creates the GET only when it can write and sends the remaining
   microseconds. The pause counts once against the caller's deadline.
4. The generator reserves capacity and writes. A short write commits
   only the touched frames. A partial frame keeps its suffix and its
   original deadline. A would-block write that started no frame returns
   all reservations. No missed starts are replayed after a stall.
5. Each write has a deadline in a min-heap. A paced GET may expire
   before an earlier write. A reply or expiry gives back the slot
   exactly once. A late reply is still verified by ID. There is no
   automatic retry.

For example, with a 2 ms budget, a 1.7 ms pause plus a 400 µs
estimated round trip costs 2.1 ms. The generator declines the GET
locally. With a 1 ms pause and the same estimate, it can wait, recheck
and send with about 1 ms remaining.

### How a timeout changes the window

Each client starts with room for one local write, up to `--max-live`.
When a deadline expires or a reply first arrives late, the client
removes one quarter of its slots, rounding the cut up with a floor
of one remaining slot. A window of 16 falls to 12. A window of three
falls to two. The first loss covers all requests already sent on
that stream. The client starts a fresh
count of timely replies. Four consecutive groups of 64 timely replies
(or a full window per group if larger) earn one slot if another GET
can become due within the deadline.

At **one slot**, a timeout doubles the longest of the current interval,
the interval implied by demand and the deadline. The nominal interval
is capped at the largest of one second, two normal intervals and two
deadlines. Each client adds independent jitter of up to ±50% to spread
out probes while respecting its own demand ceiling.

Only a timely hit or miss can speed up sending. The client chooses
one of three steps, in order.

1. **Fast probe after a long pause.** If the nominal interval reaches
   the lifetime of an RTT estimate, a very fast answer halves the
   interval. With a 2 ms budget, this takes an interval of at least
   100 ms and an answer in under 125 µs, including pacing.
2. **Low smoothed RTT.** If a new observation updates a still-fresh
   average and the resulting average is below 1/16 of the budget
   (125 µs by default), shorten the interval by a quarter. The average
   measures write to reply, so changing the client's own pacing cannot
   by itself produce this signal. A first sample after expiry only
   initializes the average.
3. **Other timely answers.** Shorten the interval by one sixteenth.

Extra pacing ends once the interval falls to the normal send period.
The [earlier recovery tests](docs/network.md#recovery-after-a-burst) compare
these signals with the direction of the RTT trend.

A window adjustment records the last ID already sent on that stream.
Older responses still resolve their requests but cannot repeatedly
reduce or regrow the window. A timeout followed by a late answer
counts as one timeout. It causes only one backoff.

[Step through the pacing example](docs/get-lifecycle.html#pacing)
to see when the generator assigns an ID and charges the pause.

The [Python example](examples/retire.py) is a separate synchronous
client. It sends a single batch per call and closes the stream if
any reply misses the shared deadline.

## What the client measures

For independent demand, each scheduled arrival stays in its original
time bin through completion. `offered = generator_late + suppressed +
local_rejected + sent`. `wire_starts` bins those same sends by dispatch
time. `answer_p99_us` starts at scheduled arrival and `wire_answer_p99_us`
at dispatch. The [independent counters](docs/demand.md#accounting)
explain why the two distributions can differ.

In the default paced mode the generator assigns each sent GET to the time bin of the first write
that touched it. Local refusals belong to the bin of the decision.
Pacing after submission counts toward latency. Waiting for a free
window before a submission is possible is measured separately.

| JSON field | Meaning |
| --- | --- |
| `load`, `target` | Aggregate rate ceiling and corresponding count for the interval. |
| `local_rejected` | GETs refused by the generator's budget check before sending. |
| `rtt_rejected` | Subset of `local_rejected` where the pause left a positive wire budget too short for the estimated round trip. |
| `sent`, `send_rate` | GETs started by a write and their rate per second. |
| `hits`, `misses`, `goodput` | Verified timely answers and their combined rate per second. |
| `timeouts` | Late replies plus requests unanswered after the final drain. |
| `late`, `unanswered` | Verified late answers and IDs without a reply after the final drain, respectively. |
| `p50_us`, `p99_us`, `p999_us` | Submission to complete answer for timely hits and misses. |
| `answer_p50_us`, `answer_p99_us`, `answer_p999_us` | All verified hits and misses including late ones, with pacing. |
| `wire_answer_p99_us` | Same answers, measured from socket write to complete reply. |
| `paced_gets`, `pacing_ns` | Sent GETs delayed by pacing and their combined delay. |
| `window_wait_pct` | Share of virtual-client time waiting for room or a scheduled backoff to finish. |

For each paced phase, `sent = hits + misses + timeouts` and
`sent + local_rejected ≤ target`. Any gap includes unissued demand
when windows or the generator could not keep up. `window_wait_ns`
sums observed waits across clients. Its percentage denominator is the
phase duration times the virtual client count.

The `client` row reports `timeout_cuts` (also `window_cuts`) for
window reductions and `timeout_delays` for pacing at one slot.
`probe_recoveries` and `rtt_recoveries` count accelerated recovery
after a fast probe or a low smoothed RTT. `sent_per_stream` is in
connection order. Each client independently generates the miss pattern,
staggered by client index. The default is one miss every 20 GETs.

`peak_live_total` counts unexpired requests across all generator
threads. `sum_worker_peaks` sums each thread's peak live count, which
may occur at different times. Neither includes requests that have
already expired. After the last deadline and any partial writes, the
benchmark allows up to 20 ms for late replies. This drain never extends
a request's budget.

See the [release comparison](docs/network.md#silent-refusals) for
throughput, accepted p99, timeouts and sends per 1,000 timely answers
at eight to 4,000 clients.

## Historical benchmarks

The following two studies and the [earlier network measurements](docs/network.md)
used explicit refusals. Their request accounting and pacing rules describe
those builds. See [Refusing a GET](#refusing-a-get) for current behavior.

## Window pacing experiment

This historical experiment used the `poll` server from `95c56fc` and
the earlier per-stream calculation for write size, with a 128-GET
admission ceiling. The load target was **700,000 GETs/s in total**.
The client had a 2 ms budget from write to reply, a 16-GET connection
limit and a 16-GET maximum write. Each row shows the median of four
six-second runs on persistent TCP loopback connections, seeds 530–533.

| Streams | Shared client slots | Sent/s | Timely/s | Window wait | GETs/write | Answer p99 |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 8 | 256 | 510,330 | 509,839 | 26.1% | 15.88 | 306 µs |
| 32 | 256 | 311,584 | 282,291 | 50.8% | 3.99 | 658 µs |
| 8 | 64 | 510,118 | 510,105 | 25.7% | 16.00 | 152 µs |
| 32 | 64 | 484,506 | 484,493 | 29.7% | 16.00 | 157 µs |

At 32 streams, reducing the shared window allowed each worker to keep
sending full groups. Refusals fell from 9.30% to 0.003% of sent GETs.
Every stream participated. With 64 slots, even the busiest stream in
each run sent less than 2% more GETs than the least busy stream.
The 64 slots could hold four full writes at once across 32 streams.

The earlier generator at the same 32 connections managed **293,741**
timely GETs/s with 256 slots and **295,004** with 64. It included local
waiting in its deadlines. Its sender also used different batching and
could skip arrivals. The throughput gain here depended on both the
generator and its window size.

These tests used a Ryzen 9 5900HX with the server on CPU 4 and four
generator threads restricted to CPUs 8, 10, 12 and 14. The 4,096 values
of 4 KiB were in the page cache. Results depend on network latency, data
size and storage. To try the four settings with the current server and
pacer, use the
[benchmark command](README.md#measure-backpressure) with `--connections`
8 or 32 and `--max-live-total` 256 or 64. Restart the server with the
matching `--clients` count for each run.

## NAK experiment

The measurements below used the earlier generator with a waiting FIFO.
Its deadline ran from the scheduled start. Those latency numbers include
client waiting and use a different timing boundary from the current bench.

We compared [the previous client and server](https://github.com/moore/io_uring-eb/tree/17b83849bf024dbc9077d816b61d74bcb60b2e8be0d66f5a31a72c917cfc081a),
the updated server with the previous client, and both updated together.
The previous client understood status 2 and released its slot. The
updated client also used NAKs to shrink its connection window and waiting queue.

Each run offered **20k → 450k → 20k GETs/s**, one second per phase, with
eight connections, four generators, 4 KiB values, 5% scheduled misses
and a 2 ms deadline. We used Linux loopback on a Ryzen 9 5900HX, with
the server pinned to CPU 4 and the generators restricted to CPUs 8, 10,
12 and 14. We rotated run order and matched seeds 42 through 46.

Each column shows the median over five runs for the **450,000 scheduled
starts** in the middle second. The columns can come from different runs
and need not sum to 450,000. NAKs here count only timely refusals.

| Server setting | Version | Timely hits + misses | NAKs | Client skips | Timeouts | p99 µs |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| Defaults | Previous | 442,531 | 0 | 6,901 | 640 | 554 |
| Defaults | NAKs only | 443,556 | 3,683 | 2,505 | 0 | 507 |
| Defaults | NAKs + backoff | 441,475 | 862 | 7,418 | 0 | 515 |
| 4 per connection | Previous | 69,015 | 0 | 318,894 | 62,267 | 1,069 |
| 4 per connection | NAKs only | 138,395 | 308,734 | 1,862 | 0 | 622 |
| 4 per connection | NAKs + backoff | 260,457 | 13,064 | 176,479 | 0 | 356 |
| 16 globally | Previous | 142,583 | 0 | 275,579 | 31,838 | 1,649 |
| 16 globally | NAKs only | 256,282 | 191,666 | 917 | 0 | 360 |
| 16 globally | NAKs + backoff | 194,905 | 17,986 | 237,015 | 0 | 266 |
| 125 µs target | Previous | 435,516 | 0 | 13,177 | 1,259 | 699 |
| 125 µs target | NAKs only | 432,715 | 12,905 | 4,430 | 0 | 566 |
| 125 µs target | NAKs + backoff | 442,188 | 1,308 | 6,515 | 0 | 469 |

At the defaults, the change in timely answers was smaller than the
run-to-run variation. Backoff helped most with a limit of four GETs per
connection. With 16 slots **shared** across eight connections, the
previous client got more timely answers from the updated server. Backoff
cut the median NAK count by 91% there, but the client skipped many more
starts. Its writes averaged fewer than two GETs across the three phases,
down from over six. These loopback results depend on batching and load.

Across all phases of the 20 runs with both sides updated, every one of
7,662,824 sent GETs got a reply, including 171,123 NAKs. One shared-limit
spike had 244 late replies. Those count as timeouts despite the replies
eventually arriving. A connection failure can still leave GETs unanswered.

The [earlier measurements](https://github.com/moore/io_uring-eb/blob/347f409c7a410910c3ae7f5a06e9567b7a3e0dba8432bc265004299b473a213d/RETIREMENT.md)
describe the experiments that led to these defaults. The current
checkout uses one server path.
