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

We sent a 52-byte write over a single TCP connection to a snapshot with
4,096 records of 4 KiB each. ID 12 asked for key 783. ID 20 asked for
key 4096, just past the end. We received the 13-byte miss for ID 20
first, followed by the 4,109-byte hit for ID 12. The table shows the
case where the file read is still pending at the first socket write.

| Step | What happens | Outstanding on the server |
| --- | --- | ---: |
| Connect | Both endpoints open the stream. | 0 |
| Send | The client packs two requests, each with its own ID and remaining budget. | 0 |
| Enqueue | The server accepts ID 12 and starts timing. It accepts ID 20 into the same FIFO. | 2 |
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

## When the server reads time

The receiver owns the [admission controller](src/admission.rs). There is
no sampling thread, periodic wakeup or per-request timestamp.

1. A positive-budget GET that fits the global and per-stream limits
   enters the FIFO. On the transition from zero outstanding to one,
   the server reads the monotonic clock.
2. For each receipt, the receiver samples the outstanding count
   immediately before releasing the GET. Canceled GETs occupied capacity
   and count toward this sample. Refusals are excluded.
3. On a **full drain** or the **10,000th retirement** in the current
   interval, the server reads the clock and updates its estimate and
   limit. If work remains, this same reading starts the next interval.
   A drain resets the count and excludes idle time before the next GET.
   If both conditions coincide, the controller counts one drain.

For a fully drained run, clock reads equal twice the number of drains
plus the number of 10,000-GET boundaries with work remaining. Under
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

The starting limit is 32, clipped to the ceiling. The default ceiling
is 128 and the target is 700 µs. Pressure means a positive-budget
arrival encountered the global limit during the interval.

- Above 110% of target, reduce the limit if there was pressure or the
  estimated average depth reached half the current limit. Use the
  observed retirement rate times the target, rounded down. Reduce by at
  least one when possible and by at most half in one update.
- Below 90% of target, grow only under pressure. Add one sixteenth of
  the current limit, rounded down with a minimum of one, up to the ceiling.
- Otherwise leave the limit alone. A reduction affects future arrivals.
  Existing GETs keep their slots until retirement.

## Bounded resources

[The server](src/server.rs) uses three long-lived threads. Each socket
has one reader and one writer. The same file descriptor can be watched
by both of their level-triggered [epoll reactors](src/net.rs).

1. The [receiver](src/server/receive.rs) runs on the main thread.
   It processes receipts, takes up to four events and accepts up to
   64 connections per listener event. Each readable stream gets one
   read of up to 1,024 bytes. Partial GETs stay on the connection
   without taking a slot. The receiver decides each complete GET
   immediately and enqueues a GET or a refusal in the same FIFO.
2. The [query worker](src/server/worker.rs) owns the index and the
   [file ring](src/transfer.rs). It reaps completions, processes up to
   64 jobs and submits independent positional reads together. A hit
   with a nonempty value uses one read buffer. Misses, empty values
   and NAKs need only a header. The worker passes ready replies to
   the writer without waiting for a batch to fill.
3. The [writer](src/server/send.rs) collects up to 64 replies per turn,
   groups them by socket and gives each scheduled stream one vectored
   write of up to 32 frames per round. A partial frame keeps its offset.
   `WouldBlock` parks just that stream until `EPOLLOUT` or disconnect.
   The writer returns completed buffers to the worker and sends a
   receipt to the receiver for each complete or canceled frame.

The four channels are bounded. The job and reply channels each fit the
GET ceiling plus 256 refusals. The receipt channel fits the GET ceiling
plus 54 refusals per connection. The buffer return channel fits the
whole pool. Each send already owns the credit for its destination.
No thread waits for another to create space in a full channel.

After a brief spin, an idle thread sleeps in `epoll_wait`. Each thread
arms its own [eventfd](src/server/wake.rs) and rechecks its queues
before sleeping. Producers signal once per batch when the consumer
has armed the wakeup. File completions and socket readiness can also
wake the appropriate thread. No periodic timer drives admission.

| Resource | Default | Released when |
| --- | ---: | --- |
| Accepted connections | 4,096 | The peer disconnects and all receipts return. |
| Admitted GETs | 32 initially, up to 128 | The receiver processes each GET receipt. |
| GETs per connection | 16 | The same receipt returns the stream slot. |
| NAKs awaiting writer pickup | 256 | The writer takes a refusal from the reply channel. |
| Pending NAKs per connection | 54 | The receiver processes the NAK receipt. |
| File reads in flight | 32 | A complete read or error is reaped. |
| Read buffers | 64 | A finished or canceled value returns to the pool after the kernel releases it. |
| Response buffer budget | 64 MiB | The fixed pool lasts for the server lifetime. |

`--max-connections` bounds simultaneous streams, including those with
file reads still draining. The listener pauses at that limit or when
accept hits the process descriptor limit. Reclaiming a slot enables it
again. `--clients` is a separate lifetime count used to exit a benchmark.
The application accepts settings up to 65,536 simultaneous connections.
Each process also needs enough file descriptors for sockets and its other
open files. Input and reply storage grow on demand.

At startup the server checks that `--buffers × (largest value + 13)`
fits `--outbound` bytes. The defaults fit values up to **1,048,563 bytes**.
For larger values, increase the budget or reduce the pool. File read
depth must fit the pool and a single connection may hold at most half
the buffers. Empty hits, misses and rejection replies use inline headers.

Short or interrupted file reads are resubmitted before the worker
can sleep. On disconnect the receiver stops reading, the worker cancels
queued GETs and the writer discards unsent frames. Each in-flight read
keeps its buffer until its completion arrives. Only the final receipt
allows the receiver to reuse the connection ID. A finite `--clients`
run checks all credits and buffers after joining both helper threads.

## Refusing a GET

A stream whose previous write is still blocked cannot admit more GETs.
If every file buffer is held by blocked streams, dispatch cannot advance
even with spare admission credits. The server refuses new arrivals
until a buffer can make progress. It uses counters updated on writes and
completions, without looking up a key or reading the clock.

A refusal goes through the same FIFO as a GET. The worker skips lookup
and file I/O and sends the writer a 13-byte `Rejected` header with the
original ID. If no read buffer or ring slot is available, the worker
holds admitted GETs in order and keeps forwarding NAKs. The held GETs
still count against admission. A NAK cannot bypass a partial frame or
bytes already in TCP. Its receipt never retires a GET or reads the clock.

The smallest valid request is 19 bytes. If the first byte of a read
finishes a partial request, the remaining 1,023 bytes can contain at
most 53 more. The server therefore reserves 54 header slots separately
from GET capacity. With fewer slots free, it reads at most 19 bytes per
free slot. With none free it stops reading that stream until a header
finishes and its receipt arrives. Other clients can continue.

There is also a global limit of 256 refusals awaiting writer pickup.
Before reading a stream the receiver checks that 54 credits remain.
If fewer are available, it leaves the bytes in TCP and tries again
after the writer makes progress. Once the writer picks up a NAK, a
slow peer can hold only its own stream slots.

The final counters distinguish capacity refusals (`rejected_full`) from
zero budgets (`expired_on_arrival`). `rejected_blocked` counts the subset
of capacity refusals caused by either output check. `max_queued` samples
the shared job FIFO plus held GETs, including refusals in the FIFO.
`max_outstanding` counts admitted GETs alone. `max_naks_to_writer`
records the largest estimated number of refusals awaiting pickup and
`nak_window_stalls` counts deferred read attempts. These replace the
former early-write counter `naks_before_dispatch`.
`blocked_writes` counts would-block events. `max_blocked_streams` and
`max_blocked_buffers` record the peak counts of each.

Capacity and zero-budget refusals together equal `naks_sent` plus
`naks_canceled`. Cancellation means the stream closed before the server
finished writing a refusal. Only admitted GETs contribute to `retired`.

## How the sender reacts

The [load generator](src/client.rs) has no queue of unsent requests.
Each generator owns a subset of TCP streams. All generators share
one limit on live GETs, `--max-live-total` (default 64). Each stream
also has a [window](src/client/adaptive.rs) that starts at `--max-live`
(default 16).

1. When a write is due, the worker rotates among its streams. The next
   group is bounded by the target width, remaining phase allowance,
   shared ceiling and that stream's current window. It skips a stream
   whose available slots cannot fit the group or that has an unfinished
   frame. It reserves the entire group in the shared counter atomically.
2. If no group can start, the generator continues processing replies.
   No ID, key, frame, attempt or deadline is created while it waits.
   A NAK or a successful reply can change the size of the next write.
3. Once it has capacity, the worker builds the frames and timestamps the
   socket write. Each GET gets its full budget. A write that would block
   starts zero GETs. The worker returns reservations for untouched frames
   immediately. A partially written GET already owns a slot and a deadline.
   Only its remaining bytes need to be saved and sent before the next write.
4. A complete response or a timeout releases the live slot. The generator
   retains the ID of a timed-out GET to recognize a late reply. That reply
   never releases a second slot. No refused or timed-out GET is retried.

The [pacer](src/client/pacing.rs) divides demand among workers. Each
worker can use any one of its connections for a write. Below 10,000
GETs/s per worker it sends single requests. Otherwise it targets one
plus the number of whole GETs in 700 µs of that worker's demand.
Opening extra streams leaves this calculation unchanged.

The write must fit `--batch-size` (default 16), the shared cap and the
current window on the chosen stream. The worker also caps a write at
the number of 26-byte GETs that fit the initial TCP send MSS, with a
minimum of one. The client reads this size at connect time and reports
the range as `min_send_mss` and `max_send_mss`. An MSS of 1,448 bytes
allows 55 GETs. A 16-GET window still limits the write to 416 bytes.
There is no wait to fill a segment. TCP may split or combine writes.
Use `--batch-size 1` for independent single requests.

For example, four workers dividing a 640,000 GET/s target can each
send 16 GETs every 100 µs. If one worker spends 2 ms waiting for space,
it can generate one group when space returns. Its next opportunity
is 100 µs later for another group of 16. It owes no missed starts.
A phase ends at its wall-clock boundary, even if a generator is blocked.

### How a NAK changes the window

1. On a NAK, reduce the effective limit by a quarter, rounding the
   reduction down with a minimum of one. Always allow at least one
   GET. For example, a window of 16 becomes 12. Existing GETs keep
   their slots. New work must fit the smaller window.
2. Remember the last ID sent on this connection at the cut. IDs increase
   in send order. All replies through that ID belong to the old window,
   even if they arrive out of order. They still resolve individual
   requests, but cannot cause another cut or earn growth.
3. Add one slot after a window's worth of newer, timely hits and misses,
   with a minimum of 16 such replies per step. Stop at `--max-live`.
   A new NAK resets the growth count. No GET is retried.

The [synchronous client](examples/retire.py) sends one group at a time.
It uses the size of the group that encountered a refusal for the cut.
It waits for all its replies before sending the next group.

## What the client measures

Each sample and phase contains GETs that **started a write** during
that interval. A later response is still attributed to the original
write. Send-to-reply time includes network transfer, server work and
the delay before the client reads the complete response. Only verified
hits and confirmed misses arriving before the deadline count as timely.

| JSON field | Meaning |
| --- | --- |
| `load`, `target` | Requested aggregate GETs/s and corresponding count for the interval. Individual writes can straddle the ideal pacing schedule. |
| `sent`, `send_rate` | Actual GETs started and actual GETs/s. |
| `hits`, `misses`, `goodput` | Timely answers by outcome and the sum per second. |
| `rejected` | Timely NAKs. Each one identifies a specific refused GET. |
| `timeouts` | Late replies plus GETs still unanswered after the final drain. |
| `late`, `late_naks` | All late replies and the subset that were refusals. Late NAKs still trigger backoff. |
| `p50_us`, `p99_us`, `p999_us` | Latency percentiles among timely answers. |
| `answer_p99_us` | Latency p99 of verified hits and misses including late replies. Refusals and unanswered GETs are excluded. |
| `nak_p50_us`, `nak_p99_us` | Write to complete refusal, including late NAKs. Null when no refusal was received. |
| `window_wait_pct` | Phase only. Fraction of total worker time from finding insufficient send capacity for a due group to resuming or ending the phase, expressed as a percentage. |

The accounting identity is `sent = hits + misses + rejected + timeouts`.
A shortfall against `target` represents demand the generator never
issued. It may reflect backpressure or time spent running the generator.
`window_wait_ns` sums observed stalls across workers, so two workers
waiting 1 ms contribute 2 ms. The phase percentage divides by the
duration times the worker count.

The `client` row contains cumulative window changes, NAKs including
late ones, and actual counts per worker and per stream in worker order.
Each worker independently makes every twentieth GET a miss by default
so different rates of progress preserve the intended mix.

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
