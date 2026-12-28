# How a GET moves through the server

[Run the server](README.md) · [Step through the lifecycle](docs/get-lifecycle.html) ·
[Protocol](SPEC.md)

The client wants an answer before its deadline. The server controls
how much work it accepts. It estimates how long an admitted GET stays
on the server, including time in the FIFO, file I/O and socket output.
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
| First write | The socket accepts the complete miss. The server records depth 2 and retires ID 20. | 1 |
| File completion | The kernel returns ID 12's buffer. Its reply still needs a socket write. | 1 |
| Last write | The socket accepts the final byte. The server records depth 1, retires ID 12 and measures the interval. | 0 |

If the hit is ready immediately after submission, the server puts
both replies in **one vectored write**. The miss still comes first.
When the socket accepts all 4,122 bytes, the server retires the two
GETs separately at depths 2 and 1. If the socket accepts only part
of the hit, ID 12 keeps its slot until its last byte is written.

A successful server write means the local socket accepted bytes. The
client still has to receive and verify the reply. A later GET can
finish first, so clients correlate replies by ID.

## When the server reads time

One reactor owns the [admission controller](src/admission.rs). There is
no sampling thread, periodic wakeup or per-request timestamp.

1. A positive-budget GET that fits the global and per-stream limits
   enters the FIFO. On the transition from zero outstanding to one,
   the server reads the monotonic clock.
2. Each retiring GET contributes the outstanding count just before it
   leaves. This includes a canceled GET, since it occupied capacity.
   A rejected arrival never enters this count.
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

This is an approximation. Simultaneous writes, uneven arrivals and slow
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

[The reactor](src/server.rs) polls the listener, TCP sockets and
[the read ring](src/transfer.rs). It rotates the first stream considered
for admission, parses at most 1,024 newly received bytes per stream per
turn and keeps a FIFO entry per GET. Unfinished TCP frames stay in the
connection's input buffer.

| Resource | Default | Released when |
| --- | ---: | --- |
| Accepted connections | 128 | The peer disconnects and all its reads return. |
| GETs per connection | 16 | A reply finishes or work is canceled. |
| Pending NAKs per connection | 54 | A full rejection header is written or the connection closes. |
| File reads in flight | 32 | A complete read or error is reaped. |
| Read buffers | 64 | The reply finishes, or the kernel releases a canceled read. |
| Response buffer budget | 64 MiB | The fixed pool lasts for the server lifetime. |

At startup the server checks that `--buffers × (largest value + 13)`
fits `--outbound` bytes. The defaults fit values up to **1,048,563 bytes**.
For larger values, increase the budget or reduce the pool. File read
depth must fit the pool and a single connection may hold at most half
the buffers. Empty hits, misses and rejection replies use inline headers.

The server submits independent positional reads together. Each buffer
has one owner. Before writing to TCP, the reactor checks the completion
queue again without waiting. Newly ready hits can share a write with
misses and NAKs. Short or interrupted reads are resubmitted before
the reactor can sleep. A stream can write up to 32 ready frames at once
and resumes a partial frame before starting another.

When a connection closes, the reactor releases
queued and ready work, then waits for any outstanding kernel reads
before recycling their buffers and connection ID.

## Refusing a GET

The server queues a 13-byte `Rejected` header for every refused ID.
It goes straight to the stream's ready replies, bypassing the GET FIFO,
lookup and file read. The same vectored write can carry several NAKs
and successful replies. A partial write always resumes the current frame.
Sending or canceling a NAK never retires a GET or reads the server clock.

The smallest valid request is 19 bytes. If the first byte of a read
finishes a partial request, the remaining 1,023 bytes can contain at
most 53 more. The server therefore reserves 54 header slots separately
from GET capacity. With fewer slots free, it reads at most 19 bytes per
free slot. With none free it stops reading that stream until a header
finishes. Other clients can continue.

The final counters distinguish capacity refusals (`rejected_full`) from
zero budgets (`expired_on_arrival`). Their sum equals `naks_sent` plus
`naks_canceled`. Cancellation means the stream closed before the server
finished writing a refusal. Only admitted GETs contribute to `retired`.

## How the sender reacts

The [load generator](src/client.rs) assigns start times independently
of replies. It adjusts the number of live GETs and the size of outgoing
groups using observed demand and successful replies. Each stream can
hold 16 live and 16 waiting GETs by default. Collection ends by 1 ms or
half the original deadline, whichever comes first. Sparse traffic can
go immediately.

Each connection also has a [window](src/client/adaptive.rs) that starts
at `--max-live`. The smaller of this window and the generator's demand
estimate limits both the number in flight and the batch size.
By default each stream queues at most one more batch, capped by its
window. This keeps a small window from leaving many batches waiting
on the client. An explicit `--backlog` fixes the waiting capacity.

1. On a NAK, reduce the effective limit by a quarter, rounding the
   reduction down with a minimum of one. Always allow at least one
   GET. For example, a window of 16 becomes 12. Existing GETs keep
   their slots and queued requests keep their original deadlines. If
   the FIFO exceeds its new capacity, let it drain before adding work.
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

Each phase reports verified hits and misses, client skips, explicit
rejections and timeouts. A late NAK still signals pressure but stays
in the timeout count. It cannot free a second live slot. The `client`
row counts all NAKs, including late ones, plus window cuts, increases
and the smallest final window. The p99 covers timely hits and misses.
Compare the timely fraction across **all offered starts** when tuning.

## NAK experiment

We compared [the previous client and server](https://github.com/moore/io_uring-eb/tree/17b83849bf024dbc9077d816b61d74bcb60b2e8be0d66f5a31a72c917cfc081a),
the updated server with the previous client, and both updated together.
The previous client understands status 2 and releases its slot. Only the
updated client uses NAKs to shrink its connection window and waiting queue.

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
