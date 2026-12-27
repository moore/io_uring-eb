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
first, followed by the 4,109-byte hit for ID 12.

| Step | What happens | Outstanding on the server |
| --- | --- | ---: |
| Connect | Both endpoints open the stream. | 0 |
| Send | The client packs two requests, each with its own ID and remaining budget. | 0 |
| Enqueue | The server accepts ID 12 and starts timing. It accepts ID 20 into the same FIFO. | 2 |
| Dispatch | The index gives ID 12 a file offset. The miss for ID 20 is ready immediately. The FIFO is empty. | 2 |
| First write | The socket accepts the complete miss. The server records depth 2 and retires ID 20. | 1 |
| File completion | The kernel returns ID 12's buffer. Its reply still needs a socket write. | 1 |
| Last write | The socket accepts the final byte. The server records depth 1, retires ID 12 and measures the interval. | 0 |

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
| File reads in flight | 32 | A complete read or error is reaped. |
| Read buffers | 64 | The reply finishes, or the kernel releases a canceled read. |
| Response buffer budget | 64 MiB | The fixed pool lasts for the server lifetime. |

At startup the server checks that `--buffers × (largest value + 13)`
fits `--outbound` bytes. The defaults fit values up to **1,048,563 bytes**.
For larger values, increase the budget or reduce the pool. File read
depth must fit the pool and a single connection may hold at most half
the buffers. Empty hits, misses and rejection replies use inline headers.

The server submits independent positional reads together. Each buffer
has one owner. Short reads resume at the first missing byte. A stream
can write up to 32 ready frames at once and resumes a partial frame
before starting another. When a connection closes, the reactor releases
queued and ready work, then waits for any outstanding kernel reads
before recycling their buffers and connection ID.

## What the client measures

The [load generator](src/client.rs) assigns start times independently
of replies. It adjusts the number of live GETs and the size of outgoing
groups using observed demand and successful replies. Each stream can
hold 16 live and 16 waiting GETs by default. Collection ends by 1 ms or
half the original deadline, whichever comes first. Sparse traffic can
go immediately.

Each phase reports verified hits and misses, client skips, explicit
rejections and timeouts. A late reply stays in the timeout count. It
cannot free a second live slot. The p99 covers timely replies only.
Compare the timely fraction across **all offered starts** when tuning.

The [earlier measurements](https://github.com/moore/io_uring-eb/blob/347f409c7a410910c3ae7f5a06e9567b7a3e0dba8432bc265004299b473a213d/RETIREMENT.md)
describe the experiments that led to these defaults. The current
checkout uses one server path.
