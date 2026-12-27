# Transaction boundaries in a GET

[Design and results](DESIGN.md) · [Interactive walkthrough](docs/get-lifecycle.html) ·
[Server groups](#how-the-grouped-fifo-works) ·
[Resource limits](#who-owns-each-resource) ·
[Measured counts](#one-run-from-starts-to-replies) ·
[Wire example](#reproduce-the-two-get-example)

Here a **transaction** is a unit of work with an owner, a start and a
condition for handing off or releasing state. The caller asks for one
read against an immutable snapshot. There is no multi-key commit,
rollback, retry or cancellation protocol. Several transactions overlap
during a single read.

| Identifier | What it names | When it stops being needed |
| --- | --- | --- |
| Connection slot | One TCP stream and its parser, counters, ready list and writer | After close and the last outstanding reference drains |
| Request ID | One attempt on that stream, echoed in its reply | The benchmark retains the attempt through reporting to recognize late or duplicate replies |
| Optional group handle | One server-side collection of admitted GETs from the same receive | At final dequeue or cancellation, plus retirement of the last member in `full` mode |
| Job slot | A dispatched response and its progress, including any pending I/O | At retirement, once all operations using that slot are accounted for |
| Ring user data | A job slot and one operation within its current batch | After the associated completion is reaped |

One connection carries many IDs. Client skips never reach the wire.
An admitted request can leave the FIFO without becoming a job. A job can
issue multiple reads. Several jobs can share one output call. Socket
writes, TCP packets and database reads all have different counts.

**The round trip overlaps the server work.** Follow one ID from the
first request byte accepted by the client's socket to the client read
that completes the matching reply. This interval
includes transport, server queueing, lookup, any file I/O and output.
The benchmark also counts any delay between the scheduled start and
the first write. Adding server time to round-trip time would count the
same work twice.

[Setup](#setup-and-connection-lifetime) ·
[Request and transport](#from-a-scheduled-start-to-a-parsed-request) ·
[Admission and I/O](#from-admission-to-a-ready-response) ·
[Reply and cleanup](#from-ready-bytes-to-an-observed-answer) ·
[Timing](#clocks-and-observability)

## Setup and connection lifetime

**1. Build and open the snapshot.** The [builder](src/fixture.rs#L70)
creates a fresh directory, writes and syncs `records.bin` and `index.bin`.
The latter starts with `UKV1IDX\n` followed by 20-byte big-endian entries
containing an unsigned 64-bit key, 64-bit offset and 32-bit length.
[Opening](src/fixture.rs#L28) checks the marker, complete entries,
duplicates, overflow, body limit and file bounds. The server owns the
hash map and open file for its entire lifetime. The operator must keep
the files immutable. The server never publishes a replacement snapshot.

**2. Start the reactor.** [Server initialization](src/server.rs#L286)
checks flag combinations and limits, creates the ring and transfer
buffers, binds the listener and creates the pipe pool. The listening
address and pipe capacity go to stdout. Ring setup must be allowed for
the process. Tests used an ordinary Linux user outside the restricted
sandbox. A failed ring setup stops startup.

**3. Connect and accept.** [The benchmark](src/client.rs#L975) connects
all streams, sets nonblocking mode and `TCP_NODELAY`, assigns them
round-robin to generators and synchronizes the generators at a common
start time. [The reactor](src/server.rs#L453) accepts and configures its
end independently. The first accept starts the optional sampler. In
`--clock admission` only the sampler sets a clock origin. Other modes
set the reactor's origin at first accept. There is no application handshake. The
client workload clock excludes connection setup. The server can still
be accepting peers when the first GET arrives.

`--clients 8` is a lifetime accept count for a test server. It exits
after those eight connections have closed and drained. With the default
of zero the server keeps accepting connections as space opens. It has
room for 128 connection slots. The one-shot [`get` command](src/client.rs#L38)
has its own connection and starts timing after connecting.

## From a scheduled start to a parsed request

**4. Offer and enqueue at the client.** The [fixed-rate scheduler](src/client.rs#L718)
chooses a start independent of replies. Request IDs start at one
and cycle across streams. The deadline starts at the **scheduled**
time, even if the generator runs late. The alternative window test
starts an attempt when a slot opens.

For example, at 200k/s the schedule advances by 5 µs per ID. With eight
connections, IDs 12 and 20 both use the fourth stream, at 55 and 95 µs
from the start. [Seed 2902](#one-run-from-starts-to-replies) selects
keys 783 and 4096. The [two-GET example](#reproduce-the-two-get-example)
uses that pair in isolation. The archive does not record which IDs
actually shared a write.

The [offer path](src/client.rs#L461) records the attempt first. Less
than one whole microsecond left means `Unsent`. A full waiting FIFO
can make it `Limited`. Otherwise the per-stream FIFO holds the attempt
index. An immediate send can pass through this queue in the same turn.
Only attempts still waiting after the offer count toward the reported
client queue measurements.

**5. Dequeue and write requests.** A [refill](src/client.rs#L608) first
finishes any partial frame. Under the adaptive policy, a full group with
room, the collection timer, a sparse stream or the end of the schedule
can trigger a send. The timer uses the oldest start and at most half its
original budget. A trigger still needs socket and live capacity.

[Flush](src/client.rs#L532) expires unsent work at the front, reserves
shared credits, then encodes each GET separately. For a 2,000 µs budget,
a GET already 600 µs old sends 1,400 µs. A younger GET in the same
write can send a larger duration. The write is a batch of ordinary
requests with no group ID or requirement that the answers arrive together.

After a [short request write](src/client/pacing.rs#L132), every frame
touched by at least one byte becomes live. The client retains the
unfinished suffix of the last touched frame. It releases reservations for
untouched frames, keeps them in the FIFO and recomputes their budgets at
the next attempt. A timeout cannot erase a partially written frame.

**6. Receive and parse.** The [server](src/server.rs#L495) reads up to
1,024 bytes once per readable connection per reactor turn. It parses
every complete request in that input and keeps a partial tail. Invalid
framing closes the stream. One valid frame increments `received`.
The server can decline it before allocating a job or submitting any I/O.

### Native wire contract

All integers in the [frame headers](src/wire.rs) are packed unsigned
big-endian values. There is no length prefix around a group.

| Direction | Fields in order | Common size |
| --- | --- | ---: |
| GET | ID (8 bytes), remaining µs (8), key length (2), key bytes | 26 bytes for an 8-byte key |
| Reply | ID (8), status (1), body length (4), body | 4,109 bytes for a 4 KiB hit |
| Header only | Same reply with zero body length | 13 bytes |

Keys must be 1–256 bytes. Only 8-byte keys can match this index.
The body limit is 16 MiB, subject to the configured memory budget.
`0 HIT` can have an empty body. `1 MISS` and `2 REJECTED` require zero
length. Silence leaves the outcome unknown. The Redis control uses
[RESP2](src/resp.rs) with a FIFO of sent IDs per stream since replies
are ordered and carry no native ID or deadline.

## From admission to a ready response

**7. Admit and enqueue at the server.** [Admission](src/server.rs#L636)
checks the stream, shared GET limit and space in the global FIFO.
Ordinary excess work can be shed before reading the clock. On the
measured `--clock receive` path, timed frames completed by one receive
share one arrival timestamp. The server adds the duration with checked
arithmetic to obtain a local expiry. An overflow is a framing error.
Zero budget expires immediately.

The [policy](src/policy.rs#L19) requires enough remaining time for the
configured wait and service estimates, 5 and 30 µs by default. These
are fixed inputs. Feedback adjusts the admission limit separately.

The [100 ms admission experiment](COUNTER-ADMISSION.md) skips these
fixed estimates and all later server expiry gates. After the explicit
zero-budget case, `screen` checks resource headroom and the current
GET cap. With [predictive admission](HYBRID-ADMISSION.md), it also
compares the request's remaining time with the projected mean time
to retirement. The helper publishes the forecast and the cap together.
A forecast refusal queues no GET and reserves no file read. A small
rejection reply can still occupy a writer. Jobs that enter the FIFO
keep the same lookup, output and retirement rules. A later contraction
blocks new admissions until space opens. It never evicts existing jobs.

The [retirement-driven controller](RETIREMENT.md) uses the same
admission decision with no helper thread. The first accepted GET starts
a busy interval. A release closes it when the server has no admitted
GETs left or 10,000 have retired. Rejection frames, file completions
and partial socket writes do not advance this count.

| Decision | Next owner or outcome |
| --- | --- |
| Proceed | Increment the stream count. Enqueue the GET individually or append it to this receive's group. Publish the admitted population to feedback after each entry. |
| Full | Normally drop silently. `--reject-overload` can create a bounded header-only job if there is stream and output room and no rejection pending on that stream. |
| Infeasible | With output room, create a rejection job directly. Otherwise suppress it. Neither branch performs a lookup. |
| Expired | Discard without a read. A missing reply can only be observed as a timeout at the client. |

**8. Dequeue and look up the key.** [Dispatch](src/server.rs#L763)
rechecks the front against fresh time and the 30 µs service estimate.
An expired or infeasible entry is popped and released. If the entry is
feasible but read depth or the pipe pool is exhausted, it stays at the
head. This check precedes lookup, so even a future miss can wait there.

After popping, the reactor records time since the arrival anchor and
looks up the key. It checks job space and the entire response byte
reservation. Failure here is another capacity drop. A successful
transition from `Waiting` to [`Job`](src/server.rs#L820) keeps the
admitted GET counted once. A miss or empty hit goes straight to the
connection's ready list. A nonempty hit acquires a pipe token and
passes a fresh expiry check before its first read.

**9. Prepare, submit and finish file I/O.** On the per-GET buffered path,
[issue](src/server.rs#L887) charges a read slot. The [transfer layer](src/transfer.rs#L243)
prepares a submission queue entry (SQE) for an explicit file offset
and a stable buffer after the header. [Flush](src/transfer.rs#L407)
submits pending entries together. Each slot has at most one pending
operation batch. Ring user data is `4 × slot + operation`.

The [completion pass](src/transfer.rs#L420) maps completion queue
entries (CQEs) back to that batch. It reconciles all results before
reusing the slot. A positive short read advances by the actual count.
Output can start with a chunk. More reads use the original offset plus
body bytes already sent. Zero bytes on a requested fill or an I/O error
fails the transfer and closes the stream. Only lookup can establish a miss.

On the original splice path, the real pipe carries data. A linked
fill, header and drain can have three completions for one batch.
Canceled successors after a broken link transfer no bytes. Residual
pipe contents require a replacement before reuse. The linked path
reserves the writer before submission and has no intervening output
deadline check inside a submitted chain.

### How the grouped FIFO works

The single reactor owns the FIFO. No other thread edits it. By default
it uses a preallocated `VecDeque<Waiting>`, a circular buffer with one
record per GET. The [server batching experiment](SERVER-BATCH.md)
uses a `VecDeque<usize>` of handles into a preallocated `Slab<Group>`.
Each group stores a connection, up to 16 waiting GETs and a cursor over
the remaining requests. Each member retains its ID, key, budget and
timing state. Timed receives still share one arrival anchor. Hybrid
probes can have different start times within a group. A handle stays
local to the server.

1. **Collect.** [The parser](src/server/groups.rs#L249) takes a snapshot
   of available capacity at the start of a group. Each admitted frame
   spends one unit of that capacity. The first admitted GET adds a handle
   to the FIFO. The rest append to that group until it fills or parsing
   stops. There is no wait for another receive. A partial final frame
   belongs to the receive that completes it. The next group sees any
   change to the feedback limit.
2. **Take a prefix.** [Dispatch](src/server/groups.rs#L279) processes as
   many members as resources allow. For example, suppose A, B, C and D
   arrive together and only two read slots are free. If A and C are hits
   and B is a miss, the reactor prepares two reads, makes B ready and
   leaves D at the front with its original arrival and budget. This is one
   FIFO entry, three dequeued GETs and one GET still waiting.
3. **Check deadlines.** `queue` samples time for each dispatch and each
   first read. `clock` and `full` take one dispatch timestamp per prefix
   and a [second timestamp](src/server/groups.rs#L326) after lookups and
   reservations. Each hit must still have time left at this second check.
   Every resumed prefix gets new timestamps. A preemption between a
   sample and submission can still make a decision stale.
4. **Publish reads.** In `full`, [one SQ publication](src/transfer.rs#L358)
   places the surviving first reads together. A and C have different
   SQEs, buffers, completion tokens and results. The later flush can
   include other groups. There is no cross-key link or all-or-nothing
   completion. Subsequent chunks use the existing individual writer.
5. **Deliver ready members.** In `full`, a connection queues one job slot
   for a [run of ready members](src/server/groups.rs#L393). If C finishes
   while A waits, C can leave immediately. If the writer has already
   drained B and C, A opens another run when it finishes. Ready members
   can share a write with other groups. Retiring a GET releases its own
   credit. The last retirement frees the group once its queued suffix
   is gone. In `queue` and `clock` the group ends at final dequeue.

## From ready bytes to an observed answer

**10. Choose a writer and start output.** A connection has a ready
list of job slots and at most one [writer](src/server.rs#L919). A
slow file read leaves the writer free for a later ready reply.
Until the first header byte goes out, an expired job can be suppressed.
Once any part of the frame is written, the writer must finish it or
close the stream, even after expiry.

With `--writes batch` the reactor [combines](src/server.rs#L963)
consecutive untouched, fully buffered, unexpired frames for one socket
in a vectored write. It checks them against one fresh timestamp and
stops at the first ineligible frame. It never waits for a bigger group.
A single frame or a continuation can use a direct send. A blocked
writer waits for writable readiness. After a short write, fully sent
frames can retire, the partial frame keeps the writer and untouched
frames remain queued. Header and body offsets advance independently.

**11. Retire on the server.** Direct sends post local completion records,
one per touched job in a group. They share the [completion logic](src/server.rs#L1046)
with ring operations but generate no socket CQEs. A finished reply means
the socket accepted all frame bytes. The server counts `completed`,
including rejection frames, and [retires](src/server.rs#L1085) the job.
An expired job can also retire without a completed reply. The server
does not wait for peer acknowledgment or application verification.

**12. Receive, verify and release at the client.** The [client](src/client.rs#L665)
timestamps a successful read once and uses that timestamp for each frame
completed by the read. It checks the generator, stream, ID, status and
length, regenerates expected hit bytes from the key, and verifies misses.
Invalid data, duplicate IDs and premature disconnects fail the benchmark.
Verification follows the receive timestamp. Its CPU cost can delay
subsequent reads.

The client [settles the attempt](src/client.rs#L886) against the original
start. Equality with the deadline is late. A timely rejection releases a
live slot but earns no credit. [Expiry](src/client.rs#L642) also releases
a live slot, without sending a cancellation. A later reply is still
parsed and verified. It changes `Timeout` to `Late` and releases no
second live slot. The separate `owed` count falls only on a real reply.

**13. Close and drain.** The benchmark stops scheduling, finishes partial
requests and waits for live or queued attempts to resolve. The native
client then listens for another 20 ms for late frames. Redis requires
all replies and has a 10 s drain guard. Drain time never extends a GET
deadline. Server [disconnect](src/server.rs#L1124) closes the stream for
new work, removes its FIFO entries and retires idle jobs. Busy jobs
retain their slots until their completions arrive. The connection slot
cannot be reused while that work remains. At finite shutdown the reactor
checks that the queues, jobs, reads and reserved bytes have drained and
all pipe tokens have returned.

## Who owns each resource

These are the settings of the [200k/s comparison](results/redis-match/sustained/environment.json).
Numbers apply to one server or one benchmark client process.

| Resource | Bound | Acquired | Released |
| --- | ---: | --- | --- |
| Client waiting FIFO | 16 per stream | Offer held for collection or capacity | Start transmission or expire unsent |
| Client live GETs | Up to 16 per stream | Reserve before writing, keep only touched frames | Reply or timeout, once |
| Shared client reservations | 256 configured | Atomic reservation across four generators | Unused credit immediately, live credit as above. Eight streams allow at most 128 live GETs |
| Server stream | 16 queued plus active | Accept work on this stream, including a rejection job | Drop queued work or retire a job |
| Shared server admission | 128 fixed, or initially 32 up to 128 | Admit a GET to the FIFO | Drop or retire it. Rejection jobs are excluded |
| Shared server FIFO | 128 GETs | Enqueue a `Waiting` record or add a group member | Pop at dispatch or remove on disconnect |
| Optional server group storage | 128 groups in `queue` and `clock`, 320 in `full` | Create one group on first admission | Last queued member removed and any retained jobs retired |
| Job storage | 192 slots | Create a response job, including header-only replies | Reconcile the last completion and retire |
| Pipe tokens | 64 | Start a nonempty hit | Retire the job. The token stays held across chunks |
| Read depth | 32 | Prepare a fill | Process its completed batch, even on disconnect |
| Response bytes | 64 MiB total, 32 MiB per stream | Reserve header plus full body before starting a job | Retire the job, including on a drop |
| Stream writer | One per connection | Select a ready job or reserve a linked chain | Complete the frame, drop before output or close and drain |

The [buffer allocator](src/transfer/control.rs#L94) additionally requires
all 192 maximum-sized frames to fit the configured byte budget.
With the default data this is 192 × 4,109 = 788,928 bytes of frame
storage. The outbound limit measures reservations. It excludes the
index, socket buffers, file cache, client attempt history and other
process memory. The benchmark retains up to ten million attempts.

## Clocks and observability

| Interval | Start and end | What the saved runs establish |
| --- | --- | --- |
| Client latency | Scheduled start through the read that completes a frame | Percentiles for timely hits and misses. Includes generator delay, local waiting, both network directions and server work |
| Client FIFO wait | Offer through departure from the local FIFO | `queue_ns / queued` for attempts that actually waited, including queued expirations. `lag` at send also includes initial generator delay |
| Server FIFO wait | Server arrival anchor through pop | `stats.queue_us / stats.dequeued` over the whole run. Includes popped drops, excludes work removed on disconnect |
| Server residence | Admission through exit, including active work and output stalls | Feedback estimates the mean from sampled occupancy and departures. It includes admitted work dropped later |
| Server CPU per reply | Process CPU divided by completed frames | Whole trial including warmup and drain. Includes protocol, scheduling and polling costs |

No clock epoch is shared across the network. The wire carries a duration
rounded down to microseconds. Time between encoding it and anchoring it
at the server can make the server's expiry too late for the caller.
Sharing a receive timestamp can shorten the local budget of a later
frame. Dispatch, pre-read and initial output still check fresh time.
The grouped path can share a check across a bounded slice. The server
FIFO wait then runs to the slice's dispatch timestamp for each member.

With `--clock admission`, the reactor has no time origin, per-GET
deadline or cached time. The helper uses a [relative wait](src/admission.rs#L402)
and takes one sample per 100 ms decision. The [report](src/server.rs#L1165)
sets `queue_timed` and `service_timed` to false, `clock_reads` to zero
and queue, service, lateness and elapsed-time measurements to `null`.
Only the client measures the actual deadline outcome.

With `--clock hybrid`, the reactor can timestamp selected admissions
and retirements. A timestamp follows the member through any group split.
Canceling queued work or retiring a job closes the sample, including
on disconnect. A rejection never starts a sample. The sampler receives
counts and summed durations, without per-GET callbacks to another thread.
The [probe experiment](HYBRID-ADMISSION.md) measures both the cost and
the accuracy of using direct samples when they are available.

With `--clock retire`, the reactor tracks the number of admitted
GETs just before each release. When the population reaches zero or
the count reaches 10,000, the reactor closes the interval and updates
the limit. It reuses the end timestamp when some GETs remain. After
a drain, the next admission starts timing again. A refused idle
candidate can also require a timestamp to age out the previous
forecast. The [timing experiment](RETIREMENT.md) checks the estimate
against independent full and one-in-256 measurements. A file CQE is
never itself a timestamp or evidence that the client got its reply.
`--retire-midpoint` tracks one additional sum over consecutive
releases. Both timing boundaries and resource ownership stay the same.

The [server helper](src/admission.rs#L421) samples a packed count of
admissions and outstanding GETs, normally eight samples per 4 ms
window. It uses actual elapsed time. For each sample interval it adds
the average of the two endpoint occupancies times the elapsed µs.

```text
outstanding GETs = queued GETs + active jobs − active rejection jobs
exits            = new admissions + starting outstanding − ending outstanding
estimated mean   = accumulated GET·µs / exits             (when exits > 0)
```

The [controller](src/admission.rs#L192) uses a 10% band around its
target. With pressure it can grow below the band. Above the band it
can contract under pressure or substantial occupancy. Work with no
exits triggers a separate stall rule. The helper sets the next cap.
The reactor still makes the decision for each request. The
[client controller](src/client/adaptive.rs#L35) runs independently and
receives no server limit signal.

**There is no per-GET latency breakdown in these archives.** Connection
setup, one-way transport, lookup, read completion and socket wait are
distinct boundaries even when they have no separate timers. In
`--clock receive` runs, `service_timed` is false. Zero service time or
`completed_late` in the server counters means that measurement was
disabled. The client still measures lateness. Subtracting queue means
from a client p99 cannot recover file or network latency.

## One run from starts to replies

Here is [repetition 1, seed 2902](results/redis-match/sustained/trials.jsonl.gz)
of the 200k/s workload. This example uses **all 31 seconds including
warmup** so the client totals cover the same starts as the server's
final counters. The [performance table](DESIGN.md#measured-results)
excludes warmup and takes medians over six runs. The table below shows
counts from two runs with the same schedule. It is not an event trace.

| Boundary | Fixed | Feedback | Counted unit |
| --- | ---: | ---: | --- |
| Scheduled | 6,200,000 | 6,200,000 | Attempts across 8 connections |
| Skipped at client | 559,128 | 711,193 | Starts declined at capacity |
| Expired unsent | 0 | 304 | Starts without a transmitted frame |
| Request writes | 354,960 | 366,064 | Successful socket writes by the client |
| Server receive calls | 353,077 | 354,289 | Socket read attempts, including checks that return no data |
| Sent and parsed | 5,640,872 | 5,488,503 | GET frames received by the server |
| Enqueued | 5,640,872 | 5,461,420 | Server admissions |
| Dequeued | 5,640,872 | 5,461,420 | Entries popped, including later drops |
| File reads | 5,356,425 | 5,186,149 | Read operations, one SQE and CQE each here |
| Ring submissions | 167,394 | 162,378 | Calls to submit pending SQEs |
| Output calls | 593,592 | 584,321 | Server send or vectored write attempts |
| Server completed | 5,640,872 | 5,461,304 | Complete frames handed to TCP |
| Client late | 0 | 1,276 | Complete replies received too late |
| Client unanswered | 0 | 27,199 | Sent attempts with no complete reply by end of drain |
| Verified on time | **5,640,872** | **5,460,028** | Timely hits plus confirmed misses |

The fixed run averaged **15.89 GETs per request write**, **32.00 reads
per ring submission** and **9.50 replies per output call**. Each stage
forms its own groups. TCP can split or combine the client's writes.
The 284,447 misses explain why fewer file reads than replies were needed
in this run. Other runs can spend a read on a response that expires.

The feedback run shows how to reconcile losses without double-counting.

```text
6,200,000 starts = 711,193 skipped + 304 unsent + 5,488,503 sent
5,488,503 sent   = 27,199 unanswered + 5,461,304 returned
5,461,304 replies = 1,276 late + 0 timely refusals + 5,460,028 timely GETs
5,460,028 timely = 5,184,819 hits + 275,209 misses
   28,779 client timeouts = 304 unsent + 27,199 unanswered + 1,276 late
```

The server declined 27,075 at capacity before timing them, found eight
infeasible, and admitted the rest. It counted 14 drops at dispatch and
110 before output. Three rejection frames finished on the server and
none were timely at the client. **A server drop and a client timeout
can describe the same attempt.** Do not add them together. In general,
`dropped_full` can also include a failed byte reservation after dequeue.
`limited` on the server records pressure and can overlap other counters.

| Mean time in this pair | Fixed | Feedback | Population |
| --- | ---: | ---: | --- |
| Client FIFO | 403 µs | 428 µs | Attempts that waited at the client, including expirations |
| Server FIFO | 383 µs | 386 µs | Requests popped from the shared queue |
| Total server residence | Unmeasured | 654 µs | Helper estimate over admitted work exiting during complete sampling windows |

The 654 µs already includes queueing. The remaining time covers a mix
of work, including file reads and waiting for the socket. These means
alone cannot isolate the cost of either.

In the fixed run the high-water marks were 96 queued, 72 active, 32
reads, 64 pipe tokens, 263,080 reserved bytes and 128 admitted GETs
outstanding. Peaks occur at different times. The queue and active peaks
cannot be summed to infer peak occupancy. Both runs ended with zero
queued, active or outstanding work and all 64 tokens free.

To inspect the counts locally, run this from the repository root.
The [archive audit](results/README.md#per-get-redis-match) also checks
the controller decisions and derived tables.

```sh
python3 - <<'PY'
import gzip, json
with gzip.open("results/redis-match/sustained/trials.jsonl.gz", "rt") as data:
    for trial in map(json.loads, data):
        if trial["engine"] != "uring" or trial["rep"] != 1:
            continue
        server, client = trial["server"], trial["client"]
        counts = {k: sum(p[k] for p in trial["phases"]) for k in
                  "offered limited unsent sent late rejected hits misses timeouts queued queue_ns".split()}
        print("feedback" if server["controller"] else "fixed", trial["seed"])
        print(counts, client["request_writes"], client["unanswered"])
        print(server["stats"], server["transfer"])
        stats, ctrl = server["stats"], server["controller"]
        print("client FIFO µs", counts["queue_ns"] / counts["queued"] / 1000)
        print("server FIFO µs", stats["queue_us"] / stats["dequeued"])
        if ctrl:
            print("residence µs", ctrl["total_area_twice_us"] / (2 * ctrl["total_departures"]))
PY
```

## Reproduce the two-GET example

Use a release build with the [default 4,096-key fixture](README.md#try-a-lookup)
in `target/example`. Run this server by itself in one terminal.

```sh
target/release/uring-kv serve target/example --clients 1 --per-connection 16 \
  --max-outstanding 128 --clock receive --transfer buffer \
  --write-mode direct --writes batch --no-pipe-probe
```

In a second terminal, from the same directory, send two requests on one
connection. This framing check sends both GETs directly, bypassing the
benchmark scheduler and its queue. It uses a 100 ms server budget per
GET and accepts either reply order.

```sh
python3 - <<'PY'
import socket, struct
with open("target/example/records.bin", "rb") as data:
    data.seek(783 * 4096)
    expected = {12: (0, data.read(4096)), 20: (1, b"")}
def get(request_id, key):
    return struct.pack(">QQHQ", request_id, 100_000, 8, key)
with socket.create_connection(("127.0.0.1", 7070), timeout=2) as sock:
    sock.sendall(get(12, 783) + get(20, 4096))
    with sock.makefile("rb") as replies:
        while expected:
            request_id, status, length = struct.unpack(">QBI", replies.read(13))
            code, body = expected.pop(request_id)
            assert (status, length) == (code, len(body))
            assert replies.read(length) == body
            print(request_id, "HIT" if status == 0 else "MISS", length)
PY
```

For the [observed exchange](DESIGN.md#one-connection-two-gets) the
output was `20 MISS 0` followed by `12 HIT 4096`. The server's final
report showed two admissions, two dequeues, one file read and two
completed frames. TCP segmentation and scheduling can vary. The
[gated read test](src/server/live.rs#L320) deliberately holds one
splice until a second reply on the same stream has been received.

## Checks for changes to these boundaries

| Property to preserve | Existing check |
| --- | --- |
| Split and combined frames, empty hit versus miss | [Wire tests](src/wire.rs#L100) |
| Full or infeasible work causes no read | [Fake clock policy](src/policy.rs#L45) and [live admission](src/server/live.rs#L473) |
| A short request write spends credit only on touched frames | [Partial client writes](src/client/tests.rs#L317) |
| A late reply never releases a second slot | [Client expiry](src/client/tests.rs#L142) |
| Splitting a group preserves its budgets and queue order | [Partial dispatch](src/server/live/batching.rs#L263) |
| Every group width preserves the per-GET limit | [Two streams over 16 rounds](src/server/live/batching.rs#L628) |
| A slow group member leaves ready members free to finish | [Gated buffered read](src/server/live/batching.rs#L368) |
| Admission-only mode drains work after a cap reduction and suppresses reactor clocks | [Expired positive budgets](src/server/live/batching.rs#L86) and [bounded rejections](src/server/live/batching.rs#L135) |
| A partial write can touch two groups without losing the writer | [Short grouped output](src/server/live/batching.rs#L404) |
| Output resumes at the correct byte even after expiry | [Grouped writes](src/server/live.rs#L62) and [partial header](src/server/live.rs#L434) |
| Canceled links and disconnects leave reusable resources | [Partial transfer tests](src/transfer.rs#L471) and [stalled reader](src/server/live.rs#L362) |

See the [test commands](README.md#tests) for portable checks and live
Linux tests using real rings, temporary files and loopback TCP.
