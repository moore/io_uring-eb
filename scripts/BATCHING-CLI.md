# Pacing a fixed-rate client

Use `uring-kv bench --rates ...` on the same persistent connections and GET
protocol as the original client. The new settings are independent of the
server's controller and hard limits. For a working example see
[Try a bounded client queue](../README.md#try-a-bounded-client-queue).

| Client option | Without the flag | Effect |
| --- | --- | --- |
| `--max-live N` | 0, uncapped | At most N unexpired transmitted requests on each stream. |
| `--max-live-total N` | 0, uncapped | At most N live slots for the entire benchmark process, shared by all generators. |
| `--backlog N` | 0, or the batch size with a positive timer | At most N waiting GETs per stream, from 0 through 4,096. |
| `--batch-size N` | 8 | Upper bound on GETs starting in a single write, from 1 through 64. Use 1 to isolate the value of queueing. |
| `--batch-wait-us N` | 0 | Maximum intentional collection delay in µs, clipped to half the oldest GET's original budget. Requires a batch size above one and enough FIFO entries to hold a batch. |
| `--stall-first-ms N` | 0 | Test only. Continue sending but pause reads on connection zero during the first N ms. Must end before the schedule does. |

No flags means immediate individual writes. A batch size alone never waits.
The new pacing options use fixed-rate schedules. The existing closed-loop
`--windows` mode and strict unanswered-reply control `--max-unanswered`
remain separate. The latter is only suitable when every request receives
a reply, even after expiry.

## How slots work

1. Assign the unique ID, stream, key and logical start from the schedule.
   Changes in pacing leave future arrivals unchanged.
2. Send immediately when possible. If collecting, flush when the group fills
   or its oldest entry reaches its time limit. If the stream or client runs
   out of live slots, queue locally up to the configured bound, then skip
   new arrivals. An existing backlog refills as soon as capacity returns.
3. Process available replies and expire old attempts. Each reply, including
   a rejection, or each timeout releases one live slot at most. One freed
   slot admits one GET. Multiple freed slots allow one grouped write.
4. Reserve the smaller of the shared room, stream room, available requests
   and batch size. Recompute each remaining budget from its scheduled time.
   Expired queued attempts never reach the wire. Redis has no on-wire
   deadline, so the client applies exactly the same end-to-end checks.
5. On a short write, account for the GETs whose transmission began. Finish
   the suffix of any partial frame before the next GET. Return unused slots
   and reconsider untouched requests at the next send. If a socket would
   block with an empty queue allowance, record an unsent start.
6. Retain timed-out IDs for late validation. Redis maps responses by send
   order. Native replies can complete out of order. A client timeout does
   not cancel server work. Every attempt is charged to its original time bin.

Collection stops when the timer becomes due. Thread scheduling, socket
backpressure and waiting for a live slot can still delay transmission.
The timer limits the intentional delay, with no guarantee that a reply
will beat its deadline.

## Adaptive limits

`--adaptive-client` is an opt-in mode for rate schedules. Its default ceilings
are `--max-live 32 --batch-size 16 --batch-wait-us 1000`, with a 16-entry
FIFO by default. The per-stream live cap must be at least two and the
collection timer positive. Set `--max-live-total` separately to constrain
all workers together. The [example](../README.md#try-adaptive-client-batching)
uses 256. If a cap shrinks below current occupancy, new sends wait until
the stream has room. Each old GET keeps its existing slot and deadline.

The [ceiling test](../results/adaptive-client/explore.html#cap200)
changes just `--max-live 32` to `--max-live 16`. Both clients can fill
the server's per-stream allowance with one write. The smaller ceiling
holds excess work in the local FIFO and skips arrivals when that fills.
The larger ceiling can send another group before the first has finished.

`--client-trace` requires adaptive mode and records the first 2,048 client
intervals per generator. For a fixed comparison use `--full-refill` with
explicit positive timer and matching caps. This enables the same sparse
stream and full-group rules without changing the limits. It cannot be
combined with `--adaptive-client`. Both modes can wait for enough free slots
to start a whole group. A gap of about 118 µs on the stream, the existing
timer or schedule drain ends that wait. Neither mode reads the server's
trace. See the [policy and measurement design](ADAPTIVE-CLIENT-PLAN.md).
