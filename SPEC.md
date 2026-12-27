# A read-only key-value store with deadline-aware I/O

**Initial experiment specification · Draft 0.1**

Based on `read-only-kv-design.md` (December 24, 2026).

For the implemented baseline, see the [current design and results](DESIGN.md)
and [transaction boundaries](TRANSACTIONS.md). This specification also
includes proposed experiments that have yet to run.

Can a server sustain useful throughput as offered load exceeds capacity, keep
resource use bounded, and recover promptly when the load falls? Does running
the same scheduling decisions inside `io_uring` with eBPF improve the result?

The first milestone is **one correct, deadline-aware GET from a real file to
a TCP client as an ordinary Linux user**. Establish this baseline before
changing the scheduler, client pacing, transfer method, or executor.

## 1. Success criteria

Optimize in this order.

1. **Goodput.** Maximize the number of correct, on-time lookups per second.
   Also measure useful record bytes per second.
2. **Predictability.** Minimize jitter and tail latency near saturation.
3. **Latency.** Reduce end-to-end time, including queueing, storage and delivery.

Correctness and resource limits apply at every load. The performance hypothesis
is that goodput levels off near capacity while excess requests are shed. A drop
in goodput or prolonged recovery is a result to report. Lower latency among the
surviving replies alone does not establish an improvement.

## 2. Baseline and scope

| Component | First implementation |
| --- | --- |
| Offline builder | Write immutable record bytes and an index mapping each unique key to a file, byte offset and exact length. Produce known answers for client verification. |
| Server | Load the index into memory, open the files read-only and serve one snapshot over persistent TCP on a trusted test network. |
| Executor | Use Rust in userspace. Keep the decision loop allocation-free and `no_std`-compatible, with explicit time, capacity and completion inputs. Keep Linux calls in an adapter. |
| Client | Pipeline GETs, enforce deadlines, verify complete replies against the fixture and record outcomes. |

At startup, reject duplicate keys, overflowing ranges and ranges outside their
files. Each read holds a handle to the selected snapshot. The bytes in its
indexed range are exactly the response body. Keep the backing files immutable
while the kernel or network may still reference them.

The baseline must run without root, extra Linux capabilities, eBPF or kernel
patches. It needs readable files, an unprivileged TCP port and an environment
that permits ring creation and the required operations. Try the operations in
the actual execution environment. A sandbox can deny access even when the
[host policy](https://docs.kernel.org/admin-guide/sysctl/kernel.html#io-uring-disabled)
allows it. If the environment denies access, fail startup with the operation
and OS error. Mark the affected integration tests as blocked and run portable
tests separately.

Concurrent writes, MVCC, durability, recovery of stored data, compaction, a
disk-resident index, kTLS and QUIC are outside this experiment.

## 3. GET protocol

### Provisional wire format

The following choices make the first fixture and client interoperable. All
integers are unsigned, big-endian and packed without padding. Every request is
a GET. TCP reads may split a frame or contain several frames.

| Frame | Fields in transmission order | Fixed bytes |
| --- | --- | ---: |
| Request | `request_id: u64`, `remaining_us: u64`, `key_len: u16`, then `key_len` key bytes | 18 |
| Response | `request_id: u64`, `status: u8`, `body_len: u32`, then `body_len` record bytes | 13 |

Keys are nonempty byte strings. Enforce configured key and record size limits
within the field widths before allocating or reserving space. Close the
connection on invalid framing. A partial frame at disconnect is incomplete.

| Outcome | Meaning to the requester |
| --- | --- |
| `0 HIT` | The complete body matches the indexed range. An empty record is valid. |
| `1 MISS` | The snapshot has no such key. Body length is zero. |
| `2 REJECTED` | The server declined this attempt. Body length is zero. |
| No complete matching reply before the deadline | The lookup outcome is unknown. Silence never establishes absence. |

Use a fresh request ID for every attempt on a connection. Never reuse an ID
after timeout. Responses may arrive in any order. The client must consume and
discard an entire late frame before parsing the next one. A retry uses a fresh
attempt ID but keeps the original logical operation and deadline.

### Deadlines

The client starts a monotonic timer when the logical GET starts. Immediately
before sending, it encodes the remaining duration in whole microseconds, rounded
down. On receipt of the complete request, the server samples its own monotonic
clock once and computes `expiry = received_at + remaining_us` with checked
arithmetic. Reject an unrepresentable duration. Zero expires immediately.

At every stage, `now >= expiry` means expired. Queueing consumes the original
budget. The server cannot account for all transit and socket buffering time.
The client decides timeliness when it receives the final byte of a matching
frame. Neither endpoint needs the other's clock epoch.

## 4. Request lifecycle

Start with one bounded FIFO. Size the CPU worker pool to the CPU allocation.
Each worker can have multiple reads outstanding. Configure separate limits for
queued work, in-flight storage operations, pipes and pending outbound bytes.
Limit each connection's share so one stalled reader cannot exhaust the pool.
Charge reserved resources until released, even after a client times out.

1. **Admit.** Drop expired requests. Shed work if capacity is exhausted or if
   estimated queue wait plus service time exceeds the remaining budget.
   Send a rejection only if time and output capacity permit.
2. **Dispatch.** Recompute the remaining time at the head of the queue.
   Shed expired or infeasible work before issuing file I/O. Resolve the key in
   the snapshot. A miss needs only a response header.
3. **Read.** Reserve capacity for a hit and submit asynchronous file I/O through
   `io_uring`, including for likely cache hits. If dispatch must wait for
   resources, keep the wait bounded and repeat the deadline check before I/O.
4. **Respond.** Serialize whole frames per connection, including misses and
   rejections. Check the deadline immediately before committing to output.
5. **Retire.** Account for all completions, including failures, cancellations
   and late results. Release each owned resource exactly once.

Begin with configurable estimates for queue wait, lookup, storage and response
time. Record actual queue residence and prediction errors by size and observed
cache behavior where measurable. Admission cannot assume a cache hit.

**Example.** A GET arrives with 2 ms left. Estimated queue wait is 0.5 ms and
service time is 0.8 ms, so the server admits it. After 1.4 ms in the queue,
only 0.6 ms remains. Drop it at dispatch without submitting a read.

### Optional feedback experiment

Compare a fixed limit with one adjusted in the background against a target
for mean time from admission to exit. Include both waiting and active GETs.
Enforce the current limit before enqueueing, keep all resource ceilings and
allow already admitted work to drain if the limit falls. Track the cost of
estimating time, losses, timely throughput and recovery. Preserve fresh
deadline checks at dispatch, before reading and before starting a response.
Test sharing arrival timestamps separately. Earlier timestamps can shorten
the remaining budget. See the [plan](scripts/ADMISSION-PLAN.md) and
[results](ADMISSION.md).

### Experiment with a 100 ms admission clock

`--clock admission` is an explicit exception to the per-request server
deadline rules. Require a positive `--target-us` for the mean time a GET
spends queued **and** active. Preserve the wire format, the zero-duration
rule, the client deadline and all hard limits. The capacity-only control
admits positive durations solely on available room. Never derive a
server expiry or cancel admitted work for age. A late answer still needs
a complete, verifiable frame.

Only the admission thread may sample elapsed time. Establish its origin at
startup and take one counter snapshot and one monotonic sample per 100 ms
tick. Use actual elapsed time and the same bounded feedback rule. Let the
current population drain if the cap falls below it. Instrumentation that
would read the reactor clock must fail configuration. Validate the clock
calls independently of throughput. Compare individual FIFO entries and
grouped reads using [the same clients](scripts/COUNTER-ADMISSION-PLAN.md).

### Predictive admission and load-dependent measurement

In the next experiment, **make the last deadline decision before
enqueue**. A GET can expire after that point. The server can still read
the file and complete a response. Keep per-stream capacity, FIFO limits,
buffer ownership, partial writes and disconnect cleanup intact. The
client still discards late answers and verifies every response.

- Select `--clock hybrid` to let the reactor time a bounded sample of
  admitted GETs until retirement. Use the most direct estimate available
  with spare capacity. Stop selecting under pressure. Fall back to
  time-weighted occupancy divided by exits per unit time. The background
  controller runs every 100 ms in either case.
- Independently enable `--predict-budget` with any admission-only clock.
  Publish the forecast and cap together. Decline a positive budget at
  or below the forecast before consuming a FIFO entry. Without useful
  history, use the available room. A refusal can produce a bounded
  `REJECTED` frame. It is never a miss.
- Audit estimated means against complete residence measurements in
  separate runs. Report the impact on timely answers, late answers,
  refusals, clock reads and file reads. See the
  [measurement plan](scripts/HYBRID-ADMISSION-PLAN.md).

### Retirement-driven feedback

With `--clock retire`, update locally on the earlier of 10,000
retirements or a transition to zero queued plus active GETs.
Count all admitted GETs exactly once, including canceled work.
Exclude refusals. An empty FIFO by itself is insufficient. Start
timing again on admission after idle. Reuse a count-boundary
timestamp when there is still work. Keep the same pre-enqueue
budget test and resource limits. Never let a stale estimate
permanently prevent admission when empty.

When prediction is enabled, age out the forecast on the next
eligible candidate after one target interval idle, capped at
100 ms. Allow `--idle-reset-us` to set an explicit interval for
comparison. An idle refusal must never restart the interval.

Measure the cost of frequent drains and compare the approximated
mean with individually timed retirements. Distinguish inter-departure
spacing from latency. Test `--retire-midpoint` to average the depth
before each release with that at the first consecutive release,
resetting at every admission or interval boundary. Use the same
clock readings in either case. Include partial intervals at drain and separate
the correctness audit from speed tests. See the
[retirement protocol](scripts/RETIREMENT-PLAN.md).

### Transfer and ordering

Give each active body transfer an exclusive empty pipe. Use the indexed file
offset explicitly. The splice path must avoid inspecting or copying record
bytes in the application. Measure kernel copying and worker scheduling costs
where observable.

**Pipelined connections (default).** Submit file-to-pipe splices independently.
When the first chunk is ready, acquire the connection's sole output slot and
recheck the deadline. If expired, release the slot and discard the response.
Otherwise send its header followed by its body. A stalled first read leaves
the stream free for a later ready reply. Hold the slot through the last body
byte once output begins.

**Single outstanding request.** Configure this mode explicitly for runs with
one outstanding request per connection. An idle socket alone gives no guarantee
that a second request won't arrive during a slow read. For a nonempty record
that fits in the pipe, reserve the stream, check the deadline and submit this
chain in one batch.

| Order | Operation | Flags |
| --- | --- | --- |
| 1 | `IORING_OP_SPLICE` from file to pipe | `IOSQE_IO_LINK` |
| 2 | `IORING_OP_SEND` of the response header | `IOSQE_IO_LINK`, `MSG_WAITALL` |
| 3 | `IORING_OP_SPLICE` from pipe to socket | End of chain |

The chain can start sending as soon as the first splice succeeds. There is
no intervening deadline check. For larger records, alternate bounded fills
and drains using the pipe's usable capacity. Send the header once with the
full body length. Empty hits need only a header.

### Partial transfers and failure

- Check every completion against the requested byte count. Advance offsets
  only by bytes transferred. A [short splice](https://github.com/torvalds/linux/blob/v7.1/io_uring/splice.c#L111-L140)
  breaks an ordinary [link](https://man7.org/linux/man-pages/man2/io_uring_enter.2.html).
  Use [`MSG_WAITALL`](https://man7.org/linux/man-pages/man3/io_uring_prep_send.3.html)
  so a short linked header send also breaks the chain. Account for canceled
  successors before retrying any unsent part.
- Before any bytes can reach the stream, the server may suppress a reply.
  Once a frame begins, finish it or close the connection. Do not turn an I/O
  error or premature file EOF into a miss.
- A timeout or cancellation request does not release kernel-owned state.
  Keep submission identities, headers, descriptors and pipe ownership valid
  until their operations finish. Drain residual bytes or discard the pipe
  before reassigning it. Ignore stale completions for scheduling purposes
  while accounting for their original resources.

## 5. First milestone acceptance tests

Deliver the Rust builder, userspace server and client with reproducible build,
fixture, run and test commands. Record the configuration. Use a fake monotonic
clock and a recorder of submitted operations for portable scheduling tests.
Report these separately from tests requiring a live ring.

| Test | Required observation |
| --- | --- |
| Portable clock and admission | A full queue, an infeasible arrival, expiry in the queue and the 2 ms example each produce zero file submissions. A feasible control reaches dispatch. |
| Portable framing | Split and combine frames at arbitrary byte boundaries. An empty hit, miss, rejection and timeout remain distinguishable. A late reply cannot satisfy a newer GET. |
| Real file and TCP | An ordinary user receives precisely the indexed bytes at a nonzero offset, with neither neighboring record included. Exercise the full linked chain and a record larger than the pipe. Verify an absent key returns a miss. |
| Same-stream pipelining | Hold the first read incomplete. With capacity for two reads, receive and verify the second response on the same connection before releasing the first. Then verify the first frame. |
| Faults and reuse | Inject short splices, a partial header, disconnects and late completions. Observe complete frames or a closed stream. Reuse the pipe for different data and verify no old bytes escape. |
| Bounded resources | Stall a client while a second makes progress. No configured limit is exceeded. After all operations drain, outstanding counts and pool availability return to their starting values. |

## 6. Experiments after the baseline

Change one factor at a time. Apply the same correctness tests to each variant.

### Bounded client pacing

For scheduled GETs, count a live slot per request whose transmission has
started and whose reply or timeout is still pending. Apply both per-stream
and shared client limits. A reply, rejection or timeout releases the live
slot exactly once. Retain timed-out IDs for validation of late replies.
The server maintains its own independent admission and resource limits.

Keep a bounded FIFO of unsent attempts per stream. When the FIFO is full,
decline new work locally. After processing available replies, issue a group
of ordinary GET frames up to the available slots and the write limit.
An optional collection interval ends when a group fills or the oldest
request reaches the interval or half its budget, whichever comes first.
Ordinary refills use available slots immediately. Expire unsent work
against its original start and shorten each transmitted budget separately.
After a short write, finish the single partially written frame before
starting another. Reconsider every untouched frame at its next send.

Compare failed starts, queue residence, timely throughput, client writes
and recovery with and without collection. See the
[protocol](scripts/BATCHING-PLAN.md) and [measured results](BATCHING.md).

### Adaptive client batching

For the opt-in client experiment, adjust the live limit and target group
size from observed traffic on each generator. Enforce the same hard
per-stream, aggregate and FIFO limits. A decrease prevents new starts above
the new limit while previously issued work drains. Under load a stream can
wait briefly for a complete group to fit. Reaching the timer, detecting
a sparse stream or ending the schedule makes a partial group eligible.
All sends still require capacity and their original deadlines.

Record decisions independently of the server trace. Compare the same
workload with the client limits fixed and with server feedback disabled.
Report the share of individual seconds meeting the throughput target,
timely p99, losses and recovery alongside the per-run medians. See the
[protocol](scripts/ADAPTIVE-CLIENT-PLAN.md) and [results](ADAPTIVE-CLIENT.md).

### Server batching

Compare one FIFO entry per GET with one entry for up to 16 complete,
admitted requests from the same receive on the same connection. Never
delay dispatch to collect more frames. Enforce queue, per-connection and
shared limits in GETs. Keep each original budget, ID, lookup, response
and client outcome distinct. Retain the unprocessed suffix at the head
when read capacity runs out.

Vary the scope of policy timestamps independently of the number of
submission queue publications. A bounded dispatch slice may share a
fresh dispatch sample and a second sample after lookup and reservation.
Recheck each member's deadline. Take new samples after any wait. Track
exposure to stale samples separately from the throughput experiment.

Submit eligible reads together without linking the keys. Allow ready
members to finish immediately. Keep the original partial-frame and
disconnect guarantees. Compare FIFO entries, GET counts, clock reads,
SQ publications, kernel entries, per-job completions and grouped writes
against the [plan](scripts/SERVER-BATCH-PLAN.md). See the
[implementation and results](SERVER-BATCH.md).

### Other experiments

| Question | Comparison |
| --- | --- |
| Does prioritizing urgent work help? | Compare one FIFO with two bounded FIFOs for short and long budgets. Hold total capacity fixed. Record the cutoff, service ratio and starvation protection. |
| Does withholding slow replies help? | Compare normal delivery with suppressing slow, still-useful short-class responses before output. Count deliberate suppression separately from expiration. |
| Can clients avoid synchronized bursts? | Compare fixed windows with concurrency leases. Each lease caps a client's outstanding requests for a fixed time. Vary grants at renewal and stagger renewals. Keep server limits independent. |
| Does executor placement matter? | Compare userspace and eBPF on the same eligible host and kernel with identical scheduling policy and transfer method. |
| When is splice worthwhile? | Compare splice with a registered-buffer read followed by a send, holding the executor and workload fixed. |

### Optional eBPF feasibility check

Probe this independently of baseline development. Use
[Linux 7.1](https://github.com/torvalds/linux/blob/v7.1/io_uring/bpf-ops.c)
as the reference implementation. Check the target kernel and loader for
`io_uring_bpf_ops.loop_step`,
`bpf_io_uring_get_region` and `bpf_io_uring_submit_sqes`. Record the kernel
version, loader, [BPF loading privileges](https://github.com/torvalds/linux/blob/v7.1/kernel/bpf/syscall.c#L2634-L2779)
and any verifier or attachment error. A successful userspace test establishes
only that the baseline can run.

Before porting scheduling or lookup logic, attach a sleepable `struct_ops`
callback to a ring with [`IORING_SETUP_SINGLE_ISSUER` and `IORING_SETUP_DEFER_TASKRUN`](https://man7.org/linux/man-pages/man2/io_uring_setup.2.html).
Submit one `IORING_OP_NOP` and observe its successful completion. If this fails,
report the eBPF comparison as unavailable and continue userspace work.

Each callback step processes a bounded number of completions and submissions,
retains request state across steps and indicates when to run again. Keep
startup, file and socket setup, and management in userspace.

## 7. Measurement and reporting

Run two load models separately. In a fixed-rate run, schedule arrivals
independently of replies. Start each deadline at the scheduled arrival and
record generator delays and unsent expirations. In a window-limited run,
start a GET when a slot is available. A reply or client timeout frees a slot.
Silence holds that slot until timeout. Include a synchronized burst from many
clients.

For each model, warm up, sweep through capacity, hold overload, then return
to the initial load and measure recovery. Exercise cache-resident, mixed and
storage-heavy datasets. Vary record size, key popularity and deadline class.
For paired runs, reuse the fixture, request seed, hit ratio, deadlines, load
schedule and resource limits. Record hardware, kernel, filesystem, network,
build, run durations and repetitions alongside the results.

Group logical GETs by their start interval. Follow each through its original
deadline so the last interval includes timeouts. Count a logical GET at most
once across retries. Track attempts separately.

- **Goodput.** Compute `(correct on-time hits + correct on-time misses) / seconds`.
  Report hits and misses separately. Count only the record bodies of those
  hits toward useful bytes per second.
- **Demand and loss.** Report offered, sent and admitted rates, explicit
  rejections, server-side silent drops by reason, late replies and client
  timeout rate. Keep server decisions separate from client observations.
- **Latency.** Report client end-to-end p50, p99 and p99.9 for correct on-time
  results, plus queue residence and variation across intervals. Show timeouts
  beside the percentiles. Break down results by deadline class.
- **Capacity and recovery.** Measure CPU, storage and network utilization and
  resource high-water marks. Time how long goodput, tail latency and backlog
  take to return to their pre-overload ranges after load falls. Define the
  ranges and observation window before comparing variants.

Plot offered GETs per second against on-time goodput. Align tail latency and
timeout rate at the same load points. Include a time series across overload
and recovery so the reader can distinguish steady service from a growing queue.
