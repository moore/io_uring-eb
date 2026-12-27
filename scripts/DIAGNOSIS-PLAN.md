# Explaining the throughput gap

The existing system comparison measures complete servers. To locate the
gap, change the data transfer inside the same reactor, keeping the Rust
hash index, wire format, client, deadlines, admission and output ordering.
Keep the original splice path as the default. Use these controls to test
specific predictions before recommending a change.

1. **Worker scheduling.** Look for worker CPU in the original implementation.
   Run file-to-pipe and header-plus-pipe-to-socket directly, one stage
   at a time and together. Keep pipe ownership and the header send.
   As a cross-check, force the worker path on ordinary buffered operations
   individually and together. Compare CPU per completed GET and scheduling
   counters in addition to timely throughput.
2. **Pipe and header costs.** Read into a reusable buffer with io_uring.
   Compare two linked socket sends with one contiguous send. Hold the
   amount of data and response format constant. Also compare synchronous
   pread with one send and with writev. Direct controls deliver completions
   on the following reactor pass so they use the same staged lifecycle.
3. **File access.** Compare pread plus writev with writev from an immutable
   memory image. Keep the index and network code unchanged. Repeat the
   original cold-start schedule to check the cost of blocking the reactor.
4. **Policy and concurrency.** Measure queue wait and service time, a
   header-only workload, one outstanding GET per stream including the linked
   path, and the original 60k/s and 100k/s offered rates without a client cap.
   Compare several value sizes and include stock Redis and the LMDB adapter.

Use the same CPU allocation as the matched comparison, one server CPU, eight
loopback streams and four fixed-rate client workers on distinct physical
cores. The main workload is resident 4 KiB values, 5% misses, a 2 ms deadline,
300k scheduled starts/s and four live GETs per connection. Count skipped
starts as failures and verify every returned frame. Take five repetitions
for the main matrix and at least three for controls, rotating order and
pairing seeds. Use a warmup followed by a sustained measurement. Report the
median and range of per-run correct on-time GETs/s. Measure CPU over the
entire process run including warmup, with the same load throughout for the
hot comparison. Keep CPU and throughput denominators explicit. Log client lag,
unsent starts and page residency. Compare with the previous release binary
to check for instrumentation effects.

Use the previous storage schedule for 512 MiB of logical data with private
file eviction and no global cache flush. Average the two 60k/s steps within
each trial. Treat results as measurements of this machine and workload.

## Follow-up on socket output

In the core matrix even a writev from RAM left a substantial shortfall.
The header-only pilot also showed a gap. Compare three ways of scheduling
complete responses on the same stream with the same underlying buffered
read. Rotate after one write, drain already-ready jobs with consecutive
writes, or collect already-ready whole frames into one writev. Never delay
an answer to assemble a batch. Cross these with ring and pread input.
Use five repetitions and repeat the reference servers. Count socket reads,
output operations, frames grouped and loopback packets. Check the cost
of FIONREAD by omitting this check only when the pipe is an unused token.

Use a separate three-repetition profiling suite. Measure wall time inside
poll, receiving TCP data, issuing fills, issuing writes, pipe probes and ring
submission. These timers include scheduling delays and exclude asynchronous
work performed later. Use the uninstrumented runs for throughput.

## Follow-up on the cost of reading time

Detailed timing itself reduced the buffered throughput from roughly 60k/s
to 35k/s. The host reports HPET as its clock source. Test this observation
in both directions. Add zero, two, four or six unused Instant reads to an
otherwise identical memory-only poll server. Remove just the service-start
and completion timestamps from the prototype while keeping its deadline
checks. As a separate diagnostic, reuse a clock sample until the next poll.
This last option can make stale decisions and is not a safe substitute for
the precise policy. Use five repetitions and measure CPU per completed GET.

Compare the same immutable in-memory hash lookup and blocking writev across
poll, deferred poll output and one thread per connection, with and without
batching. These simple transport probes omit admission and server deadlines.
Finally vary the live request cap between 1, 2 and 4 without changing the
generator CPU count or scheduled rate. Use three repetitions for these checks.

## Validation of the combined changes

Measure the cost of a monotonic timestamp in a standalone loop with one,
two, three or five concurrent readers. Subtract an empty loop within each
thread. Take the median across threads and then across seven runs. In a
separate short run count clock system calls under strace. Discard its timings.

Take the most promising configuration that still checks each deadline
against fresh time. Use buffered ring reads, immediate writev for ready
frames, omit the unused pipe check and omit only the two statistics
timestamps. Test it against the original and the reference databases at
300k/s with a live limit of one or four per stream. Include Redis INFO
read and write counters where available. Check the uncapped 20k/60k/100k
steps and the file-backed 512 MiB schedule from cold and resident starts.
Compare at least three repetitions on each load. Keep the client's 2 ms
deadline independent of server timekeeping in every variant.

As a separate attribution check, count time-related system calls in fresh
server processes with strace. Exclude fixture import and startup. Repeat
with one and four outstanding requests per stream and a generous timeout
to accommodate tracing. Compare counts per completed GET only. Tracing can
change scheduling, so never include these runs in throughput summaries.

## Prediction on a different server

Test the clock explanation by introducing two, four or six unused
`Instant::now()` calls into the LMDB adapter, leaving its database and all
storage and networking operations unchanged. The original ~9.6 µs of CPU
per reply plus six times the measured ~1.41 µs predicts about 18 µs per
reply, or **55k GETs/s** on a saturated CPU. Compare against the unmodified
adapter within the same build. Also test the original prototype, combined
changes and Redis. Use five repetitions, seeds 142–146, one second of warmup
then three measured seconds at 300k/s with four live GETs per stream.
Make every scheduled GET a hit to eliminate differences in which prospective
misses the client skips under pressure.
