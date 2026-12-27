# Database comparison plan

The primary question is how many correct 4 KiB GETs reach a client before a
2 ms deadline. Compare a fresh run of the userspace server at four total
queued or active requests per connection with two reference systems.

- Stock Redis, in memory with persistence disabled. Load the exact fixture
  via SET before timing. Use individual pipelined binary GETs on eight
  persistent TCP streams. Each stream has an ordered queue of sent IDs.
  Timeouts release client slots but leave the response order intact.
- LMDB via an experimental TCP adapter. Import the same byte ranges into
  LMDB before timing. The adapter has one blocking read transaction per
  stream, uses the prototype's framing and sends header and mapped value
  with vectored writes. It returns all replies, as Redis does.

The prototype can shed work and complete out of order. Redis receives no
deadline field. The LMDB adapter ignores the duration. Compare the complete
systems as offered to the same client. Separate server-side policy from the
common client deadline in the interpretation.

## Controls

Use one server CPU, eight loopback connections, the same release client,
eight-byte big-endian keys, 4,096 values of 4,096 bytes for resident tests,
and a miss every 20 requests. Repeat three times with seeds 42, 43 and 44.
Rotate the engine order across repetitions. Recreate processes for every
case. Count and verify late replies, excluding them from goodput. Drain
all replies from conventional databases and reconcile server counts. Collect
100 ms start cohorts and full phases. Report medians across repetitions
with ranges, timeouts and generator delay. Check unsent starts at each load.

1. **Replay.** Use the original rate, window and one-outstanding-request
   schedules in [the initial plan](PLAN.md), with one client CPU. The
   prototype uses independent reads except in the single-request chain test.
   For the sweep, use the first 100k/s phase for the rate comparison. For
   single-request chains average the last two seconds per trial.
2. **Independent bursts.** Use four client workers on four separate CPUs to
   give the generator headroom beyond 100k/s. Partition scheduled IDs and
   streams round-robin without changing key choice or deadline. Combine raw
   observations before computing percentiles. After 1 s warmup and 1 s
   baseline at 20k/s, offer one 1 s burst at 100k, 160k, 200k, 240k or
   300k/s. Return to 20k/s for 2 s. Restart for every burst rate. Treat cases
   with unsent starts or substantial client lag as end-to-end system results.
   Count recovery from the step down through the second consecutive 100 ms
   bin with at least 95% of baseline goodput and p99 at most twice baseline
   or 250 µs, whichever is greater. This uses client data only.
3. **File-backed reads.** Compare the two file-backed systems with 131,072
   records (512 MiB logical payload). Apply the original storage schedule.
   Start with 0%, 50% or 100% of each data file resident. Compare the mean
   of the two 60k/s phases per repetition. Inspect residency and partition
   read bytes. File layouts differ, and starting residency is not a hit rate.
   Include the 15k/s step to distinguish underload from saturation.

The primary replay and independent burst runs have different client CPU
budgets. Compare engines within each panel. Windowed tests vary the actual
offered rate because slot release depends on replies and timeouts.

## Follow-up control · bound the database pipelines

The first repetition showed a backlog of late replies for Redis under high
burst loads and for LMDB on cold data. Test the effect of a simple client
policy before attributing these differences to storage or transfer design.
Repeat the 100k, 200k and 300k bursts and all three file-backed conditions.
Keep the schedule unchanged. Pair each ordinary database run with another
that allows at most four unanswered GETs per connection. Hold each slot
until the reply arrives, even on timeout. Count attempts skipped at the
limit as `limited`, separately from timeouts and generator failures. Keep
all scheduled starts in the denominator. Include the prototype with its
original server-side limit in each comparison. Its silent drops preclude
holding a client slot until a guaranteed response.

Run three repetitions, rotate order, and report each pair's timely GETs/s
and share of skipped starts. Use the same recovery and phase definitions.
This is an exploratory control motivated by the first results.

## Matched client policy

The first control repetition showed that preventing a backlog can change
the ranking. Test all three servers again with the same limit of four
unexpired GETs per connection. A reply **or** expiration releases the slot,
which allows the prototype's silent drops. Reuse the control schedules
and three seeds. Record the peak live requests per stream and all skipped
starts. This isolates a common client policy from the stronger cap on
unanswered database requests, where even expired GETs hold slots.
