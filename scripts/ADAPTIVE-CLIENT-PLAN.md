# Client and server feedback experiment

Can a single client configuration reach 175,000 verified on-time GETs/s at
200,000 offered, keep timely p99 at or below 400 µs at 60,000 offered, and
recover from a 300,000/s burst within a second? Do the two controllers
interfere with one another?

## Comparisons

Keep the [batching workload](BATCHING-PLAN.md) and its original logical
deadlines. Eight persistent loopback streams on four generator CPUs send
independent ordinary GETs to a fresh one-CPU server per trial. Each request
has its own ID, key and original timestamp. The 16 MiB fixture is resident.
Values are 4 KiB and every twentieth scheduled key is absent. The client
checks every returned frame, including late replies. Skips, unsent
requests, timeouts, silent drops and explicit refusals earn zero.

| Policy | Live ceiling per stream / shared | FIFO per stream | Max GETs per write | Send rule |
| --- | ---: | ---: | ---: | --- |
| refill | 8 / 64 | 8 | 8 | Send immediately, group when slots reopen |
| wide | 32 / 256 | 16 | 16 | Collect when free, refill immediately on partial capacity |
| full | 32 / 256 | 16 | 16 | Same full-group and idle flushes as auto, fixed limits |
| auto | 32 / 256 | 16 | 16 | Vary the live limit and group size using observed traffic |
| collect4 | 8 / 64 | 8 | 4 | Earlier timer control, only in the 500 µs test |

The three 32-slot policies use a maximum collection time of 1,000 µs.
The four-request control uses 250 µs. The oldest scheduled GET limits
intentional collection to half its original deadline in all cases. Reaching
the timer makes the queue eligible for a write. Sending still requires
free slots. The queue is FIFO, with new arrivals skipped when full.

The io_uring server uses buffered reads, grouped direct output, one arrival
timestamp per receive, fresh deadline checks, 16 requests per connection
and at most 128 queued plus active. No fair sharing or pipe probe.
**Feedback** starts at 32, targeting 700 µs of mean queued plus active time
at 2 ms, or 175 µs at 500 µs, with a nominal 4 ms control period.
**Fixed** holds 128 slots with the sampler disabled. Both enforce
deadlines. Comparing full with auto isolates changes in the client limits.
Comparing wide with full isolates the dispatch rules. Crossing these with
the two server modes tests the interaction.

## Client algorithm

- Each generator starts with eight live slots per stream and sends
  individually. Every 20 ms of actual elapsed time it reads counts of starts,
  timely hits and misses, transmitted GETs, request writes and summed FIFO
  wait for transmitted GETs. Each generator controls its own streams.
  The atomic aggregate limit is shared. No generator reads future rates,
  phase numbers or server feedback.
- Start batching at 10,000 observed arrivals/s per stream. Return to
  immediate sends below 8,500/s. Select the largest power of two fitting
  one arrival plus those expected over a horizon bounded by 700 µs, the
  configured timer and half the deadline. Apply the configured ceilings.
- Allow one group plus the estimated number of timely completions per
  stream over that horizon, rounding up to four slots with an eight-slot
  floor. If actual writes averaged below 75% of the previous group size
  and mean FIFO wait per transmission exceeded half the horizon, add half
  a group of headroom. Clip to the hard maximum. If timely completions
  fall below one quarter of sends, instead halve the old limit, rounding
  up. These are event counts within a window, so completions can correspond
  to earlier arrivals. Contraction never cancels work or releases slots.
- The full and auto clients wait for both a group and room on that stream,
  subject to the timer, stalls, and available shared credits. A gap of
  at least 1/8,500 s on a stream flushes pending work and allows the next
  sparse arrival to send immediately. This bypasses the update interval.
  End-of-run drain also flushes partial groups. Only expiry or one complete
  reply releases each live GET. Timed-out IDs remain available for checking.
- The optional client trace holds at most 2,048 intervals per generator.
  Every reported trace must fit. A final interval incorporates the drain
  and has no further update. Recorded live peaks count slots at the start
  of each write, including the requests started by that write.

## Measurements

Use five paired repetitions with independent seed ranges between suites.
Rotate and reverse the order of policy and server combinations. Fixed and
feedback server runs share the same logical schedule within each pair.
Medians compare equivalent runs. Also report ranges and second-by-second
results to distinguish an average from a sustained minimum.

- **sustained** crosses the four main policies with both server modes
  for eleven seconds at 200k/s. Exclude one second of warmup. Report
  both ten-second averages and how many of the 50 measured seconds reach
  175k/s per combination.
- **steady** uses the feedback server at 20k, 60k, 100k, 150k, 200k
  and 300k/s, then 100k/s with a 500 µs deadline. Exclude the first
  500 ms of each two-second trial. Compare the short deadline with the
  earlier target of 95k/s.
- **changes** crosses the same four policies with both server modes on
  a continuous schedule of 20, 60, 60, 100, 150, 200, 300, 300, 60, 60,
  20 and 20 thousand/s in 500 ms steps. Measure the first 500 ms back at
  60k and the next 500 ms separately. Also repeat the earlier 20, 20, 300,
  300, 20, 20 schedule with server feedback. Confirm recovery at the end
  of two consecutive 100 ms bins reaching 95% of the last pre-burst
  baseline at the same rate, with timely p99 at most twice that baseline
  or 250 µs, whichever is higher. Check only the first second back.
- **holdout** uses fresh seeds on the feedback server and the same client
  binary and settings. Repeat the 200k test for 30 measured seconds per
  run and the 60k test for ten measured seconds per run, both with a
  one-second warmup. Include refill as the reference for light load.

## Follow-up on concurrency

The first sustained results showed similar rates for the adaptive and
fixed full-group clients. To distinguish the effects of more live slots
and larger writes, run a separate **limits** comparison on fresh seeds
after the four suites above. Keep the executable and server feedback
settings unchanged. Offer 200k/s with a 2 ms budget, warm up for one
second and measure five seconds per run. Rotate all eight policies over
five repetitions.

- Cross 16, 24 and 32 live slots with groups of 8 and 16. Add an 8-live,
  8-per-group control and the original adaptive client. Each fixed client
  uses the full-group rule, 16 waiting per stream, a 256-slot shared cap
  and a 1,000 µs collection ceiling. The per-stream caps can bind sooner
  than the shared cap.
- Compare groups of 16 with groups of 8 at each common live limit, then
  compare live limits with a common group size. Subtract the group-size
  effect at 16 live from the one at 32 live within each repetition.
  Report actual GETs per write, skips, timeouts and timely latency
  alongside on-time throughput. Keep these exploratory results separate
  from the longer confirmation runs.

## Follow-up on the adaptive ceiling

The first fixed-limit pairs at 200k/s filled groups of 16 with only 16
live slots. This raises a practical question. Can the adaptive client
preserve throughput while skipping excess starts earlier and reducing
timeouts? Run **ceiling** on new seeds with only the per-stream hard
limit changed from 32 to 16. Both variants can form 16-request groups
and both use server feedback. Keep the shared limit at 256. The eight
smaller per-stream limits bound the total to 128 by construction.

Use five paired repetitions of the 30-second high-load and ten-second
light-load checks, with one second of warmup, then the same continuous
ramp. Compare on-time throughput, individual seconds above target,
client skips, timeouts, p99 and recovery, including any cost of moving
the backlog to the client. These trials test a setting selected from
the earlier comparisons. Report them separately.

## Server control at the selected ceiling

The **ceiling** test found that all ten seconds below 175k/s with 16
live slots coincided with server adjustments. The earlier fixed-server
test used a 32-slot ceiling. In **server**, repeat five pairs on fresh
seeds with `--adaptive-client --max-live 16` at 200k/s and 2 ms. Change
only the server mode. Use one warmup second and 30 measured seconds.
Compare the paired rate shifts, p99, skips, timeouts, below-target
seconds and the worst second. This tests the entire feedback mode,
including its sampler CPU cost and any admission changes.

## Reproduce

From the repository root, use an ordinary Linux account allowing io_uring
and loopback. Choose five available physical cores. The default CPU set
is 4, 8, 10, 12, 14 in server-first order. The runner starts private
servers and requires fresh output paths. Repeat an interrupted command
with `--resume` to validate the stored prefix before continuing.

```sh
cargo build --release --locked --features lmdb
python3 scripts/adaptive_client.py --suite smoke --repeats 1 --out target/client-check
for pair in sustained:2001 steady:2101 changes:2201 holdout:2301 limits:2401 ceiling:2501 server:2601
do
  suite=${pair%:*}
  python3 scripts/adaptive_client.py --suite "$suite" --seed "${pair#*:}" \
    --repeats 5 --out "target/client-results/$suite"
done
python3 scripts/adaptive_report.py target/client-results/*/
python3 scripts/adaptive_view.py target/client-results
```
