# Feedback admission experiment

Can a background estimate of time spent waiting **and** active keep useful
GETs high without measuring each service time? Earlier tests of the splice
server showed nearly the same mean queue wait at four and eight requests per
stream, even as mean service time doubled. This experiment controls total
unfinished GETs. The client remains the authority on the original deadline.

## Before measuring

- Use the release build, one server CPU shared with the sampler and any
  io_uring workers, and four fixed-rate generators on separate physical
  cores. Use eight persistent loopback streams, 4 KiB values and every
  twentieth scheduled key absent. Rotate and reverse the order within
  repetitions. Restart the server for every run and pair seeds across modes.
- Compare staged splices and buffered io_uring reads with immediate grouped
  writes. Hold admission, dispatch, pre-read and pre-output checks against
  fresh time for the main comparison. Use `--clock policy` to omit the two
  optional service timestamps in both fixed and adaptive trials.
- For the original 2 ms deadline, try **700 µs** of mean server residence.
  This leaves room for variation, transmission and client processing. The
  initial cap is 32 across eight streams. Allow up to 128 with a hard limit
  of 16 per stream. Use a nominal 4 ms window with eight occupancy samples.
  Estimate mean residence as time-integrated unfinished GETs divided by
  departures. Use the elapsed time actually observed. No per-GET wait for
  the helper. Keep the ceiling in force if the sampler is delayed.
- Compare original per-stream limits 4 and 16, fixed global caps 32, 64 and
  128 and the adaptive cap. Include a four-slot control with early shedding
  and rotating first access. Global caps enable these same two changes.
  Keep explicit overload replies separate from silent capacity drops.
- Compare the ordinary clock policy with sharing arrival time within one
  receive and using the last sampler tick for arrival only. These variants
  still read fresh time before dispatch, file reads and output. A stale tick
  can shorten the effective budget. Check susceptibility at 500 µs.
- The pilot showed the cap could fall on splices and grow on buffered I/O.
  Use fresh trials for every reported comparison.

## Workloads and reporting

- Primary sweep, five repetitions. Use 500 ms each at 20k (warmup), 20k,
  60k, 100k, 150k, 150k, 20k and 20k GETs/s. Average the two peak intervals
  within a trial. No client cap. Require two consecutive 100 ms bins after
  overload at 95% of pre-burst timely throughput and p99 at most twice the
  pre-burst p99 or 250 µs, whichever is greater, to confirm recovery.
- Calibration, three repetitions. Sustain 100k/s on splice and 150k/s on
  buffered I/O for four 500 ms intervals. Compare the estimate with actual
  completed residence in precise mode. Vary the starting cap, latency
  target, arrival timing and update interval. Report actual wall and CPU
  costs including the controller.
- Short deadline and cold-start checks, three repetitions. Use a 175 µs
  target with a 500 µs client budget. Use 512 MiB of 4 KiB values initially
  cold or fully resident with a 2 ms client budget. Average the two 60k/s
  steps within each storage trial. Evict only private files.
- Repeat at 300k/s with and without four live GETs per stream. This tests
  whether limiting the server still helps a client doing its own shedding.
- Use the median and range of per-run verified correct, on-time GETs/s.
  Every late, rejected, unanswered, unsent or skipped GET earns zero.
  Report losses and p99 of timely replies alongside throughput. Track the
  weakest stream, per-mode CPU and interval history. Never include traced
  system calls in the throughput measurements. Keep server process counters
  (entire run including warmup and drain) separate from client start cohorts.

## Additional checks after the first sweep

The initial timing and sweep results were collected with a controller that
could contract to a single slot while one GET stalled. A gated-read test
reproduced the issue. Correct it by reserving room during a stall for a
different stream, within the hard ceiling. Retest with the corrected build.

The initial sweep also showed high p99 on splices when one stream could
claim many GETs. Try dividing the global limit among active streams.
Compare against the same clock policy with no such sharing. Include fixed
limits with the same arrival timing as the candidate, so the effect of the
clock change can be distinguished from feedback. Validate the estimate
under light demand as well as saturation. Use new paired seeds 142–144 for
these checks. Keep the default server behavior unchanged.

## Matched database check

Use the existing diagnosis runner for a separate, paired comparison after
adding feedback. Repeat five times with seeds 242–246. All prototype
variants use a per-connection safety ceiling of 16. Compare fresh arrivals,
shared arrivals, a fixed 96-GET control, and stream sharing on buffered I/O.
Include the splice policy, Redis and the LMDB TCP adapter. Run the same
2 ms sweep and a steady 300k/s with four live requests allowed per stream
by the client. Keep the same data, deadlines, CPUs, warmup and averaging.
Use normal delivery without a control trace. The client drains and checks
late Redis and LMDB replies too. Report the skip and timeout rates beside
timely throughput. An unbounded client can leave a reliable server doing a
large amount of expired work, which is distinct from its service capacity.

## Sampler placement check

The light-load validation showed a low estimate on the buffered path
without corresponding client losses. Test for a scheduling effect. Use
the same binary and three new paired seeds 342–344. Pin the controller to
the server CPU or one extra physical core (CPU 6 here) during the first
100 ms of warmup. Confirm each thread's affinity. Leave the reactor on
CPU 4 and the client unchanged. Compare full service timing with the
estimate at 20k/s, at 40k/s splice or 60k/s buffered and under saturation
at 100k/s splice or 150k/s buffered. Also repeat the last case with one
arrival timestamp per read. Check whether the extra core changes timely
throughput and whether any low-load measurement bias affects admission.
Keep this diagnostic outside the one-CPU comparisons.
