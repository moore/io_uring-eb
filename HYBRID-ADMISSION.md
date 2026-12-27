# Predicting whether a GET will finish in time

[Run this mode](README.md#try-predictive-admission) ·
[Measurement plan](scripts/HYBRID-ADMISSION-PLAN.md) ·
[Measurements](results/README.md#hybrid-admission)

**Make the last deadline decision before enqueue.** The server can do
work that expires in the FIFO, during a read or behind a slow socket.
It never cancels an admitted GET for age. The client still measures
from the scheduled start and verifies the entire reply. A late hit,
a late miss and an early refusal all earn zero useful completions.

## Two separate decisions

1. **How many GETs can we afford?** A helper adjusts the limit on
   queued plus active GETs every 100 ms. It compares the estimated
   mean time from admission to retirement with a target. At the limit
   we decline new work. Existing work drains. The [capacity rule](COUNTER-ADMISSION.md#estimating-mean-time-from-the-counters)
   also applies to clients with generous budgets.
2. **Can this particular GET afford the expected time?** With
   `--predict-budget` the server also compares the remaining duration
   transmitted by the client with the latest mean. It refuses budgets
   at or below that mean before enqueue. It never computes the age of
   the request. A missing forecast leaves only capacity and the
   zero-duration check. This test is independent of the clock mode.

For example, suppose the target is 700 µs and the forecast is 80 µs.
With room available, a GET with 60 µs left receives a refusal if an
output slot is available. A GET with 100 µs left enters the FIFO.
If it waits 120 µs there, the server can still read and send its
value. The [live tests](src/server/live/batching.rs) check this
behavior, including a forecast produced by a real retirement.

Retirement means releasing the server's GET slot after the final
write or cleanup. This includes FIFO wait, lookup, file I/O and time
blocked on the socket. It excludes client backlog, time already spent
in transit, parsing before admission and final delivery to the client.
The budget in a frame is what remained when the client built that
frame. A historical mean cannot predict the tail or the cost of the
next key. This is a throughput policy with hard resource limits.
Plain `serve` retains its original deadline checks.

## How the server chooses a measurement

With `--clock admission`, the reactor reads no clock. A helper uses
two occupancy observations and a count of departures to estimate mean
residence. When all the work starts and ends between observations, the
estimated mean can be zero.

With `--clock hybrid`, the same helper uses [these sampling rules](src/admission/probes.rs).

- On startup and after an idle interval, measure the next GETs. A
  drain means the entire admitted population has reached zero. An
  empty waiting FIFO with file reads still in flight does not count.
- With no cap pressure and at least one drain, keep sampling if the
  average number of exits per drain is at most the current limit.
  Choose a random position in each block of `ceil(exits / 32)`
  admissions, with a minimum block size of one. Start at most 64
  measurements per interval. Each takes two monotonic reads, one at
  admission and one at retirement. A measurement can straddle a tick.
- Stop selecting when the shared limit binds. Under sustained load,
  the helper falls back to the [occupancy estimate](COUNTER-ADMISSION.md#estimating-mean-time-from-the-counters).
  It keeps a completed sample in a quiet window even if only one GET
  was measured. In a busy window with a zero estimate and departures,
  it needs at least eight measurements to use the interrupted sample.
- If a busy interval still yields zero, reuse the preceding interval's
  fresh positive estimate once. Never carry a carried value. An interval
  without departures clears the forecast, including when every request
  was refused. A stall with outstanding work still invokes the cap's
  backoff rule.

The reactor stores sample counts and total microseconds together. Only
the helper divides to get the mean. It publishes the next cap and
forecast together. No extra worker owns a connection, a FIFO entry
or an I/O operation. [Follow a GET](TRANSACTIONS.md) for the remaining
resource and ordering rules.

### What the clocks cost

The [per-thread trace](results/hybrid-admission/revised-clock-check.json)
on this host uses `strace` and a receive-clock control to check that
monotonic reads are visible. At 500 scheduled GETs/s over 1.2 seconds,
hybrid sampled 325 of 600 admissions. The reactor made **651** time
calls, one origin and 650 sample reads. The helper made 12, one origin
and 11 ticks. The two background-only controls, with individual or
grouped reads, each made zero reactor time calls and 12 helper calls.
The receive-clock control made 23,294 reactor calls. Controls used
different traffic to exercise their clocks. Traced speeds are excluded.
The host uses `hpet`. A vDSO can hide time reads from a syscall tracer.

## Does direct measurement help under light load?

The initial [calibration](results/hybrid-admission/calibration/probe-summary.csv)
ran four repetitions at five rates. For diagnosis, `--residence-audit`
times **every** admitted GET and uses the same timestamps for the
selected subset. Each error below compares two estimates with the
actual mean of all retirements in that same audit interval. The last
column comes from separate hybrid runs without the audit.

| Offered GETs/s | Audited mean | Occupancy error | Initial hybrid error | Timed in normal runs |
| ---: | ---: | ---: | ---: | ---: |
| 200 | 27.13 µs | 27.13 µs | 0.46 µs | 98.57% |
| 1,000 | 19.43 µs | 19.43 µs | 0.71 µs | 24.65% |
| 20,000 | 15.51 µs | 14.94 µs | 1.68 µs | 1.53% |
| 60,000 | 17.13 µs | 5.30 µs | 0.75 µs | 0.52% |
| 100,000 | 100.93 µs | 70.03 µs | 20.99 µs | 0.24% |

Each run had 59 complete 100 ms windows within the six measured seconds.
The table shows medians of per-run means and mean absolute errors.
The two atomic reads for occupancy and cumulative audit times can
straddle a release. Across 1,400 calibration audit windows including
warmup, two counts differed by one GET. The reference divides by the
number of timed retirements in its own snapshot.
The audit itself costs two reads per GET and changes server load.
At 200 and 1,000/s every observed boundary was empty. The original
hybrid implementation enabled probes only after the first tick.

### Forecasting the next window

The first implementation discarded all samples if pressure rose.
At 100k/s it reported zero in 24 of 236 measured windows despite
departures. [Replay](results/hybrid-admission/calibration/forecast-replay.csv)
showed that rescuing interrupted samples and reusing a fresh observation
once could reduce the next-window error. A two-GET sample at 20k/s
averaged 117 µs in a window whose full mean was 19 µs. That led us to
the eight-sample minimum for interrupted windows. We chose this rule
after seeing calibration data, so the replay is exploratory.

### Fresh validation

We reran the revised controller on four new schedules per rate.
The [live audit](results/hybrid-admission/validation/probe-summary.csv)
measures the current window. The [forecast comparison](results/hybrid-admission/validation/forecast-replay.csv)
replays each candidate against the following window's measured mean.
It uses integer microseconds, just as the helper does.

| Offered/s | Reference mean | Same-window occupancy error | Same-window hybrid error | Next-window occupancy error | Next-window hybrid error |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 20k | 15.06 µs | 14.58 µs | 0.84 µs | 14.55 µs | 1.13 µs |
| 100k | 70.51 µs | 55.92 µs | 8.16 µs | 55.61 µs | 9.18 µs |

At 100k/s the revised rule cut zero forecasts from 24 to seven of
236 audited windows. The median error one window ahead fell from
12.72 to 9.18 µs, improving all four runs relative to the original
quiet-only rule. At 20k/s it fell from 1.44 to 1.13 µs. Two runs
improved, one tied and one got worse. This tests the rule on the
same sequence of observations. It cannot say what a different set of
admission decisions would have done to the load.

In the runs without audit, the reactor timed a median 1.52% of
admissions at 20k/s and 0.26% at 100k/s. Here a 2 ms budget was
usually generous enough that the forecast did not affect admission.
An accurate forecast and a useful rejection policy are separate
experimental questions.

## Throughput at 2 ms

These [medians](results/hybrid-admission/load/summary.csv) cover
eight repetitions, each with one warmup second and ten measured.
Each server ran on one core, including its helper. The same four
client generators issued an identical schedule over eight loopback
connections within each repetition. Values were hot 4 KiB records
with 5% scheduled misses. The target was 700 µs.

| Measurement | Budget comparison | Timely GETs/s at 300k | Timely GETs/s at 450k | Range at 450k |
| --- | --- | ---: | ---: | ---: |
| Background only | Off | 299,740 | 443,733 | 437,188–446,079 |
| Background only | On | 299,740 | 443,422 | 431,124–449,107 |
| Hybrid | Off | 299,524 | 432,348 | 412,147–447,021 |
| Hybrid | On | 299,555 | 443,981 | 411,118–445,976 |

The combined hybrid and budget test beat background-only capacity
control in [four of eight pairs](results/hybrid-admission/load/paired.csv)
at 450k/s. Its median paired change was +0.12%. With a generous
deadline the comparison rarely refused a GET. The [client outcomes](results/hybrid-admission/load/outcomes.csv)
show that local skips dominated losses. A higher median alone is
weak evidence for a speed improvement.

Without the budget check, hybrid timed [0.076% of admissions at 300k/s](results/hybrid-admission/load/probe-summary.csv)
and 0.018% at 450k/s. At 450k the median run started 74 of 99 measured
windows with probes disabled. Some runs still drained frequently enough
to keep making measurements. The next [retirement experiment](RETIREMENT.md)
uses those drains directly to decide when to update.

In a separate [pressure audit](results/hybrid-admission/pressure/probe-summary.csv)
we timed all admitted GETs while the selector stopped its normal
probes in all 472 complete measured windows. At 300k offered the
direct mean was 493.79 µs and the endpoint estimate was 489.28 µs.
At 450k the corresponding means were 482.32 and 476.48 µs. The
mean absolute error per window was 44–45 µs at the median across
runs. The audit itself reduced [timely throughput](results/hybrid-admission/pressure/summary.csv)
to 187k–189k/s. These estimates describe a slower, busier server.

### Comparing the three clocks

In the [one-second jump to 450k](RETIREMENT.md#what-happens-when-demand-jumps),
the hybrid delivered 356,510 timely answers and retirement feedback
delivered 429,880. Both began at 32 slots. Sparse timing improved
the hybrid's low-load estimate but the cap still moved only every
100 ms.

At [300k/s with a 500 µs deadline](results/retirement/tight/paired.csv),
adding the budget check to the hybrid won four of six pairs, a
median change of +0.86%.
At [100k/s with 125 µs](results/retirement/short/paired.csv) it won
three of six, a median change of −0.62%. Under 300k/s at that deadline
the adaptive client left very little time for the server. The
[follow-up](RETIREMENT.md#when-prediction-prevents-recovery)
separates client pacing from refusals while the server was empty.
