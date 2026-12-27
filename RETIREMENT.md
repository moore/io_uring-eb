# Updating admission on retirement

[Run the example](README.md#run-the-2-ms-example) ·
[Server and client settings](README.md#try-retirement-driven-admission) ·
[Protocol](scripts/RETIREMENT-PLAN.md) ·
[Data](results/README.md#retirement-driven-admission)

**Close the measurement interval when the last admitted GET retires
or at 10,000 retirements, whichever comes first.** This experiment
uses a local controller with no sampler thread. The server can still
finish expired work. It makes its last budget decision before enqueue.
The client measures time from the scheduled start, verifies the whole
reply and gives no credit for late answers.

The clearest gain was in a **one-second jump from 20k to 450k
GETs/s**. The retirement controller delivered **429,880 timely
answers** during the spike. A 100 ms helper delivered 340,170.
Under steady load at 450k with a 2 ms deadline, retirement feedback
delivered 442,012 timely answers/s and the hybrid with prediction
delivered 442,830/s. We found no consistent steady throughput lead.

For this workload start with `--preset retire` on both `serve` and
`bench`. The server uses `--clock retire --target-us 700` and leaves
budget prediction off. Add `--retire-midpoint` to `serve` when using
the estimate to tune a tighter limit. It improved mean accuracy
on fresh workloads. A slow last GET can still be a poor predictor
of the first GET after a drain. Plain `serve` keeps the original
per-request checks.

[Burst](#what-happens-when-demand-jumps) · [Load sweep](#how-often-do-we-actually-drain) ·
[Choosing a target](#choosing-a-starting-target) ·
[Short deadlines](#what-changes-with-a-short-deadline) ·
[Estimate accuracy](#how-close-is-the-estimated-residence-time) ·
[Grouped releases](#accounting-for-grouped-releases) ·
[Impact on admission](#does-the-correction-change-admission) ·
[Clock cost](#measured-clock-overhead)

## What counts as a retirement?

The server counts admitted GETs waiting in the FIFO, in a file read
or waiting for output. The last write or resource cleanup releases a
slot. A miss retires even though it needed no read. An abandoned GET
retires when its slot is released. A refusal never entered the
population. A batch of 16 GETs still has 16 retirements.

| Event | What the reactor does |
| --- | --- |
| No admitted GETs | No timer runs. The previous forecast is available on the next admission attempt. |
| First candidate with capacity and a positive budget | Read monotonic time. Age out a stale forecast. If accepted, start a new busy interval at this timestamp. |
| Further arrivals | Apply hard resource limits and, with `--predict-budget`, compare the wire duration with the latest mean. Never read the clock for an admission into a busy population. |
| Ordinary release | Add the pre-release population to a running sum. Count the retirement and reduce the population. |
| 10,000th retirement with work left | Read time once, update the mean and limit, and use that same reading to start the next interval. |
| Last release | Read time and update once, even when this is also retirement 10,000. Stop timing until the next busy interval. |

The clock read at drain cannot delay any other admitted GET. It can
still delay accepting work already waiting on a socket. Starting a new
interval also costs one read. A refused short budget at idle uses a
read to check whether the previous forecast has gone stale. Without
that rule, refusing all arrivals could prevent the very retirement
needed to refresh the forecast.

The current prediction rule forgets the last mean after an idle
gap of one target interval, capped at 100 ms. It measures the gap
from the last retirement. A refusal cannot extend it. Our first
version used 100 ms for every workload. Use `--idle-reset-us 100000`
with `--predict-budget` to reproduce that behavior. This setting
only affects the optional budget comparison.

## What can two clock readings tell us?

If 10,000 GETs retire in 50 ms, the mean spacing is **5 µs**. With
64 outstanding throughout the interval, a GET spends **320 µs** in
the server on average in steady state. The waiting FIFO alone would
miss work already in service. The [controller](src/admission/retire.rs)
estimates the mean using the population at releases.

```text
mean depth      = sum of queued + active GETs just before each release / releases
mean spacing    = busy elapsed time / releases
mean residence ≈ mean depth × mean spacing
```

For an isolated GET this measures admission through release directly.
Under concurrency it estimates time-weighted depth using observations
at departures. Consider four GETs admitted together and retired
together 100 µs later. The populations 4, 3, 2 and 1 average 2.5.
The estimate is 62.5 µs even though all four took 100 µs. We check
that case in a unit test and measure this bias in an independent audit.

With `--retire-midpoint` the server also sums the population at
the first release in each run of consecutive releases. An admission
or an interval boundary starts a new run. In this example the
second sum uses 4, 4, 4 and 4. The midpoint of the two estimates
is 81.25 µs. This changes how we estimate the mean, with the
same two clock reads and no changes to queue entries or I/O.

The controller uses the same [limit adjustment](COUNTER-ADMISSION.md#estimating-mean-time-from-the-counters)
as the 100 ms experiments. No progress means no new decisions. A
stuck connection can hold a slot until it drains or disconnects.
Hard caps and stream limits remain in force. A lower limit never
evicts existing work.

## What happens when demand jumps?

We stepped from 20k GETs/s to 450k for one second, then back to 20k.
All servers began at 32 slots and could grow to 128. With the same
2 ms client deadline, the same client settings and the same starting
cap, retirement feedback beat both helper modes in
[all six pairs](results/retirement/burst/paired.csv) with or without
the optional budget comparison. The median paired gain for retirement
alone over the plain helper was **27.9%**.

| Server | First 100 ms, rate/s | Second 100 ms, rate/s | Timely answers in 1 s | On time | Timely p99 |
| --- | ---: | ---: | ---: | ---: | ---: |
| 100 ms helper | 275,980 | 303,145 | 340,170 | 75.6% | 1,610 µs |
| Helper + predict | 275,835 | 310,430 | 353,619 | 78.6% | 1,168 µs |
| Hybrid | 282,335 | 326,010 | 356,510 | 79.2% | 1,222 µs |
| Hybrid + predict | 284,695 | 319,825 | 356,805 | 79.3% | 1,126 µs |
| Retirement | 369,950 | 435,595 | 429,880 | 95.5% | 819 µs |
| Retirement + predict | 375,665 | 439,900 | 437,217 | 97.2% | 777 µs |

The first two columns are rates calculated from [100 ms bins](results/retirement/burst/burst.csv).
The [whole spike](results/retirement/burst/summary.csv) counts timely
hits and misses. The p99 is the worse of the two half-second p99s
for timely completions. All columns are medians across repetitions.
On the return to low load, all six delivered 20k/s in the final
half-second. The forecast check in retirement mode declined just
one GET across [all six runs](results/retirement/burst/probes.csv).

Most of the difference came from [fewer client skips](results/retirement/burst/outcomes.csv).
Of 2.7 million scheduled starts during the spikes, the client skipped
575,866 against the plain helper and 109,442 against retirement
feedback. Sent requests without a reply fell from 67,438 to 4,756.
When the server releases the last GET, a change to the admission cap
can take effect before the next group arrives. The helper can grow
the cap only once per 100 ms. In an [earlier test](COUNTER-ADMISSION.md)
starting the helper at 128 also helped. This result depends on having
to ramp from a small initial cap.

### Choosing a starting target

We ran the [preset](README.md#run-the-2-ms-example) with two server
targets. Both clients allowed **2 ms** from the scheduled start. The
server started at 32 GETs and could admit up to 128. In this separate
check each phase lasted one second, with 20k starts before the spike,
450k during it and 20k after it. Each cell is a median across runs.
The p99 covers timely replies during the whole spike.

| CPU placement | Pairs | Server target | Timely during spike | Timely p99 | Spike timeouts |
| --- | ---: | ---: | ---: | ---: | ---: |
| Unpinned | 6 | 700 µs | 96.87% | 650 µs | 778 |
| Unpinned | 6 | 125 µs | 96.14% | 808 µs | 1,526 |
| Separate server and client cores | 8 | 700 µs | 93.82% | 801 µs | 774 |
| Separate server and client cores | 8 | 125 µs | 92.81% | 1,047 µs | 3,612 |

In [all 14 pairs](results/retirement/preset.csv) the 700 µs target
produced fewer timeouts during the spike and fewer capacity drops over
the run. The 125 µs target lowered estimated mean server time in 13 pairs.
The client could still skip work before sending. At 700 µs on separate
cores it skipped a median 27,065 starts during the spike.

Treat the throughput difference cautiously. The second run delivered
more timely replies in all six unpinned pairs, three wins per target.
With separate cores the second run won four of eight and 700 µs won
six of eight. Start with 700 µs for this workload and check the share
of **all offered GETs** that finish on time before lowering the target.
The [run order and settings](scripts/RETIREMENT-PLAN.md#preset-check)
let you repeat the comparison.

## How often do we actually drain?

We tested the individual FIFO on the same hot 4 KiB workload as the
[100 ms experiment](COUNTER-ADMISSION.md). Eight persistent loopback
connections each allowed 16 live GETs and 16 waiting on the client,
with up to 16 per write. All servers started at 32 total GETs, could
grow to 128 and targeted 700 µs of mean residence. Each repetition
rotated the order and used the same schedule for all four variants.

The table gives [median timely answers/s](results/retirement/load/summary.csv)
over four runs. We excluded one second of warmup and measured five
seconds at the first three rates and ten at the last two.
“Predict” adds a pre-enqueue comparison against the last mean.

| Offered/s | 100 ms helper | Hybrid + predict | Retirement | Retirement + predict |
| ---: | ---: | ---: | ---: | ---: |
| 20k | 19,986 | 20,000 | 19,995 | 20,000 |
| 60k | 60,000 | 60,000 | 60,000 | 60,000 |
| 100k | 99,927 | 99,969 | 99,908 | 99,958 |
| 300k | 299,404 | 299,470 | 299,908 | 299,829 |
| 450k | 431,231 | 442,830 | 442,012 | 442,451 |

At 450k the retirement controller beat the 100 ms helper in
[two of four pairs](results/retirement/load/paired.csv). Its median
paired change was +2.52%, with differences from −3,411 to +21,648
timely answers/s. It beat the hybrid with prediction once in four
pairs. The median of the worst one-second p99 for timely answers
was **770 µs** with retirement feedback, 1,031 µs with the helper
and 1,033 µs with the hybrid. The retirement budget check refused
[zero GETs at 450k](results/retirement/load/probes.csv). Differences
between the two retirement variants here cannot be attributed to
shedding short budgets.

These [whole-process medians](results/retirement/load/retirement-summary.csv)
include warmup and drain. Count intervals end with work still pending.
The CPU columns include the helper when present and use completed
replies as the denominator.

| Offered/s | GETs per update | GETs in count intervals | Clock reads per GET | Retirement CPU/reply | Helper mode CPU/reply |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 20k | 1.00 | 0% | 1.995 | 24.61 µs | 22.28 µs |
| 60k | 1.08 | 0% | 1.852 | 16.52 µs | 15.69 µs |
| 100k | 18.09 | 0% | 0.111 | 3.63 µs | 3.50 µs |
| 300k | 38.14 | 0% | 0.053 | 2.53 µs | 2.51 µs |
| 450k | 184.51 | 17.65% | 0.011 | 2.27 µs | 2.33 µs |

At 60k the server delivered [every scheduled GET](results/retirement/load/outcomes.csv)
in all four retirement runs. That leaves room for the extra timing
work, even though 60,000 × 16.52 µs is about 99% of a core. At
100k the adaptive client grouped 7.8 GETs per write compared to 1.0
at 60k, and the cost per reply fell sharply. At 450k, the server
still read the clock about **4,816 times/s** including starts.
A stream of new requests can arrive
just after the last retirement. An empty server need only be empty
for an instant.

## What changes with a short deadline?

We repeated the six-server comparison with eight live GETs and four
waiting per stream, at most four per write. Each case used six
rotations and a one-second warmup. The target mean remained 35% of
the client deadline, rounded to whole microseconds.

At [300k/s and 500 µs](results/retirement/tight/summary.csv),
retirement feedback delivered **297,305 timely answers/s** over ten
measured seconds, versus 292,135/s with the plain helper. It won
[five of six pairs](results/retirement/tight/paired.csv). About 98%
of retirements fell in full count intervals. The median [reactor
clock rate](results/retirement/tight/retirement.csv) was 34 reads/s.

Adding prediction delivered 298,101/s. Across the six whole runs,
the check declined just [161 incoming GETs](results/retirement/tight/probes.csv)
with positive budgets, 153 in a single run. The [paired differences](results/retirement/tight/budget-deltas.csv)
show a median of 20,446 **more** file reads with prediction enabled.
This workload says little about preventing wasted reads.

### When prediction prevents recovery

The [125 µs test](results/retirement/short/summary.csv) targeted a
44 µs mean and exposed two problems. First, with the original 100 ms
idle reset, a single slow last GET could leave **every** subsequent
budget below the forecast. At 100k offered GETs/s, one run recorded
[39,999 refusals while idle](results/retirement/short/retirement.csv)
across four resets. No admitted work was available to refresh the
forecast. Across six pairs, adding prediction to retirement feedback
lost [1,902 timely answers/s](results/retirement/short/paired.csv)
at the median and won once. Its [12,165 fewer file reads](results/retirement/short/budget-deltas.csv)
per run came with fewer useful answers.

Second, at 300k/s every server variant delivered a median of at most
2.5 timely replies/s. The [client](src/client/adaptive.rs) reduced
its allowance to a single live GET per stream. Queued starts waited
96–97 µs on the client, leaving very little of the 125 µs budget
for networking, file I/O and verification. Even without budget
prediction the retirement controller delivered just [two timely
answers across 10.8 million starts](results/retirement/short/outcomes.csv).
Reading fewer clocks on the server cannot recover time already
spent on the client.

### Retrying after one idle target

We changed the prediction rule to forget the forecast after one
target interval with no outstanding GETs. This needs no extra timer.
At 125 µs the next eligible arrival after 44 µs idle can restart
service. In a [new six-pair comparison](results/retirement/recovery/paired.csv),
we kept the earlier 100 ms setting as a control in the same binary.

- At 100k/s, the shorter reset reduced [idle refusals](results/retirement/recovery/retirement-summary.csv)
  from a median of 357 to four per run. Timely throughput split
  three wins each. The median paired difference was −0.04%.
- At 300k/s, idle refusals fell from 2,058,664 to 22,345. Both
  predictors still delivered [zero timely answers](results/retirement/recovery/outcomes.csv).
  File reads rose from [14,755 to 343,846](results/retirement/recovery/probe-summary.csv)
  per run. A shorter reset keeps service available after a slow
  drain. It can also send far more expired work to storage.

### Separating client behavior from admission

We ran the same 125 µs schedules with eight live slots, four waiting
slots and up to four GETs per write per connection throughout. The
[fixed client](results/retirement/fixed/summary.csv) changes both
concurrency and grouping. These are median verified, timely GETs/s
from six repetitions per row. The [adaptive client](results/retirement/recovery/summary.csv)
had the same ceilings and seeds.

| Client | Offered/s | Capacity only | Predict, 100 ms reset | Predict, 44 µs reset |
| --- | ---: | ---: | ---: | ---: |
| Adaptive | 100k | 97,783 | 99,233 | 98,281 |
| Fixed | 100k | 91,874 | 53,806 | 94,582 |
| Adaptive | 300k | 0 | 0 | 0 |
| Fixed | 300k | 111,082 | 108,721 | 110,286 |

At 100k/s the shorter reset beat the old one in [all six fixed
client pairs](results/retirement/fixed/paired.csv). Median idle
refusals dropped from 278,018 to 771. At 300k/s, with only capacity
feedback, holding the client limits fixed shortened average client
queue time from 96.49 to 35.71 µs for queued GETs. Requests per
write rose from 1.00 to 2.90. That restored useful throughput but
only 37% of starts succeeded. At 100k the adaptive client did better
by sending individual GETs immediately. We kept the client unchanged
and the positive-budget forecast check optional.

## How close is the estimated residence time?

For a [calibration run](results/retirement/accuracy/retirement-summary.csv),
`--residence-audit` times each admitted GET independently. It reuses
any timestamps the policy already needed. The direct measurements
never change the controller's inputs. In each interval we subtract
the measured total residence from the estimated total, sum the
absolute differences and divide by all retired GETs. This weights
large and small intervals by the number of GETs they represent.

| Offered/s | Measured mean | Estimated mean | Absolute error | Error grouping consecutive releases |
| ---: | ---: | ---: | ---: | ---: |
| 20k | 14.68 µs | 14.61 µs | 0.09 µs | 0.13 µs |
| 60k | 14.74 µs | 14.82 µs | 0.24 µs | 0.89 µs |
| 100k | 105.54 µs | 89.22 µs | 16.33 µs | 45.46 µs |
| 300k | 520.86 µs | 488.38 µs | 32.48 µs | 53.38 µs |
| 450k | 518.86 µs | 486.55 µs | 32.42 µs | 53.53 µs |

These are medians of four six-second audits including warmup.
The last column gives all successive retirements with no intervening
admission the depth at the first release. This helps the four-GET
example but increased median error at every offered rate.

Timing every GET changes how often the system drains. Under the two
heaviest loads this audit managed about 192k timely answers/s and
around 98% of retirements occurred in 10,000-exit windows. These
means describe that slower system. The production-speed comparisons
above leave the audit disabled.

### Checking the estimate close to normal speed

We added `--sample-audit` to time one randomly positioned GET in
each block of 256 admissions, regardless of load. These times do
not affect the admission decision. Each row below takes the median
over [four diagnostic runs](results/retirement/check/retirement.csv).
The percentage compares the estimate with the sampled mean **within**
each run before taking the median. The last column compares timely
throughput with [four matching controls](results/retirement/check/paired.csv)
from the same build, each with one second of warmup and five measured
seconds. Both residence means cover the whole process.

| Offered/s | Direct sample | Estimate | Signed error | Change in timely GETs/s with audit |
| ---: | ---: | ---: | ---: | ---: |
| 20k | 14.61 µs | 14.52 µs | −0.97% | −0.03% |
| 60k | 13.98 µs | 13.92 µs | −0.70% | 0.00% |
| 100k | 54.52 µs | 37.92 µs | −29.65% | −0.03% |
| 300k | 74.36 µs | 51.71 µs | −30.46% | −0.02% |
| 450k | 111.08 µs | 84.98 µs | −23.49% | +0.29% |
| 600k | 240.75 µs | 207.14 µs | −13.85% | −0.33% |

The estimate is close for isolated GETs. It is consistently low
with larger batches. At 300k, the shortfall ranged from 30.2% to
31.8% across the four repetitions. This is a comparison with a
sample, which has its own timing overhead and sampling error.

At 600k, the [unchecked server](results/retirement/check/summary.csv)
delivered **452,742 timely answers/s**. The median share of releases
in count intervals was 99.1%. A whole six-second run included about
86 clock reads per second, counting both sustained work and the
drains near the ends of busy periods. At 450k this fraction varied
widely with server speed. One unchecked run had 98.3% of GETs in
count intervals, while another had just 0.37%. The threshold is an
upper bound on retirements between updates, never a timer.

### Accounting for grouped releases

The full audit adds clock reads between releases. That is exactly
where grouping can matter. We repeated the [sparse measurement](results/retirement/cohort/depth.csv)
with fresh seeds and scored both depth rules against the same GETs.
We continued to drive admission with individual release depths.
These are median **signed** differences from the sample in four
runs at each rate. A negative sign means the estimate was low.

| Offered/s | Measured | Individual releases | Group's first release | Midpoint |
| ---: | ---: | ---: | ---: | ---: |
| 20k | 16.94 µs | −3.05% | +1.08% | −0.23% |
| 60k | 14.22 µs | −0.36% | +4.74% | +2.19% |
| 100k | 46.98 µs | −31.43% | +17.14% | −7.15% |
| 300k | 75.48 µs | −31.80% | +21.82% | −4.84% |
| 450k | 133.39 µs | −21.27% | +6.08% | −7.35% |
| 600k | 241.81 µs | −13.71% | +1.49% | −6.11% |

At high rates multiple replies can share a write. Counting all
releases at the first depth improved the result at 600k/s but
overshot by 22% at 300k/s. We checked weights of 0%, 25%, 50%,
75% and 100% on that first depth. We took the median **absolute**
percentage error at each rate and compared the worst of those
six medians. The results in order were 31.80%, 19.29%, **7.35%**,
8.86% and 21.82%. This exploratory choice favors consistent error
across loads. A 75% weight gave a lower typical error.

### Testing the midpoint on new schedules

We used `--retire-midpoint` **in the admission controller** and
computed the individual and grouped alternatives alongside it.
Only the sparse diagnostic timed individual GETs. For each run we
compared all three estimates with its own direct sample. Each row
is the median of [four new runs](results/retirement/validate/depth.csv).
Here the error columns report absolute percentage differences. We
also tried a tighter mean target while leaving the individual client
deadline at 2 ms.

| Offered/s | Target | Measured | Midpoint | Individual error | Grouped error | Midpoint error |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 20k | 700 µs | 14.55 µs | 14.34 µs | 1.63% | 1.25% | 1.44% |
| 60k | 700 µs | 14.15 µs | 14.46 µs | 0.26% | 4.50% | 2.14% |
| 100k | 700 µs | 50.46 µs | 48.50 µs | 29.05% | 18.87% | 5.10% |
| 300k | 700 µs | 77.31 µs | 70.44 µs | 31.20% | 16.82% | 6.35% |
| 450k | 700 µs | 143.67 µs | 133.37 µs | 20.46% | 6.08% | 7.10% |
| 600k | 700 µs | 240.78 µs | 226.07 µs | 13.68% | 1.47% | 6.11% |
| 450k | 125 µs | 92.92 µs | 85.06 µs | 26.69% | 9.77% | 8.55% |

The midpoint was closer than individual release depths in 24 of
28 runs. It had a larger error at 60k, where the difference between
the two estimates was roughly 0.3 µs. At 600k the grouped estimate
was the closest. Under the 125 µs target the controller [reduced
the limit](results/retirement/validate/retirement-summary.csv) a
median of 75 times. This is evidence about the **whole-run mean**.
It does not imply the same accuracy for every short interval or for
the budget on an individual GET.

### Does the correction change admission?

We switched off audit timing and compared both estimators in
[six fresh pairs](results/retirement/response/paired.csv) with
budget prediction off. These runs used five measured seconds after
one warmup second for each steady rate. The spike followed the
earlier three-second schedule. Targets below refer to the **server
mean**. The client still allowed 2 ms.

| Load | Target | Individual, timely/s | Midpoint, timely/s | Midpoint wins | Median paired change |
| --- | ---: | ---: | ---: | ---: | ---: |
| Steady 450k/s | 700 µs | 446,124 | 446,616 | 2/6 | −0.38% |
| Steady 450k/s | 125 µs | 426,467 | 429,365 | 3/6 | −0.78% |
| One-second spike to 450k/s | 700 µs | 440,615 | 439,322 | 2/6 | −0.15% |

The [two throughput columns](results/retirement/response/summary.csv)
give the median for each server separately. The last column first
compares runs with the same seed. Those summaries can differ in sign.
For the 700 µs target the [busy-time average limit](results/retirement/response/retirement-summary.csv)
was about 127 GETs either way. For 125 µs the midpoint brought it
from **90.4 to 71.6**. More accurate measurement changed how much
work the server kept outstanding, with no clear throughput advantage.

With the [smaller client groups](results/retirement/transfer/depth.csv)
at 300k/s and a 500 µs deadline, the sampled server mean was
172.19 µs. The individual estimate was 22.32% low, grouped was
3.09% high and the midpoint was 9.62% low. With auditing off,
the midpoint delivered [298,318 timely answers/s](results/retirement/transfer/summary.csv)
and individual release depths delivered 297,885/s. The midpoint
won [four of six](results/retirement/transfer/paired.csv) pairs, a
median gain of 0.38%. A single correction does not fit every
combination of arrivals, group sizes and service times.

## Can io_uring supply the time?

On this Linux 7.0 host, ordinary file-read completions provide the
application's tag, result and flags. The ring exposes no generic
`clock_gettime` operation. Extra completion space has no automatic
timestamp. See the [operation list](https://github.com/torvalds/linux/blob/v7.0/include/uapi/linux/io_uring.h#L237-L308)
and [completion layout](https://github.com/torvalds/linux/blob/v7.0/include/uapi/linux/io_uring.h#L465-L478).

- [Clock registration](https://github.com/axboe/liburing/blob/master/man/io_uring_register_clock.3)
  selects the clock used for event waits.
- A [timeout](https://github.com/axboe/liburing/blob/master/man/io_uring_prep_timeout.3)
  posts an event after expiry or a requested completion count. The
  result is a status. A ring completion may cover only one part of a
  GET, and direct writes can complete outside the ring.
- [Socket transmit timestamps](https://github.com/axboe/liburing/blob/master/man/io_uring_prep_cmd_sock.3#L105-L131)
  report selected network events on a configured socket. They cannot
  supply arbitrary start and end times for a server interval.

The inexpensive option is to share an explicit userspace time read
across many completions. A [coarse Linux clock](https://man7.org/linux/man-pages/man3/clock_gettime.3.html)
also trades resolution for speed.

### Measured clock overhead

We [probed the running ring](results/retirement/ring.txt) and timed
**8 million** successful 4 KiB reads on one pinned core. Each submission
contained 16 reads. The [ten rotations](results/retirement/clock.csv)
used the same data and checked every completion. The middle column is
the median elapsed time per read. The last is the median difference
from the untimed control **within each rotation**.

| Timing policy | Elapsed per read | Added cost per read |
| --- | ---: | ---: |
| No interior clock read | 594 ns | — |
| Monotonic clock per completion | 1,953 ns | +1,360 ns |
| Monotonic clock per batch of 16 | 689 ns | +97 ns |
| Coarse clock per batch of 16 | 596 ns | +2 ns |
| Monotonic clock per 10,000 reads | 594 ns | +0.7 ns |

The last two differences were within run-to-run noise. The measured
resolution of the coarse clock was 1 ms. It would miss many complete
busy intervals. This host uses HPET. An ordinary monotonic read can
cost much less on a host with a fast vDSO path.

At 450k retirements/s with continuous work, a 10,000-exit boundary
would occur about 45 times a second. At 1.36 µs per timestamp that
is about **0.006% of a core** for the read itself. More frequent
drains change this arithmetic. In a separate [system call trace](results/retirement/clock-check.json)
of 600 isolated GETs, all 600 drained the server. We saw 1,201
reactor time calls, exactly two per GET plus the startup origin.
There was no helper. This trace establishes call counts only.
We [repeated the trace](results/retirement/check-clock.json) after
adding the optional one-in-256 diagnostic and got the same counts
with it switched off.

For the [midpoint trace](results/retirement/midpoint-clock.json)
we also kept up to 16 GETs outstanding on each of eight connections,
with a relaxed server target to keep the limit open under tracing.
The server retired **136,055 GETs with 16 clock calls**. One
established the origin. One opened the busy interval, 13 closed
10,000-GET intervals with work remaining, and one closed the final
drain. The same build with sparse arrivals had 578 drains in 600
GETs and 1,157 calls. Neither case used a helper or any time read
specific to the midpoint arithmetic.
