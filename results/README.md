# Measurement files

## Retirement-driven admission

Read the [findings](../RETIREMENT.md) and
[reproduction instructions](../scripts/RETIREMENT-PLAN.md).
Each trial stores the client cohorts and server counters in
`trials.jsonl.gz`. The experiment uses the same client metrics as
[server batching](#server-batching). The retirement controller has
no helper windows. Its own totals are in `server.retirement`.

The [ring probe](retirement/ring.txt) and [clock rotations](retirement/clock.csv)
measure the cost of explicit timestamps on file reads. The
[server trace](retirement/clock-check.json) records clock calls
separately from the performance tests. The [full audit](retirement/accuracy/)
times all admitted GETs. The [load sweep](retirement/load/) leaves
those extra reads off. The [sample check](retirement/check/) alternates
an uninstrumented control with a one-in-256 measurement. The
[grouped-depth comparison](retirement/cohort/) checks two estimates
against the same sample in new runs. The
[burst](retirement/burst/), [500 µs](retirement/tight/) and
[125 µs](retirement/short/) blocks compare three clocks, each with and
without the pre-enqueue forecast check.
The [idle recovery comparison](retirement/recovery/) compares no
budget prediction, the original 100 ms idle reset and the revised
one-target reset in the same build. The [fixed client](retirement/fixed/)
repeats this with the same seeds and no adaptive pacing.
The [midpoint validation](retirement/validate/) checks the corrected
depth estimate on new seeds. The [throughput comparison](retirement/response/)
measures its effect on a burst and two steady targets. The
[smaller group test](retirement/transfer/) checks a 500 µs deadline.
The [final clock trace](retirement/midpoint-clock.json) covers both
isolated and continuously outstanding GETs.

Each block used one binary for all its paired comparisons.
The full SHA-256 appears in each `environment.json`. The first
ten characters identify the following builds.

| Binary | Measurements | Change under study |
| --- | --- | --- |
| `5762c0877a` | Accuracy, load | Retirement intervals and full timing audit |
| `62da230384` | Check, burst, tight, short | Sparse timing audit available, original 100 ms forecast reset |
| `c49a0e2d26` | Cohort, recovery, fixed | Two depth estimates, shorter idle reset |
| `3838856b51` | Validate, response, transfer | Optional midpoint in the live control rule |

The separate [preset check](../RETIREMENT.md#choosing-a-starting-target)
compares 700 and 125 µs server targets with the default release build
`26aa210598`. The [CSV](retirement/preset.csv) has one row per run.
`spike_` columns cover the one-second jump to 450k GETs/s. `run_` columns
cover all three seconds and drain. `spike_late` and `spike_unsent` are
subsets of `spike_timeouts`. The [compressed JSON lines](retirement/preset.jsonl.gz)
contain each run's binary hash, placement, order, client summary, 100 ms
samples, full phases and final server counters. See the
[replay instructions](../scripts/RETIREMENT-PLAN.md#preset-check).

- `retirement.csv` covers each **whole run**, including warmup and
  drain. `count_windows` counts 10,000 retirements with work left.
  `drains` includes a simultaneous count boundary and drain.
  `count_exit_pct` is the share of GETs in count windows.
  `mean_busy_limit` weights the cap by busy time, excluding idle gaps.
  `clocks_per_exit` includes idle refusal checks.
- `estimate_us` weights each window's estimate by retirements.
  `reference_us`, `mae_us` and `cohort_mae_us` are available only in
  full audits. The last two give absolute errors weighted by retirements.
  The alternative groups successive releases without new admissions
  at the first release's depth. `retirement-summary.csv` takes the
  median across trials.
- In the sample check, `sample_mean_us` is the directly measured
  mean for `samples` GETs. `shared_probe_reads` counts timestamps that
  the policy already took. Compare the sample to `estimate_us` in the
  same run. The sample is too sparse to score each individual interval.
  When the sample includes the alternate depth estimate, `depth.csv`
  reports the individual, grouped and midpoint means and their
  percentage errors against the sample. The first comparison scores
  the midpoint offline using two rounded totals. In validation the
  policy calculates the midpoint from unrounded depth sums at each
  update, and the file uses that recorded estimate.
- Each trace retains the first 256 event windows. The audit script
  replays those decisions and checks cumulative totals including all
  later windows. The client cohorts in `runs.csv` and `summary.csv`
  omit warmup. The 100 ms measurement columns there stay blank for
  retirement-driven policies. `probes.csv` breaks out late answers,
  refusal frames and file reads for all variants.
- `budget-deltas.csv` compares each clock with and without the
  positive-budget test in the same repetition. Every difference is
  prediction on minus prediction off. All columns use whole runs,
  including warmup. `delta_timely` counts GETs. A negative
  `delta_reads` alone can reflect fewer requests reaching the server.

## Hybrid admission

The [results](../HYBRID-ADMISSION.md) separate measuring a sample of
admitted GETs from predicting whether to refuse them. See the
[protocol](../scripts/HYBRID-ADMISSION-PLAN.md). The initial
[calibration](hybrid-admission/calibration/) includes five rates and
an [independent clock check](hybrid-admission/clock-check.json).
The [new schedules](hybrid-admission/validation/) check the estimate
after the low-load correction. The [second clock check](hybrid-admission/revised-clock-check.json)
uses that build. [Steady load](hybrid-admission/load/) compares the
two helper modes with the deadline gate on and off. A separate
[pressure audit](hybrid-admission/pressure/) measures every admitted
GET when the hybrid controller has stopped sampling. The budget
differences use the same convention as the retirement runs.

Each block adds to the [100 ms files](#100-ms-admission-clock).

- `probes.csv` counts direct, carried and zero estimates within complete
  helper windows with exits. For steady trials the first second is
  warmup. Client and helper time origins can differ slightly. The error
  columns compare unweighted window means with the average of all
  measured retirements in that window. Only `hybrid-audit` has this
  reference. `endpoint_us` keeps fractional microseconds. `chosen_us`
  uses the integer decision recorded by the server.
  `disabled_windows` counts windows that started with probes off.
  `sampled_exit_pct` divides sample retirements by all admitted exits
  across the same complete windows. An active plan may stop early
  when the cap binds.
- `timed_pct`, `predicted_refusals`, `capacity_drops`, file reads and
  late answers in that file cover the entire process including warmup
  and drain. The count of late answers excludes late rejection frames.
  The audit includes the sample in its complete measurement. A probe's
  two clock reads are shared with the audit. `probe-summary.csv`
  reports medians by case and variant.
- `forecast-replay.csv` reconstructs each candidate from the same audit
  trace. `endpoints` uses integer occupancy estimates. `original` only
  uses a direct sample in quiet intervals. `available` accepts any
  completed sample to fill a spurious zero. `carry` also allows one
  interval of history. `guarded` requires eight completed probes to
  use an interrupted sample. Columns with `ahead` apply a forecast to
  retirements in the following interval. These are estimates of means.
  They cannot tell us which individual refusals would have been timely.

## 100 ms admission clock

Read the [results](../COUNTER-ADMISSION.md) or
[reproduce the experiment](../scripts/COUNTER-ADMISSION-PLAN.md#reproduce).
The [clock syscall check](counter-admission/clock-check.json) is separate
from performance measurements. The [main block](counter-admission/main/)
compares six paths at 300k and 450k/s. Separate blocks test
[helper placement](counter-admission/placement/),
[a one-second burst](counter-admission/burst/),
[overload at 500 µs](counter-admission/tight/),
[different mean targets](counter-admission/targets/),
[600k offered GETs/s](counter-admission/headroom/) and
[100k/s at 500 µs](counter-admission/light/).

Each block includes the [server batching files](#server-batching) and
three kinds of additional evidence.

- `controllers.csv` summarizes complete control windows, including
  warmup. `busy` counts windows with at least one departure.
  `empty_boundaries` counts busy windows with zero outstanding at
  both endpoints. `helper_cpu_pct` divides the helper's total CPU time
  by the time covered by full windows. `first_ceiling_us` is zero for a
  run starting at its ceiling and blank if the ceiling was never reached.
  Raw `control_windows` preserve both occupancies and the decision.
- `outcomes.csv` sums scheduled starts and six mutually exclusive
  outcomes across repetitions for each interval. `skipped` is local
  client limiting. `unsent` expired locally. `unanswered_sent` went on
  the wire but never got a reply. `late` received a complete late frame.
  `on_time` and `rejections` are separate.
- `main/gains.csv` computes the FIFO's share of the shared-clock gain
  within each repetition. `burst/burst.csv` retains every client's
  100 ms cohort, including warmup. Client and helper intervals have
  separate origins.

Server queue wait is unavailable with `--clock admission`. The
`estimate_us` column is the helper's approximate mean time for queued
and active work over complete windows inside each measurement interval.
Blank timing fields indicate missing measurements.

## Server batching

The [server grouping report](../SERVER-BATCH.md) compares the
[stages](server-batch/stages/), [30-second 200k/s](server-batch/sustained/)
and [30-second 300k/s](server-batch/confirm/) runs. Additional controls
vary the [group width](server-batch/width/), [admission controller](server-batch/feedback/),
[deadline](server-batch/deadline/) and [offered rate](server-batch/sweep/).
The [burst](server-batch/burst/) tests recovery. The separate
[clock audit](server-batch/audit/) timestamps read preparation.
Follow-ups at 500 µs vary [client pacing](server-batch/stress/),
[the initial load](server-batch/ramp/) and the
[client waiting limit](server-batch/backlog/). The
[short-queue confirmation](server-batch/tight-confirm/) checks the live
limit with the waiting limit and write ceiling both held at four.
The [static comparison](server-batch/stages/stages.svg) comes directly
from the verified stage medians. The independent
[clock loop](server-batch/clock-cost.csv) ran between blocks. Its
[reproduction steps](../scripts/SERVER-BATCH-PLAN.md#reproduce) use the
same CPUs and no database process.

Each folder has `environment.json` with flags, seed base, hashes and CPU
placement, and `trials.jsonl.gz` with all client phases, 100 ms bins,
control traces and server counters. Match by case, policy, interval and
repetition within one folder. The [protocol](../scripts/SERVER-BATCH-PLAN.md) describes
the paired order and [verification command](../scripts/SERVER-BATCH-PLAN.md#reproduce).

- `runs.csv` contains one row per measured interval and trial.
  `on_time` counts verified hits and misses before expiry. `goodput` is
  that count per second. `p99_us` is the worst phase p99 among timely
  replies. The warmup phase is excluded from these client results.
- `summary.csv` contains medians across repetitions. `low` and `high`
  are the smallest and largest per-run rates. `worst_second` covers
  every measured second of every run with one-second phases.
- `paired.csv` compares `server` to `baseline` within each repetition.
  `delta_s` is the median difference in on-time GETs/s and `delta_pct`
  the median percentage change within pairs. The audit has no such table.
- `seconds.csv` is present for one-second phases. Its `meets_goal` uses
  175k/s at 2 ms and 95k/s at 500 µs. `meets_99pct` uses the offered rate.

Server totals and CPU include warmup and drain. For the burst, each
interval row repeats the same whole-trial server totals. `fifo_entries`
counts publications to the waiting queue. `dispatch_slices` counts
nonempty prefixes removed, including splits at read depth. `pushes`
counts submission queue publications. `enters` counts attempts to
submit to the kernel. `clocks_per_reply` counts reactor policy time
samples per completed frame. `gets_per_ready_run` measures ready jobs
sharing a connection queue entry in full mode. Redis has no native FIFO
or ring counters. Blank fields indicate unavailable measurements.

`possible_late_reads` counts individual first reads whose deadline had
passed at the additional post-preparation sample. `possible_late_ppm`
expresses that count per million first reads. `max_prepare_us` is the
largest observed gap between the pre-read check and that sample in one
run. In `summary.csv` the value is the median of those maxima.

<a id="current-redis-match"></a>

## Per-GET Redis match

The [transaction reference](../TRANSACTIONS.md#one-run-from-starts-to-replies)
reconciles a complete pair of native trials, including warmup. Use the
[design overview](../DESIGN.md) to locate each counter in the read path.

See the [comparison](../REDIS-MATCH.md), [offline viewer](redis-match/explore.html)
and [protocol](../scripts/REDIS-MATCH-PLAN.md). The six archives separate
the [rate sweep and recovery](redis-match/sweep/), [30-second 200k/s runs](redis-match/sustained/),
[ten-second overload](redis-match/saturation/), [short deadlines](redis-match/deadline/),
[eight-slot control](redis-match/refill/) and
[constant four-GET groups at 500 µs](redis-match/pin4/).

- `environment.json` records the server and client arguments, seed base,
  CPU choice and binary hashes. `trials.jsonl.gz` holds the complete
  trial reports, including 100 ms start cohorts, per-stream counts and
  the traces of enabled controllers. Each seed is the base plus the
  one-based repetition number.
- `runs.csv` selects the measured phases. Join on `case,interval,rep`
  within each suite to compare the three servers. The burst has separate
  before, overload, return and settled intervals. `on_time` is the number
  of correct hits and misses before expiry. `goodput` is this count divided
  by measured seconds. `limited_pct` measures skipped starts at the client.
  `timeout_pct` includes unsent, unanswered and late GETs. Explicit timely
  refusals are separate. Server CPU per completed reply and GETs per
  successful request write cover the entire trial. Redis CPU comes from
  the two INFO snapshots around the client process.
  `replies_per_output` uses the prototype's output call count.
  `replies_per_redis_write_event` uses the Redis INFO write counter
  including control traffic. The two denominators measure different
  events. Neither column measures the client's request batching.
- `summary.csv` gives medians across runs plus ranges and counts.
  `p99_us` is the median of each run's worst measured phase p99 among
  valid on-time replies. For the longer trials, `seconds.csv` gives each
  measured second and the 175k/s target indicator (95k/s at 500 µs).
  Seconds within a run share the same process and queues.
  `observed_group` measures GETs per client write inside complete
  adaptive control windows in the selected interval. `gets_per_write`
  includes the initial warmup and drain for all policies.
- `paired.csv` subtracts Redis from the named native mode within each
  repetition before aggregating differences. Wins refer to the native
  mode. `pct_of_redis` divides the two server medians. The comparison
  viewer uses those medians and the individual runs.

Rebuild and compare all derived results in memory with no servers running.

```sh
python3 scripts/redis_match_report.py --check results/redis-match/*/
python3 scripts/redis_match_view.py --check results/redis-match
```

## Adaptive client

The [controller experiment](../ADAPTIVE-CLIENT.md) has seven archives and
an [offline viewer](adaptive-client/explore.html). The [protocol](../scripts/ADAPTIVE-CLIENT-PLAN.md)
specifies the settings, decisions and comparison intervals.

- [Sustained load](adaptive-client/sustained/) crosses four client policies
  with both server modes at 200k/s. [Steady rates](adaptive-client/steady/)
  includes the shorter deadline. [Load changes](adaptive-client/changes/)
  covers the ramp and the isolated burst. The
  [longer checks](adaptive-client/holdout/) use new seeds. A separate
  [concurrency comparison](adaptive-client/limits/) varies live limits and
  group sizes while holding the dispatch rule and queue capacity fixed.
  The [adaptive ceiling check](adaptive-client/ceiling/) changes only
  `--max-live` from 32 (`auto`) to 16 (`auto16`).
  The [server check](adaptive-client/server/) keeps that 16-slot client
  and changes server admission between feedback and fixed at 128.
- Each `environment.json` records the client arguments, server mode,
  workload, executable hash, CPU assignment and seed base. Add the
  one-based repetition number to get the actual seed. Use the raw
  `trials.jsonl.gz` for counts by 100 ms start interval, per-stream
  statistics by phase and control traces. A fixed server has no sampler.
- For the adaptive client, `client.client_trace` contains one entry per
  generator. Each window contains observed arrival, successful completion,
  transmission and write counts, queue nanoseconds for transmitted GETs,
  peaks at write time, and the old and next live and batch limits. Its
  times are nanoseconds since the common client start. The last entry
  includes the drain with no further decision. The traces count events as
  they happen while phase tables charge replies to their scheduled starts.
- `runs.csv` selects the measured cohorts within each run. Join on
  `case,server,policy,rep,interval`. Columns follow the client pacing
  definitions below. `client_limit`, `group_limit` and `mean_limit` are
  time-weighted per-stream client live limit, per-write limit and total
  server admission limit. `changes_s` counts client changes per generator
  second. `observed_group` uses starts per nonempty adaptive write in
  complete client windows. `gets_per_write` covers all writes in the
  whole trial, including warmup. Process costs and peaks also repeat
  across different rows from the same trial. `sampler_cpu_pct` and
  `reactor_cpu_pct` are each thread's CPU time divided by the server's
  elapsed time, in percent. Fixed admission uses no sampler.
- `summary.csv` gives medians and sample ranges. For the 60k/s and
  200k/s targets, `runs_met` is the count meeting p99 ≤400 µs or
  throughput ≥175k/s respectively. In the longer trials `seconds.csv`
  identifies every measured second underlying `seconds_met`. Server
  control statistics use only windows entirely inside each interval on
  the approximate server clock. The fixed limit is always 128.
- `effects.csv` compares rates and p99 **within repetitions** before
  taking the median. Each comparison name gives the order of subtraction.
  `interaction` is auto minus full on the feedback server, minus the same
  difference on the fixed server. `positive` counts positive rate differences.
  For the concurrency comparison, `extra_group_benefit_at_32_vs_16`
  subtracts the gain from doubling group size at 16 live from the gain
  at 32 live, within each repetition.
- `timeline.csv` shows medians across runs, including warmup. For display
  only, trace intervals are assigned by midpoint to 100 ms bins, then
  reduced to the median setting within each bin per run. The client
  and server time origins differ slightly.
- The [original](adaptive-client/changes/transitions.csv) and
  [ceiling](adaptive-client/ceiling/transitions.csv) transition tables use
  the client clock for the adaptive runs. Consecutive phases at the
  same rate form a single step. Times of the first and last changes to
  either limit are relative to that step, blank if no generator changed
  its settings. Minima and maxima give the range across generators just
  before the next step. The last two columns report the first 100 ms of
  client performance, independently of those control decisions.

Recheck the control decisions and archived outputs without launching servers.

```sh
python3 scripts/adaptive_report.py --check results/adaptive-client/*/
python3 scripts/adaptive_view.py --check results/adaptive-client
```

## Client pacing

The [offline comparison](batching/explore.html) covers the
[rate sweep](batching/steady/), [500 µs timer tests](batching/timers/),
[window sizes](batching/capacity/),
[overload and stalled streams](batching/pressure/),
[file residency checks](batching/storage/) and
[independent queue comparison](batching/holdout/).
Read the [protocol](../scripts/BATCHING-PLAN.md) for the exact workload.

Each directory contains `environment.json` with the complete matrix, seeds,
affinity and binary hashes. `trials.jsonl.gz` has one record per trial,
including the 100 ms client cohorts, per-phase stream counts and raw server
report. The prototype's raw report includes every control window. The
reporting tool replays the controller and validates totals and limits before
producing `runs.csv` and the medians in `summary.csv`. The keys are case,
engine, policy and repetition. The summary omits repetition.

- `offered = sent + unsent + limited`. A local refusal is `limited`. A GET
  that expires in the client FIFO contributes to both `queue_expired` and
  `unsent`. An unsuccessful immediate nonblocking write can also be unsent.
- `offered = hits + misses + rejected + timeouts + limited`. Timeouts include
  unsent and late attempts. A late reply still has its ID and bytes checked.
  Rates and loss percentages use all scheduled starts in the selected phases.
  `unanswered_pct` covers transmitted GETs that never received a reply,
  a subset of timeouts. The raw count `unanswered` covers the entire trial
  including warmup and equals the prototype's silent drops.
- `queued` counts requests that actually waited locally. Queue means include
  expired entries. Local queue time starts at insertion, while end-to-end
  latency and wire budgets use the earlier scheduled arrival. `p50_us` is
  the median phase p50. Tail percentiles are the largest phase values within
  each run. All response percentiles exclude unsuccessful attempts.
- `mean_limit`, `avg_outstanding` and `estimate_us` cover control windows
  wholly inside the selected start interval on the approximate server
  timeline. `server_queue_us` measures the server FIFO, distinct from total
  server residence. CPU, queue and resource counters from the server, write
  counts and `gets_per_write` cover the entire trial, including warmup.
- `peak_total` is the high-water mark across all client threads when the
  shared cap is enabled. It includes reservations pending a nonblocking
  write. `peak_live` and `peak_waiting` are per connection. Expired
  unanswered IDs do not count toward the live limit.
- In the pressure and holdout suites, `recovery_ms` measures time from the
  end of the burst to the end of the second qualifying 100 ms bin. A blank
  means no confirmation or no burst. The median covers successes only.
  Check `recoveries` for their count.
- In the slow-reader comparison, `first_s` is the first stream's on-time
  rate during the second phase. `others_s` and `other_min_s` give the total
  and minimum of the seven other rates. `end_first_s` measures the first
  stream in the last phase. See the [measurement intervals](../scripts/BATCHING-PLAN.md#suites).

Verify the recorded tables and page from the repository root without
starting servers or modifying the archives.

```sh
python3 scripts/batching_report.py --check results/batching/*/
python3 scripts/batching_view.py --check results/batching
```

## Initial experiment

[Initial suite](initial/) and [supplemental limit sweep](limits/) share a
release binary and CSV layout. See [the protocol](../scripts/PLAN.md) and
[the findings](../RESULTS.md).

| File | Contents |
| --- | --- |
| `environment.json` | Kernel, compiler, CPU assignment and binary digest |
| `runs.csv` | Workload, initial and final page residency percentages, process CPU time, partition and loopback deltas for the run |
| `phases.csv` | Client counters and nearest-rank microsecond percentiles per load step |
| `client.csv` | Same client measurements in 100 ms bins by logical start |
| `server.csv` | Cumulative counters, resource high-water marks and current usage at 100 ms intervals, then after drain |
| `summary.csv` | Median of each metric by case and phase with observed minimum and maximum goodput |

Join by `case` and `rep`. Phases are zero-based. The rate model's `load` is the
aggregate scheduled starts per second. A window model's `load` is outstanding
GETs per stream. In both models the denominator of goodput is `ms / 1000`.
An empty percentile indicates no observations.

Client `hits` and `misses` count verified timely responses only. Late replies
are checked and counted within `timeouts`. The generator allows a 20 ms grace
period after resolving all requests. `unsent` is also part of `timeouts`.
`rejected` counts explicit timely rejections. Each GET has a unique ID, with
no retries. Each data row satisfies both identities.

```text
offered = sent + unsent
offered = hits + misses + rejected + timeouts
```

Server `completed` counts finished frames and `completed_late` uses the
server's local expiration estimate. `dropped_full` covers capacity shedding.
`dropped_dispatch` covers expiry and insufficient remaining service time at
dispatch. `dropped_output` counts replies withheld before starting a frame.
`reads` includes a linked read until all completions in its batch are reaped.
`outbound` counts reserved response bytes, including headers. `free_pipes`
returns to 64 when the final connection drains.

To validate the archived runs and regenerate aggregate tables and figures
from the repository root, use the following commands.

```sh
python3 scripts/summarize.py results/initial
python3 scripts/plot.py results/initial
python3 scripts/summarize.py results/limits
```

## Database comparisons

[Comparison](comparison/), [pipeline control](control/) and [matched client
policy](matched/) use a separate layout. See the [test plan](../scripts/COMPARISON-PLAN.md) and
[interpretation](../COMPARISON.md). Join on `case`, `engine` and `rep`.
The `redis4` and `lmdb4` labels select the same servers with a client cap of
four unanswered requests per connection, including expired requests. In
`matched/` all engines have a cap of four live requests per connection and
expiry also releases a slot. The observed peak is `peak_live_per_stream`.

- `environment.json` records the machine, suite, CPUs and executable hashes.
  Each `runs.csv` row adds database totals, logical dimensions, file size,
  residency, process CPU usage and whole-run counter deltas. Empty fields
  indicate an inapplicable or unavailable measurement. `sum_worker_peaks`
  sums per-generator maximum unanswered requests, which can occur at
  different times. Silent drops stay unanswered for the rest of the run.
- `phases.csv` and `client.csv` use the same phase and 100 ms conventions
  described above. Each database response, including a late one, must be
  verified before the client finishes. Database totals include late replies.
  The prototype may drop work silently and has the original 20 ms grace period.
  A `limited` start is intentionally skipped by the optional client cap.
  This field is zero when absent. Both identities below hold for every bin.
- `summary.csv` has one row per case, engine and phase. Rates, percentages
  and percentiles are medians across runs. Percentiles exclude runs with no
  observations. `low` and `high` bound measured goodput. `max_unsent` is the
  largest count of unsent starts in one repetition, excluding `limited`.
- `combined.csv` averages the two designated phases in each linked or
  storage run before computing medians and ranges. `recovery.csv` records
  the time in ms to confirm recovery after each burst. A blank means no
  confirmation within two seconds. The main and pipeline control archives
  also have SVG figures. No per-interval server traces are required.

```text
offered = sent + unsent + limited
offered = hits + misses + rejected + timeouts + limited
```

Recheck the saved data and regenerate all derived files with Python alone.

```sh
python3 scripts/compare_report.py results/comparison
python3 scripts/compare_report.py results/control
python3 scripts/compare_report.py results/matched
```

## Throughput diagnosis

[Diagnosis](diagnosis/) contains the [controlled experiments](../DIAGNOSIS.md)
and follows the [diagnosis plan](../scripts/DIAGNOSIS-PLAN.md). Within a
suite, join `runs.csv`, `phases.csv` and `client.csv` on `case`, `mode` and
`rep`. The case and mode definitions, CPU allocation, hashes and exact flags
are in each `environment.json`. The same accounting identities apply as in
the matched database comparison. A client limit of zero disables the live cap.

- Each summary row first combines selected start intervals within a run.
  Hot cases discard phase 0. Storage uses phase 1 and the combination of 3
  and 4. Uncapped sweeps show each phase after phase 0 separately. The
  rate columns, percentages and latency statistics describe those intervals.
  `worst_phase_p99_us` is the median of the highest phase p99 per trial.
  `low` and `high` are the extremes of measured timely GETs/s.
- Process counters cover **all phases**. Divide them by completed frames
  including late ones. The same run-level metrics therefore repeat across
  different load rows of a multi-rate trial. Worker CPU estimates subtract
  reactor CPU from process CPU. In the `feedback` comparison this includes
  the helper for adaptive modes. `output_calls` counts attempts to issue an
  output stage, which can involve multiple kernel operations for splice.
  `grouped_frames` counts frames touched by a grouped write. Redis read and
  write events come from INFO deltas in the validation suite. Empty fields
  indicate unavailable or disabled measurements.
- `clock-cost.csv` contains independent loop timings in nanoseconds, one
  row per reader. `clock-trace.txt` records a separate syscall count for a
  single reader. `clock-calls.csv` contains counts from separate traced
  server runs. Never use a traced run for performance measurements.

Recheck the raw server and client totals and regenerate summaries and chart.

```sh
python3 scripts/diagnosis_report.py --clock-cost results/diagnosis/clock-cost.csv results/diagnosis/*/
python3 scripts/diagnosis_plot.py results/diagnosis/clock --holdout results/diagnosis/holdout
```

## Adaptive admission

The [feedback experiment](../ADMISSION.md) uses [matched
workloads](../scripts/ADMISSION-PLAN.md) in [admission/](admission/).
Open [the standalone viewer](admission/explore.html) in a browser to filter
by workload, transfer and scheduled rate. It needs no server or network.
Each suite is self-contained. Compare modes within the same suite, case,
path and load. Join per-trial files on `case,path,mode,rep`.
The [matched database trials](diagnosis/feedback/) use the diagnosis
layout above. The step workload covers phases 1, 2, 3 and the combined
peak in phases 4 and 5. The four-live workload combines phases 1 through 3.
These database trials disable the control trace, so interval limits and
estimated server means are absent in the viewer.

- `environment.json` records the executable hash, machine, connection count,
  transfer switches and the workload and mode definitions. Omitted `fair`
  means no per-stream division of the shared limit.
- `trials.jsonl.gz` has one JSON object per trial with the seed, residency,
  host counter deltas, client totals, phases, 100 ms start bins and complete
  final server report. Control windows use integer microseconds since first
  accept. Divide `area_twice_us` by two for the integrated number of unfinished
  GETs in request-microseconds. Each trace has at most 8,192 windows. All
  reported trials fit. A final incomplete window is excluded.
- `runs.csv` reports whole-run costs including warmup and drain.
  `helper_cpu_pct` is the helper thread's CPU time divided by elapsed time,
  expressed as a percentage of one CPU. It is included in `server_cpu_pct`.
  `server_clocks` counts reactor time samples from the server timing method,
  excluding the helper and OS internals. `estimated_us` covers observed exits
  including abandoned GETs. `observed_us` uses completed GETs with service
  timing enabled. `queue_wait_us` averages time from the mode's arrival
  timestamp to dequeue, including work dropped at dispatch. With the
  last-tick clock it includes the tick's age. `measured_hit_service_us`
  uses individually timed hits from dispatch through completion.
  `costs.csv` reports medians. Recovery time covers only
  successful recoveries. `recoveries` gives their count, zero also for cases
  without a recovery phase.
- `intervals.csv` gives the selected start cohorts. Multiple equal-rate phases
  are combined before aggregation. `mean_limit` is time-weighted.
  `estimate_us` uses total area divided by departures from complete windows
  inside the approximate interval. Server and client start times differ
  slightly. `pressure_pct` counts windows with at least one refusal at the
  shared limit or stream share. `weakest_stream_pct` is the fewest timely
  responses on one stream divided by the mean across all eight.
- `summary.csv` gives medians across repetitions. `low` and `high` bound
  observed timely GETs/s. `p99_us` uses the worst phase p99 of **timely**
  responses within each trial. `limited_pct` counts starts skipped by the
  client. `timeout_pct` includes unsent, unanswered and late requests.
  `late_pct` is a subset of timeouts. Timely explicit refusals count toward
  `rejected_pct`. All percentages of starts use the full offered count.
  These fields are summarized separately so the medians need not sum to
  100%. Blank measurements are unavailable or inapplicable.

Recheck every recorded trial and regenerate the CSVs and figure without
starting a server.

```sh
python3 scripts/admission_report.py results/admission/*/
python3 scripts/admission_plot.py results/admission/sweep
python3 scripts/diagnosis_report.py results/diagnosis/feedback
python3 scripts/admission_view.py results/admission --comparison results/diagnosis/feedback
```
