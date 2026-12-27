# Testing retirement-triggered admission

## Question

Can the server update its mean **on the last release or after 10,000
retirements**, using its own monotonic clock only at interval boundaries?
An empty waiting FIFO is insufficient while reads or replies remain in
flight. Exclude rejection frames from the population. Keep admission
as the only point at which a request can fail a budget check.

Use the same 128-slot ceiling, 32 initial slots, controller update rule,
FIFO, buffer path, client, keys and rate schedules as the
[100 ms trial](COUNTER-ADMISSION-PLAN.md). Record both the rate at which
the controller runs and the work it performs. Compare timely goodput,
losses by type, server CPU, clock reads per retirement and how many
releases actually reach a count boundary. The primary metric remains
the number of verified client answers before their original deadlines.

## Estimating the mean

For each release add the **pre-release** admitted population to a
counter. At a boundary multiply the average population by the interval
duration divided by its number of exits. This assumes evenly spaced
releases and is accurate for a single isolated GET or constant depth.
Start the next busy interval with the next admission after a drain.
At 10,000 with outstanding work left, reuse the end time for the next
interval. Count simultaneous drain and count triggers just once.

- Verify the arithmetic, crossing of a busy boundary, stale forecasts,
  disconnect cleanup, rejection accounting and timing calls in tests.
  Use `strace` independently to check for a helper or unintended clock
  calls. Never use its timings for speed claims.
- In separate audits, directly measure all admissions to retirement.
  Compare the estimated and measured sum of residence in each window.
  Add absolute differences and divide by total exits. This weights a
  10,000-GET interval like 10,000 singletons. Also score a variant
  that assigns consecutive releases without intervening admissions
  the same initial depth. This checks whether grouped writes bias the
  approximation. Auditing changes load, so report it separately.
- Check 20k, 60k and 100k/s with five measured seconds and 300k and
  450k/s with ten. Use a one-second warmup, 2 ms deadline and 700 µs
  mean target. Compare the background-only FIFO, hybrid with budget
  comparison, and both forms of retirement feedback. Use four
  repetitions, one for every position. At low rates expect more
  clock reads and spare capacity to absorb the cost.
- Compare **all six** combinations of the three clocks with and without
  the budget check for the one-second 20k → 450k → 20k burst and the
  [short deadlines](HYBRID-ADMISSION-PLAN.md#when-does-the-budget-comparison-change-the-answer).
  Keep six balanced repetitions per workload. Include rejections,
  late answers, unanswered transmissions and skipped starts. A reduced
  number of late reads is only useful if enough calls succeed.

### Independent check after the full audit

The full audit ran at about 192k/s under pressure. That is far below
the speed of normal serving and increases the number of 10,000-exit
intervals. Use a new paired block to check the mean with much less
interference. In `--sample-audit` select one pseudorandom admission
in each group of 256, independently of load. Reuse timestamps already
taken at interval boundaries. Compute the directly measured mean of
this sample and compare it to the estimate over all retirements in
the same run. Do not feed these measurements to admission.

Repeat the five previous rates and add 600k/s to check sustained
overload. Use four repetitions at each rate, alternating the order of
the checked and unchecked servers. Include warmup and drain in both
means. Report signed differences and the change in timely throughput
against the same-build unchecked control.

### Checking grouped releases at normal speed

The sparse check found a consistent underestimate at 100k/s and
above. Timing every GET had changed the cost of releasing each
member of a group. Repeat the sparse check with new seeds and
record a second depth estimate in the same run. Hold depth at
the first release's level until another admission or the interval
boundary. Compare it and the original estimate to the same direct
sample of one in 256. Evaluate signed percentage errors per run
and look for the largest misses, particularly at 100k and 300k/s.
Keep the server policy unchanged during this check and use no
additional timestamps. Use four repeats at the same six rates.

### Validate a correction on fresh schedules

With sparse timing, the estimate based on releases was low and
holding the group's initial depth was high. We looked at five
mixtures in 25 percentage point steps. Halfway between the two
gave the smallest **worst median absolute percentage error** across
the six rates. This selection was exploratory. Test the midpoint
without tuning it further. Add the two depth sums before dividing,
keeping fractional depths until the calculation of the mean.

- Use `--retire-midpoint` to drive admission. Check it against the
  direct sample on new seeds with four repetitions of each rate,
  including an extra 450k/s case with a 125 µs target and 2 ms
  client deadline. Compare both estimates to the same sample in
  each run. Include the extra case when reporting transfer to a
  binding target.
- With diagnostics off, pair the original and midpoint rules in
  six repetitions at 450k/s with both 700 and 125 µs mean targets
  and during the one-second burst. Check timely throughput and
  changes in admission limits. Keep budget prediction off.
- Repeat at 300k/s, 500 µs deadline and 175 µs target with the
  eight-live client and up to four per write. Rotate both ordinary
  servers and the sampled midpoint six ways. Check whether the
  correction still helps accuracy with this client's smaller groups.
  A better mean need not increase the number of timely answers.

### How quickly should an empty server retry?

In the first 125 µs run an idle server declined 39,999 GETs during
four 100 ms waits, despite having no admitted work. Test whether
aging out the forecast after one target interval (44 µs) prevents
long idle refusals. Use the same binary for three variants.

- Disable budget prediction and keep admission capacity feedback.
- Enable prediction with the original `--idle-reset-us 100000`.
- Enable prediction with the new default of one mean target,
  capped at 100 ms.

For 100k and 300k/s with 125 µs deadlines, use six balanced orders
with one warmup second and six measured seconds. Compare verified
timely answers, idle refusals, all refusals, late answers and reads.
The initial 300k/s test saw the client reduce its live limit to one.
Repeat separately with a fixed allowance of eight live GETs, four
waiting and up to four per write. Both client tests use the same
seeds. The fixed client also holds its grouping rule constant.
Do not infer a server-only throughput limit from either run.

## Ring clock cost

Run the [clock example](../examples/batch_clock.rs) on the same server
CPU with the network idle. Each trial submits 10,000 batches of 16 hot
4 KiB READs to one ring and checks the completions. Rotate the order of
five variants across ten repetitions. Compare elapsed time per read
within each repetition. A timestamp is explicitly read by userspace.
The 10,000 interval here counts file completions, deliberately separate
from retirement of a logical GET. It excludes drains and network I/O.

## Reproduce

Run from the project root with CPU placements as in the
[admission protocol](COUNTER-ADMISSION-PLAN.md#reproduce).

```sh
cargo build --locked --release --features lmdb
cargo build --locked --release --example batch_clock
dest=target/retirement-repro
mkdir -p "$dest"
taskset -c 4 target/release/examples/batch_clock >"$dest/clock.csv" 2>"$dest/ring.txt"
python3 scripts/batch_clock_report.py "$dest/clock.csv"
python3 scripts/admission_trace.py --out "$dest/clock-check.json"

run_retire_suite() {
    python3 scripts/server_batch.py --suite "retire-$1" --seed "$2" --repeats "$3" --out "$dest/$1" &&
    python3 scripts/server_batch_report.py "$dest/$1"
}
run_retire_suite smoke 8000 1
run_retire_suite accuracy 8100 4
run_retire_suite load 8200 4
run_retire_suite check 8300 4
run_retire_suite cohort 8400 4
run_retire_suite tight 7300 6
run_retire_suite burst 7500 6
run_retire_suite short 7600 6
run_retire_suite recovery 8500 6
run_retire_suite fixed 8500 6
run_retire_suite validate 8600 4
run_retire_suite response 8700 6
run_retire_suite transfer 8800 6
```

The archived load, burst, tight and short comparisons used the first
100 ms idle lifetime. New runs use the current default when prediction
is enabled. The long-lifetime control in `recovery` and `fixed` selects
the previous behavior explicitly. The binary hash in `environment.json`
identifies each block. The first two clock traces, before and after
adding sparse diagnostics, exercise the ordinary unaudited path.
The current trace script also verifies the midpoint with sparse GETs
and a two-second busy test. The latter allows 16 outstanding GETs
on each of eight connections. It sets the target to one second to
keep the limit open despite the cost of tracing system calls.

The archived records can be verified offline.

```sh
python3 scripts/server_batch_report.py --check results/retirement/*/
python3 -m unittest discover -s scripts -q
```

## Preset check

This separate check uses the standard release build, eight persistent
connections, four client generators, seed 42, a 2 ms client deadline and
one second per phase. Each run uses a fresh default 4,096 × 4 KiB
fixture, a fresh server and no control trace. The spike p99 comes from
the single 450k phase. Compare the same position in the workload for both
server targets. The application lookup check in the example is independent
of these measurements.

For the unpinned settings, run `python3 examples/retire.py` and
`python3 examples/retire.py --target-us 125`. Repeat for six pairs,
reversing the order on even pairs. To reproduce the separate-core runs
on this host, use the two commands below in separate terminals after
building a [fresh fixture](../README.md#try-a-lookup) for each run.
Use available CPUs on distinct physical cores on other systems.

```sh
taskset -c 4 target/release/uring-kv serve target/example --preset retire --clients 8
taskset -c 8,10,12,14 target/release/uring-kv bench --preset retire --rates 20000,450000,20000
```

For the tighter target add `--target-us 125` to `serve`. The first targets
in the eight separate-core pairs were 125, 700, 700, 125, 700, 125, 125
and 700 µs. The second run uses the other target. The saved runs used
ephemeral loopback ports. The commands above use the default port for
convenience. The [CSV and raw records](../results/README.md#retirement-driven-admission)
include both placements.
