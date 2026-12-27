# Predicting whether to admit a GET

The [100 ms trial](COUNTER-ADMISSION-PLAN.md) revealed that sampling an
empty server can yield a zero estimate even when many GETs finished.
Test whether a small sample of directly measured residence times fixes
this under light traffic. Separately test whether using the estimate
against each incoming budget saves useful work.

Use the same buffered read, batched direct write, one-entry-per-GET FIFO,
128 ceiling and 32 initial limit throughout. Keep the target at 700 µs
for a 2 ms deadline and 175 µs for 500 µs. The reactor may timestamp a
measured GET at admission and retirement. It never tests its age after
enqueue. Retain client verification and deadline scoring in every run.

## Four combinations

| Label | Source of mean | Admission for a positive wire budget |
| --- | --- | --- |
| `admission` | Endpoint occupancy and exits | Capacity |
| `admission-predict` | Endpoint occupancy and exits | Capacity and budget above forecast |
| `hybrid` | Use measured samples in quiet windows, fall back to endpoints | Capacity |
| `hybrid-predict` | Same hybrid estimate | Capacity and budget above forecast |

The helper still runs every 100 ms. Use pressure and completed busy
periods from real traffic to choose sampling rather than a fixed
rate threshold. Test the whole closed loop with the adaptive client.
Report late answers, rejections and silent drops separately.

## Protocol

Pair arrivals within seed and rotate all four positions. Run one warmup
second before each steady trial. Keep diagnostics out of throughput claims.

- Calibration at 200, 1k, 20k, 60k and 100k GETs/s with a 2 ms deadline.
  Six measured seconds per repetition. Replace `admission-predict` with
  `hybrid-audit`. Time every admission and release in the audit only.
  Reuse the same timestamps for the sampled subset. Compare the absolute
  error of each estimate to the mean of all retirements in the **same
  window**. Record false zeros, sample coverage and clock costs. The audit
  changes load and is a test of estimation within that run.
- Matched 300k and 450k GETs/s at 2 ms. Ten measured seconds per run.
  Check whether sampling backs off and quantify the actual speed cost.
- Tight deadlines at 300k GETs/s. Use eight live and four waiting per
  stream with up to four GETs per client write. Compare the same four
  admission policies and measure the cost of declining short budgets.
- A burst from 20k to 450k for one second and back checks handoff between
  measurement methods. Keep the 32-slot starting limit in all arms.

Count scheduled, fully verified, timely answers as the primary outcome.
A saved read or a reduction in late work is only useful if enough GETs
still finish on time. A comparison between closed loops cannot label
individual rejections as definitively correct or incorrect.

## Checking zero estimates under changing load

The first 100k/s audit showed that pressure could suppress a sample
that was already collected. Use repetitions 1 and 2 for diagnosis and
reserve repetitions 3 and 4 to check the following two alternatives.
This is a replay on the recorded traffic. It does not simulate how a
different admission decision might change future traffic.

1. When both occupancy observations are empty despite exits, use any
   completed probe from that interval, including samples taken just
   before pressure rose. Keep the normal rule for nonempty observations.
2. In addition, when that still leaves a zero with exits, reuse the
   preceding interval's fresh positive estimate once. Never carry a
   value through an idle period or propagate a carried value.

Check error against the all-retirement mean both in the measured
window and **one window ahead**, when the forecast would actually
apply. Preserve the sample limit. Exercise a promising change in
live paired runs before recommending it.

## Follow-up after calibration

At 20k/s one interrupted sample of two GETs averaged 117 µs in a
window whose complete mean was 19 µs. Carrying this value also affected
the following estimate. Try requiring at least eight measurements
(a quarter of the nominal 32) to rescue an empty observation when
the server is busy. Quiet samples can still have just one GET. The
eight-sample threshold was selected after inspecting calibration, so
test it on **new** 20k and 100k schedules with the four calibration arms.
Keep both the original and the revised estimator in the replay.

Also arm direct measurement at startup and after idle, subject to the
same cap. An interval without departures clears the forecast. The
live retirement test checks the first arrival, a refusal based on the
result and recovery when no GETs were admitted for an interval.

## When does the budget comparison change the answer?

The 2 ms calibration schedules seldom triggered the comparison.
Test an additional 125 µs deadline at 100k and 300k/s using the same
client as the 500 µs run. Scale the mean target to 35% of the
deadline, rounded to 44 µs. With shorter deadlines the client can
change how long it waits to fill writes. Compare variants within each
workload. Score late answers and rejections separately even when both
arrive after the deadline. Count saved file reads over the same
process lifetime, including warmup.

Separately audit the estimate under pressure at 300k and 450k/s
offered. This diagnostic measures every retirement, including when
the hybrid selector itself has stopped. Compare the two-boundary
estimate with the within-run reference. Do not extrapolate the
audited service time to the faster normal runs.

## Reproduce

Use the [same host setup](COUNTER-ADMISSION-PLAN.md#reproduce).
Run the suites one at a time on five separate physical cores.
All four arms get the same schedules within each repetition. The
main comparison uses two balanced rotations. The 500 µs, 125 µs
and burst comparisons add the two [retirement policies](RETIREMENT-PLAN.md)
to the same four arms. Run those using that protocol.

```sh
cargo build --locked --release --features lmdb
dest=target/hybrid-repro
mkdir -p "$dest"
python3 scripts/admission_trace.py --out "$dest/clock-check.json"
python3 scripts/server_batch.py --suite hybrid-smoke --seed 7001 --out "$dest/smoke"

run_hybrid_suite() {
    python3 scripts/server_batch.py --suite "hybrid-$1" --seed "$2" --repeats "$3" --out "$dest/$1" &&
    python3 scripts/server_batch_report.py "$dest/$1"
}
run_hybrid_suite calibration 7100 4
run_hybrid_suite validation 7400 4
run_hybrid_suite load 7200 8
run_hybrid_suite pressure 7700 4
```

The original calibration used a build with no interrupted-sample
rescue, no history and no startup probes. The current binary reruns
those workloads with the revised policy. The replay reconstructs both
rules from the measurements available in each trace. It cannot
reconstruct unmeasured GETs. Environment files record binary hashes.

Rebuild and compare the archived tables offline with the following
commands. These need neither io_uring nor a database process.

```sh
python3 scripts/server_batch_report.py --check results/hybrid-admission/*/
python3 -m unittest discover -s scripts -q
```
