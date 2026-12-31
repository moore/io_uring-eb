# Application demand on loopback

[Inspect individual surges](report.html) · [60 measured phases](summary.csv) ·
[Machine](machine.json) · [Model and counters](../../docs/demand.md) ·
[mmap, eBPF and Redis under the same demand in KVM](compare/README.md)

**Question.** Can we generate repeatable independent demand and tell
whether the application, client or test driver accounts for missing work?

**Yes for the schedule. Delivery depends on the load.** At a mean of
100k GETs/s, the median bursty run returned 99.84% of sent requests on time
but only 86.00% of scheduled demand. The source itself missed 9.76% of
opportunities. Use the 50k/s runs to study backpressure with less distortion
from late dispatch. Keep 100k/s and 200k/s for stress and source calibration.

## Matched rates

Each cell is the median of five runs. Percentages are calculated within
each run first. Medians of different columns can come from different
runs, so do not sum the columns. P99 covers verified answers, including
late ones, from scheduled arrival. Unanswered requests have no latency.
The last column is the minimum and maximum timely share over all five seeds.

| Mean/s | Model | Offered/s | Timely/s | Timely / offered | Timely / sent | Generator late | Suppressed | Answer p99 µs | Timely / offered range |
| ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 20,000 | Poisson | 19,972.5 | 19,690.5 | 98.49% | 99.96% | 0.000% | 1.47% | 346.1 | 97.52–98.88% |
| 20,000 | Combined | 19,807.0 | 19,587.5 | 98.72% | 100.00% | 0.002% | 1.27% | 227.4 | 96.01–98.89% |
| 20,000 | Bursty | 19,589.0 | 18,911.0 | 96.13% | 99.92% | 0.000% | 3.79% | 300.8 | 66.40–97.08% |
| 50,000 | Poisson | 49,909.5 | 48,500.5 | 97.18% | 99.84% | 0.002% | 2.68% | 203.3 | 83.01–97.27% |
| 50,000 | Combined | 49,384.0 | 47,509.0 | 96.80% | 99.97% | 0.009% | 3.17% | 158.7 | 81.94–97.22% |
| 50,000 | Bursty | 48,972.5 | 45,808.0 | 93.54% | 99.98% | 0.139% | 6.27% | 155.0 | 87.41–93.88% |
| 100,000 | Poisson | 99,962.5 | 99,807.5 | 99.94% | 99.95% | 0.008% | 0.00% | 83.4 | 97.55–99.99% |
| 100,000 | Combined | 98,877.0 | 98,283.0 | 99.28% | 99.91% | 0.611% | 0.00% | 141.2 | 98.99–99.40% |
| 100,000 | Bursty | 97,726.0 | 84,381.5 | 86.00% | 99.84% | 9.764% | 3.95% | 653.5 | 84.75–86.72% |
| 200,000 | Poisson | 199,840.0 | 199,159.5 | 99.58% | 99.90% | 0.321% | 0.00% | 99.4 | 99.47–99.66% |
| 200,000 | Combined | 197,712.0 | 167,135.5 | 84.32% | 99.73% | 13.495% | 1.77% | 762.4 | 71.32–84.87% |
| 200,000 | Bursty | 195,742.0 | 88,902.5 | 45.50% | 99.71% | 33.692% | 20.42% | 886.6 | 42.29–46.08% |

`suppressed` groups full windows, shared limits, blocked sockets and active
backoff. It excludes budget refusals and late dispatch. See the CSV for
all individual counts. At low rates a long pause can leave many clients
at one slot and extend recovery. The wide ranges matter, especially the
20k/s bursty run with only 66.40% timely. Five repetitions do not establish
a stable tail estimate for production.

## Did the intended pattern reach the socket?

At 100k/s the median dispersion of offered counts in 1 ms bins was 1.00,
69.77 and 279.38 for Poisson, combined and bursty. For starts at the
client socket it was 1.00, 68.36 and 237.90. A Poisson stream should
be near one. The most intense surges were flattened by the generator
and by client feedback. In the 200k/s bursty case the ON rate was 800k/s.
Dispersion fell from 558.49 at the source to 247.79 at dispatch.
These tests cannot establish the server's capacity at that peak.

We replayed each of the 60 schedules offline with a single generator.
All 240,000 millisecond bins, schedule IDs and per-client counts agreed
with the six-thread runs. Across both phases the counts reconciled exactly.

```text
22,467,110 opportunities
  18,409,190 sent
   2,029,272 suppressed
   1,933,283 generator late
      95,365 rejected by the latency estimate
```

## A window assumption worth testing

The [existing client](../../src/client/adaptive.rs) grows the window after
four healthy groups only if the nominal time between a client's requests
is shorter than the deadline. At 128 connections and 50k/s the mean gap
is 2.56 ms, longer than the 2 ms budget. Every stream stayed at one slot
in every 20k/s and 50k/s trial. Growth was possible at 100k/s. This helps
explain why application success can increase as mean demand rises.

That guard assumes regular spacing. Even with constant-rate Poisson
demand at 50k/s, the chance of another arrival on the same connection
within 2 ms is 1 − exp(−2/2.56), about 54%. A window is only full for
the actual request lifetime, so this probability alone cannot predict
suppression.

We ran 15 additional pairs at a mean 50k/s with identical arrival
schedules within each pair. One isolated client build removed only the
`period < deadline` condition. All other growth and loss rules remained
in place. The server binary was identical. Each pair ran in randomized
order. The control measurements here are fresh runs, independent of
the table above. [Paired measurements](window.csv)

| Model | Timely / offered, control → probe | Pairs improved | Median paired change | Full-window skips, control → probe | Answer p99 µs, control → probe |
| --- | ---: | ---: | ---: | ---: | ---: |
| Poisson | 97.97% → 99.86% | 5/5 | +2.02 pp | 1,698 → 37 | 144.1 → 171.9 |
| Combined | 97.29% → 99.80% | 3/5 | +2.42 pp | 2,581 → 12 | 137.7 → 154.2 |
| Bursty | 93.32% → 99.58% | 5/5 | +6.22 pp | 6,305 → 10 | 164.9 → 173.5 |

Each arrow connects medians across runs. The paired change is the median
of per-seed differences in percentage points. Counts cover two seconds.
The probe improved timely coverage in 13 of 15 pairs, with a cost in
latency. In two combined runs coverage fell by 19.26 and 6.35 points.
The probe had 1,156 and 329 timeouts in those phases. The control had
67 and zero. This rules out a uniform win. We left the send policy
unchanged. A future experiment can use observed full-window events
to decide when to allow growth despite a long mean inter-arrival time.

## Method and reproduction

- Linux 7.3.0-27-generic, AMD Ryzen 9 5900HX, HPET clock, 8 physical
  cores and 16 logical CPUs. Local TCP. Server CPUs 0, 2, 4, 6, 8 for
  receive, query and three writers. Six generator threads on CPUs
  10, 12, 14, 11, 13, 15. Both sides share the host.
- Warm immutable Rust LSM with eight overlapping tables, locked indexes,
  a page directory and separate record reads (`--lsm-records read`).
  The fixture has 65,536 numeric keys, 4 KiB values and one scheduled
  miss in 20 per stream. No writes or compactions. 128 TCP clients,
  16-slot ceiling, no shared cap, one GET per write. Server mean target
  700 µs, client deadline 2 ms, maximum launch lag 50 µs.
- Every trial starts a fresh server, then runs two equal-rate 2 s phases.
  The first warms up the client and server. The second supplies all
  rates, latencies and demand counts in the CSV. The two `run_` fields
  cover both phases. Arrival seeds 60100–60104 change timing and routing.
  Key and backoff seed 42 is constant. The order of rates and models
  is shuffled within each seed. No trials were excluded.
- The models use the default mean ON and OFF durations of 5 and 15 ms
  and combined share 0.5. Generator trials used a different set of
  seeds during development. None of these constants comes from a
  production trace. This experiment changes time and client assignment
  while leaving the underlying key distribution and storage policy fixed.

Run from the repository root with loopback, `io_uring`, at least 1,056 KiB
of available locked memory and the indicated CPU IDs. Choose fresh output
paths. Substitute `--server-cpus` and `--client-cpus` for another machine.
Use the archived binary for the split reads in this study. Omitting
`--binary` runs today's `target/release/uring-kv` with `--table-policy warm`,
locked indexes and a page directory. Its hybrid record reads change
the workload on the file ring.

```sh
bash experiments/demand/compare/build.sh --baseline
baseline=target/demand-comparison/bin/baseline
"$baseline" lsm-build target/demand.lsm \
  --tables 8 --records 65536 --bytes 4096
python3 experiments/demand/bench.py target/demand-run --binary "$baseline" --fixture target/demand.lsm
python3 experiments/demand/report.py target/demand-run
```

The [runner](bench.py) saves per-trial compressed JSON with all 1 ms
bins, the server's final counters and the release binary digest. It
checks accounting and affinity before recording each row. The
[report builder](report.py) checks the logs again and embeds the
first 200 measured milliseconds of each trial plus its full measured
summary in the portable report. It reads the versioned report as the
template. No external service or data path is required to view the result.

To reproduce the paired diagnostic, build the alternative in a separate
directory. Both arms use the original server.

```sh
mkdir target/demand-window-source
git archive 9a62a61 Cargo.toml Cargo.lock src lsm-reader | tar -x -C target/demand-window-source
sed -i 's/self.limit < self.ceiling \&\& period < deadline/self.limit < self.ceiling/' \
  target/demand-window-source/src/client/adaptive.rs
cargo build --release --locked --manifest-path target/demand-window-source/Cargo.toml
python3 experiments/demand/bench.py target/demand-window --binary "$baseline" --fixture target/demand.lsm \
  --rates 50000 --window-client target/demand-window-source/target/release/uring-kv
```
