# Why did 4,000 connections have a lower p99?

In the [automatic tuning study](../../docs/tuning-results.md#main-comparison),
the 4,000-connection test sent about as many GETs per second as the
128-connection test. It spread them across more sockets and had an extra
server core and an extra writer. The server estimated about six GETs in
progress on average at 4,000 connections, compared with 24 at 128.
**An open connection can spend most of its time idle.**

| Run group | Server cores | Writers | Sent/s | Sent/s per connection | Reply p99 | Missed deadline |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 128 connections | 4 | 2 | 303,868 | 2,374 | 516 µs | 0.139% |
| 4,000 connections | 5 | 3 | 306,283 | 77 | 70 µs | 1.361% |
| 4,000 repeated with the same binaries and seeds | 5 | 3 | 310,710 | 78 | 70 µs | 0.198% |

The offer was 700,000 GETs/s in total. Each connection had its own
send window. Rates and latencies are medians across eight runs. The last
column divides all late and unanswered GETs by all GETs sent across
the eight measured phases. Each run used 1.2 s of warmup and 1.2 s of
measurement. The server's estimate includes both phases.

## What the 70 µs describes

The eight original reply p99s in seed order were **67, 74, 73, 67,
2,767, 66, 61 and 2,914 µs**. The median of these eight numbers describes
a typical run. It hides two slow runs. Reply latency includes client
pacing and verified late replies. Unanswered GETs have no reply time.

Of 2,878,543 sent GETs, 12,329 came back late and 26,848 went unanswered.
The saved 100 ms summaries establish that at least 32,233 of the
2,851,695 replies took 142.829 µs or longer. That puts the **pooled
reply p99 above 142 µs**. Computing it exactly would require more than
the saved percentiles. The [offline chart](latency.html) shows the
calculation and each original run alongside its repeat.

## Controlling for writers and CPU placement

We kept five physical cores for the server and six generator threads
on the other three physical cores of one Ryzen 9 5900HX. The tests used
Linux loopback, 4 KiB values, 5% missing keys, a 700 µs server mean
target and a 2 ms client deadline. We varied one setting within each
pair of runs. The server could still adapt its other settings.

| Connections | 700k/s offered, two → three writers | 300k/s offered, three writers, free → pinned |
| ---: | ---: | ---: |
| 128 | 442 → 272 µs | 40 → 39 µs |
| 1,024 | 2,007 → 753 µs | 1,983 → 53 µs |
| 4,000 | 1,418 → 651 µs | 60 → 59 µs |

Each column is a separate experiment showing the median reply p99 for
each setting. At 4,000 connections the third writer improved timely
throughput in all eight pairs and p99 in six. Even with three writers,
the original 70 µs was far from guaranteed.

In the placement test Linux could schedule all five server threads
within the same CPU set, or each thread had a designated core. At
1,024 connections, total time the writers spent runnable and waiting
for a CPU fell from 174 to 0.19 ms per second. All eight pairs had a
lower p99 with pinning. At 4,000 the worst run fell from 2,305 to
77 µs. At 128 the missed-deadline fraction rose from 0.078% to 0.214%.
Placement mattered on this machine. The server leaves placement to
Linux by default.

## Inspect or replay the measurements

* [Per-run data](runs.csv) and [grouped results](summary.csv) cover
  64 runs from the original study and 128 follow-up runs.
* [Download the analysis archive](p99-check.zip) for the compressed
  observations, machine settings, scripts and paired comparisons.
  The client was built from `74e4656` and the server from `0662300`.
  The writer and placement comparisons used the `tuning-lab` build.

From the repository root on Linux with Python 3.10 or later, rebuild
the tables and chart in a temporary directory. This uses the recorded
observations and needs no running server.

```sh
out=$(mktemp -d)
python3 -B -m zipfile -e experiments/p99-0662300/p99-check.zip "$out"
(cd "$out" && python3 -B summarize.py && python3 -B view.py)
cmp "$out/summary.csv" experiments/p99-0662300/summary.csv
cmp "$out/runs.csv" experiments/p99-0662300/runs.csv
cmp "$out/latency.html" experiments/p99-0662300/latency.html
```

The archive's README also describes how to collect new trials with
`repeat.sh`. Scheduling and machine load can change the results even
when the binaries and seeds match.
