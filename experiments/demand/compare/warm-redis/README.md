# Warm uring-kv and Redis under mixed demand

[Explore the measurements](report.html) · [Medians](summary.csv) ·
[Paired comparisons](pairs.csv) · [Trials](trials.csv) ·
[Validation totals](verified.json) · [Reproduce](#reproduce)

**Our `warm` reader with a locked index and page directory delivered
more timely replies and lower p99 than Redis in all 72 matched pairs
from 200k through 1M scheduled GETs/s.** The buffered index without
a directory lost on throughput to Redis in all 120 pairs.
Both versions used identical hybrid record reads. Only the index
configuration changed.

At 700k/s the median paired throughput advantage was **22.8%**, with
136 µs reply p99 versus 1,835 µs for Redis. This configuration used
`--table-policy warm --lsm-index locked --lsm-fences`. It locked
1,056 KiB of indexes and retained a 6,976-byte directory. The record
data was warm in the Linux page cache and remained reclaimable.

**Current defaults.** `--table-policy warm` now selects the locked
index and page directory measured here. To reproduce the original
buffered control, add `--lsm-index buffered --no-lsm-fences`.

## Timely replies and latency

Each cell is **timely GETs/s · percentage of scheduled demand answered
within 2 ms · reply p99 in µs**. These are separate medians. Latency
starts at scheduled arrival and ends at the complete verified reply,
including late replies. Unsent and unanswered requests reduce coverage
and have no answer latency.

| Nominal GETs/s | Warm, locked index + directory | Redis 8.0.5 | Warm, buffered index |
| ---: | ---: | ---: | ---: |
| 20,000 | 19,172 · 98.09% · 402 | 19,286 · 98.24% · 187 | 18,184 · 93.47% · 743 |
| 50,000 | 47,943 · 97.33% · 159 | 46,811 · 95.23% · 174 | 29,197 · 59.33% · 1,481 |
| 100,000 | 96,635 · 99.17% · 135 | 98,008 · 99.46% · 645 | 37,441 · 38.73% · 1,495 |
| 150,000 | 138,952 · 93.94% · 125 | 128,223 · 87.57% · 1,753 | 44,131 · 30.02% · 1,609 |
| 200,000 | 166,235 · 84.58% · 143 | 148,831 · 75.68% · 1,795 | 48,308 · 24.36% · 1,808 |
| 300,000 | 205,941 · 69.80% · 149 | 184,258 · 63.16% · 1,821 | 51,996 · 17.41% · 1,880 |
| 400,000 | 241,601 · 61.63% · 140 | 215,648 · 55.05% · 1,824 | 52,445 · 13.42% · 1,723 |
| 500,000 | 275,990 · 56.16% · 139 | 241,428 · 49.15% · 1,838 | 53,145 · 10.68% · 1,583 |
| 700,000 | 329,190 · 48.00% · 136 | 268,371 · 39.02% · 1,835 | 53,469 · 7.79% · 1,583 |
| 1,000,000 | 359,704 · 36.84% · 148 | 273,677 · 28.16% · 1,845 | 53,520 · 5.41% · 1,574 |

At 20k/s, paired timely throughput was almost identical and Redis had
lower p99 in 10 of 12 runs. At 100k/s, Redis delivered more timely
replies in 11 pairs. Its median within-pair advantage was 286 GETs/s.
The locked-index reader had lower p99 in all 12. At 150k/s, the locked
index delivered more timely replies in 11 pairs.

At 200k/s the two services handled similar traffic between bursts.
During bursts the difference grew. Here are the pooled timely rates
in full 1 ms intervals from the [state breakdown](periods.csv).

| Nominal GETs/s | State | Warm, locked index + directory | Redis | Warm, buffered index |
| ---: | --- | ---: | ---: | ---: |
| 200,000 | Between bursts | 99,989 | 98,768 | 44,042 |
| 200,000 | During burst | 371,618 | 293,587 | 52,248 |
| 700,000 | Between bursts | 317,529 | 264,151 | 53,601 |
| 700,000 | During burst | 362,819 | 282,335 | 53,403 |
| 1,000,000 | Between bursts | 361,246 | 272,258 | 52,857 |
| 1,000,000 | During burst | 358,071 | 275,133 | 52,877 |

## What limits the comparison

**The workload generator missed demand at high rates.** At 700k/s, the
generator was too late to launch 52.26% of all scheduled GETs against
the locked index. Against Redis, 24.70% were too late and the client
held back another 36.29%, mostly because its send windows were full.
Each row below pools all 12 schedules at 700k/s. The last column covers
GETs sent but late or unanswered.

| Configuration | Timely | Held back | Generator late | Missed deadline after send |
| --- | ---: | ---: | ---: | ---: |
| Warm, locked index + directory | 47.42% | 0.30% | 52.26% | 0.02% |
| Redis | 38.85% | 36.29% | 24.70% | 0.16% |
| Warm, buffered index | 7.71% | 92.02% | 0.03% | 0.23% |

**A fast p99 can hide client backoff.** At 100k/s on seed 60103 the
locked index answered 90.45% of demand on time with a 252 µs p99.
Backoff skipped 14,838 opportunities, including 12,123 in the first
250 ms of measurement. All trials are included.

**The index configuration changes the amount of work per GET.**
At 700k/s, the buffered control submitted a median 24.38 file read
operations per completed GET across both phases. The locked index
and directory reduced that to 0.051, all for whole-record reads.
The query thread used about one CPU in both cases. The five server
threads together used 2.00 CPUs with buffered indexes and 4.87 with
locked indexes. Redis used 4.85. The comparison varies locking and
the directory together and cannot isolate their individual effects.

Across 360 trials the clients verified 94,821,298 replies during
measurement. The checks found no storage reads charged to the sampled
server processes and no major faults on the sampled query or Redis
main threads. The highest throughput here describes this complete
loopback setup. Estimating isolated server capacity would require
additional generator headroom.

[Machine and binary identities](machine.json) ·
[Complete saved measurements](measurements.jsonl.xz)

## What was held constant

**Workload.** The [combined model](../../../../docs/demand.md) adds bursts to a
steady Poisson background. With a nominal mean of 200k GETs/s, the
quiet rate is 100k/s and the burst rate is 500k/s. Quiet intervals
average 15 ms and bursts 5 ms. All streams see the same burst state.
An independent uniform draw chooses one of 128 persistent TCP clients
per opportunity. This is synthetic traffic on one machine.

**Data.** Both databases serve the same 65,536 eight-byte binary keys
and 4,096-byte values, a 256 MiB value set. Each stream schedules a
miss once per 20 opportunities, staggered by stream. Skipping a GET
does not change future keys. Each client checks the status and full
payload. Both hits and correct misses count. Measured traffic is
read-only. Redis persistence is disabled.

**Warmth.** Before driving each fresh uring-kv process, the runner
reads the entire eight-run snapshot and checks all 66,057 pages with
`mincore`. Both configurations use `--table-policy warm`. Each server
learns its own record history from traffic, so a candidate's first
visit still needs one buffered read even on a fully cached file.
The locked arm keeps the page directory. The buffered control omits
it. Both configurations leave record pages unlocked.
Each fresh Redis process acknowledges all 65,536 SETs before warmup.
We check Redis's process ID, key count, GET totals and evictions.

**Placement.** Native Linux loopback on a Ryzen 9 5900HX, eight
physical cores and 16 logical CPUs. The receiver uses CPU 0, the
query worker 2 and the three writers 4, 6 and 8. Redis 8.0.5 uses
`--io-threads 5` with its main thread on 2 and four helpers on 0, 4,
6 and 8. The six generator threads share the three remaining physical
cores on CPUs 10, 12, 14, 11, 13 and 15. The CPU percentages come
from `/proc` scheduler counters over approximately 1.9 s within the
measurement phase. They include polling. No KVM or eBPF was used.

**Timing.** Each trial has 2 s of warmup followed immediately by 2 s
at the same mean with the client state preserved. Only the second
phase contributes to the main comparison. The generator sends at most
one GET per write, allows up to 16 outstanding per stream with no
shared ceiling, and skips arrivals more than 50 µs late. Both
clients use the same adaptive window, pacing and 2 ms deadline. The
uring-kv server uses a 700 µs mean admission target. Redis processes
GETs without a server deadline. Each GET uses the native protocol
for its database, including the client's ordered ID tracking for RESP.

**Pairing.** Arrival seeds 60100–60111 each run at ten nominal
loads. The key and backoff seed is 42. Each group of three trials
runs consecutively, one server at a time. Load order is shuffled per
seed. Every permutation of the three configurations runs twice per
load. The runner checks the schedule fingerprint, per-stream offers
and 1 ms bins across each group. The same schedule identities also
appear in the earlier [lower](../trials.csv) and [higher](../high/trials.csv)
load experiments. Only new native timings enter these results.

**Reading the figures.** Each point is a median of 12 runs. Each p99
is computed within a run before taking that median. The paired ratios
divide the two throughputs for each schedule before taking the median.
The [period table](periods.csv) pools arrival bins by burst state,
keeping transition bins separate. The [trial table](trials.csv) includes
dispatch-to-reply latency, generator misses, window suppression,
unanswered GETs and late replies. Fields prefixed `run_` include warmup.
A high on-time fraction among sent GETs can coexist with low coverage
of scheduled demand.

## What does the page directory change?

In a [separate set of 24 matched pairs](fences.csv), both arms locked
the same 1,056 KiB of index pages. One used `--table-policy warm`
alone. The other added `--no-lsm-fences`. With the directory, the median
number of index pages visited per GET fell from **24.05 to 4.27**.
Every file read in both arms was for a record. The directory saved
in-memory search work at a cost of 6,976 bytes of heap.

| Scheduled GETs/s | Directory on, timely GETs/s | Off, timely GETs/s | Median paired change | On, reply p99 | Off, reply p99 |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 20,000 | 19,304 | 19,224 | −0.03% | 442 µs | 469 µs |
| 200,000 | 167,862 | 167,944 | −0.13% | 148 µs | 164 µs |
| 700,000 | 332,874 | 333,556 | −0.29% | 140 µs | 142 µs |

The directory reduced page visits in every pair. Timely throughput
rose in eight pairs and fell in sixteen. The largest change in the
median paired rate was under 0.3%. At 200k/s, reply p99 improved in
six of eight pairs. At 700k/s it improved in three. These measurements
support a smaller search bound at low memory cost. They give little
evidence of a throughput gain once the indexes are locked.

The [runner](fences.py) uses the same native setup, fixture, traffic
and two-second phases described above. It replays seeds 60100–60107
at all three rates, alternating which arm runs first by seed. Each
rate and p99 column is a median of eight runs. Paired change uses
the median of the eight within-seed throughput ratios. The page count
is the median of each run's page visits divided by completed GETs,
including warmup. These 48 trials are separate from the Redis comparison.

## Reproduce

Run from the repository root. Checking the saved data takes Python
3.11+ and no running server. The optional Node check exercises every
load and metric in the offline report.

```sh
lab=experiments/demand/compare/warm-redis
replay=$(mktemp -d)/tables
python3 -B "$lab/results.py" "$lab/measurements.jsonl.xz" "$replay"
for f in trials.csv pairs.csv summary.csv periods.csv machine.json verified.json report.html
do
    cmp "$lab/$f" "$replay/$f"
done
node "$lab/check-report.mjs" "$replay/report.html"
```

For fresh measurements, use the CPU layout above with loopback,
io_uring, at least 1,056 KiB of available memlock, an offline Cargo
cache and the [Redis 8.0.5 tools](../REPRODUCE.md) under
`target/redis-bin/extracted/usr`. The build uses the working tree for
both clients and applies the [RESP adapter](../resp.patch) only to a
temporary copy. Choose a fresh output tag and directory.

```sh
lab=experiments/demand/compare/warm-redis
work=target/demand-comparison/warm-redis
bash "$lab/build.sh"
python3 -B "$lab/measure.py" pilot --smoke
python3 -B "$lab/fences.py" "$work/directory" "$work/fences.csv"
python3 -B "$lab/measure.py" head_to_head
python3 -B "$lab/results.py" "$work/head_to_head" "$work/results" --archive --replay
node "$lab/check-report.mjs" "$work/results/report.html"
```

`--replay` regenerates the demand schedule with a single worker and
no sockets. `--resume` on the measurement command continues an
interrupted plan after validating existing trials and machine
metadata. The runner starts private loopback servers on temporary
ports and discards their data when finished.
