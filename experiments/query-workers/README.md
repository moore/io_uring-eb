# How many query workers does one receiver need?

[Offline charts](report.html) · [Server design](../../DESIGN.md#bounded-resources) ·
[Thread placement](../../docs/autotuning.md#cpu-placement)

**Keep one query worker and three writers for the default warm
reader on this host.** A second query worker paid off when index
access needed buffered reads. With the default locked indexes, adding
a query worker scarcely moved timely throughput at the two higher
rates. Moving a writer to queries hurt tail latency when we drove
the server harder with six generators.

**The receiver is worth watching.** At 331k timely GETs/s it used
99% of a core with adaptive polling and 75% when it parked immediately.
The next scaling test should raise the actual wire rate and check
whether time accumulates before admission, especially during bursts.
These measurements alone do not establish a need for a second receiver.

## What did a second query worker buy?

Each cell shows **thousands of timely replies/s · reply p99 in µs**.
Each column uses the same six arrival schedules per row. The first
two layouts both use five physical server cores. The third uses six.
Both index policies keep the page directory.

| Index | Nominal GETs/s | 1 × 1 × 3 | 1 × 2 × 2 | 1 × 2 × 3 |
| --- | ---: | ---: | ---: | ---: |
| Locked | 100k | 91.8 · 296 | 94.5 · 176 | 94.8 · 254 |
| Locked | 200k | 140.1 · 146 | 139.6 · 177 | 140.4 · 164 |
| Locked | 400k | 206.3 · 131 | 205.5 · 136 | 205.3 · 123 |
| Buffered | 100k | 89.7 · 661 | 94.9 · 171 | 95.0 · 136 |
| Buffered | 200k | 133.2 · 1,067 | 140.0 · 176 | 140.3 · 180 |
| Buffered | 400k | 197.2 · 1,119 | 205.6 · 154 | 205.7 · 146 |

**Buffered indexes.** Both two-query layouts raised timely throughput
and lowered p99 in every matched comparison against one worker
(18 of 18 schedules for each layout). At 400k nominal, moving CPU 8
from sending to lookup improved paired throughput by 4.1% and
cut p99 by 973 µs. The p99 measured from wire start also fell,
from 1,075 µs to 113 µs. The client skipped fewer arrivals due to
its own backoff, windows or latency checks (8.4% to roughly zero).
Generator lag rose from 42.5% to 49.1% as the client handled more
replies. Both effects matter when interpreting a modest throughput gain.

**Locked indexes.** With three writers the paired throughput change
from adding a CPU for queries was +0.1% at 200k and −0.2% at 400k.
With two writers the corresponding changes were −0.2% and −0.5%.
At 100k both two-query layouts gained under 1% in the paired median.
The table uses separate medians for each column. A slow run can move
those more than the paired comparison. At 400k the six paired changes
for the six-core layout ranged from −16% to +15%.

**Why the difference?** At 400k nominal, the buffered reader issued
4.45 file operations per completed GET with one worker, including
warmup. With locked indexes it issued 0.17. The second worker split
the buffered searches almost evenly. The busier worker handled just
0.3% more GETs than the mean. It still took 4.44 file operations per
GET across both workers. This is consistent with parallelizing
submission and completion work. With the smaller amount of lookup
work left by locked indexes the generators could already struggle to
keep up. The four generators used nearly all four hardware threads
on their two cores.

[All medians](results/summary.csv) · [Paired differences](results/pairs.csv) ·
[Thread samples](results/roles.csv) · [Trial metrics](results/trials.csv)

## Is the receiver out of CPU?

At 700k scheduled GETs/s with six generators, changing only receiver
polling brought its median CPU time from 99% to 75% with three
writers. Over the four matched schedules the median goodput change
was −0.02%. With two writers the receiver still used 82% when it
parked immediately. Neither result shows how much it could handle
during the busiest burst.

| 700k nominal, locked | Receiver idle policy | Timely GETs/s | Reply p99 | Receiver CPU | Busiest query | Busiest writer | Generator late |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 × 1 × 3, mixed | Adaptive | 331,295 | 140 µs | 99% | 100% | 97% | 53% |
| 1 × 1 × 3, mixed | Park | 331,797 | 162 µs | 75% | 99% | 97% | 53% |
| 1 × 2 × 2, mixed | Adaptive | 334,830 | 389 µs | 98% | 94% | 99% | 51% |
| 1 × 2 × 2, mixed | Park | 333,207 | 363 µs | 82% | 96% | 99% | 52% |
| 1 × 1 × 3, misses | Adaptive | 365,845 | 120 µs | 99% | 99% | 95% | 48% |
| 1 × 1 × 3, misses | Park | 365,518 | 168 µs | 78% | 98% | 95% | 48% |
| 1 × 2 × 2, misses | Adaptive | 368,226 | 388 µs | 98% | 94% | 99% | 48% |
| 1 × 2 × 2, misses | Park | 367,996 | 365 µs | 84% | 91% | 99% | 48% |

The receiver made 4.1 idle checks per received GET with one query
worker and adaptive polling on mixed traffic. That fell to zero with
parking. Parking also changes wakeups and queue timing, so the CPU
difference is an estimate of the net effect. Other workers continued
polling in this test. Their high CPU numbers alone cannot tell us
which one would saturate first.

On mixed traffic the two-query layout gained a median 1.1% in paired
goodput but had worse p99 in all four pairs. Keep the outlier in view.
With arrival seed 60102 it returned 260,069 timely GETs against
334,120 on one query worker. In the 100 ms starting 200 ms into
measurement it had 738 late and 1,087 unanswered GETs. The following
100 ms had just 2,150 sends from 50,621 scheduled arrivals. Over the
whole measured second client backoff alone suppressed 149,714
opportunities. The bins show how a short disruption can affect a
much longer interval. They cannot identify the cause of the disruption.

[Trial counts and latency](receiver/trials.csv) ·
[Matched comparisons](receiver/pairs.csv) ·
[Individual threads](receiver/role_summary.csv)

### What happens if every stage parks immediately?

With four generators, locked indexes and 400k nominal, disabling all
idle polling on 1 × 1 × 3 brought receiver CPU from 96% to 62% and
query CPU from 95% to 62%. Goodput moved from 205.8k to 203.4k/s
and reply p99 rose from 140 to 223 µs. On 1 × 2 × 3 receiver CPU
fell from 97% to 66%, with 206.0k versus 205.8k timely replies/s.
The busiest writer still used about 63% with polling off.

The buffered comparison at 200k nominal also helps distinguish
polling from search work. With all polling off, a single query worker
still used 84% of a CPU and p99 was 1,142 µs. With two workers the
busier one used 69% of a CPU and p99 was 193 µs. The improvement in
tail latency survived this control.

## Did a third query worker help?

With three writers and two generator threads, adding a third query
worker to two improved median paired goodput by 0.1–0.3% across all
four conditions. At 200k nominal with buffered indexes, the busiest
query worker fell from 84% to 69% CPU and reply p99 fell from 189 µs
to 149 µs. The generator on a single physical core skipped about 49%
of arrivals. The work did spread out, but to discover the value of
the seventh server core we need more generator capacity.

## What changed

`1 × M × K` means one receiver, M independent query workers and K
socket writers. The receiver owns the admission window and chooses
a worker for each GET. Query workers can finish in any order. Each
socket has a single writer from accept through close. Partial writes
continue on that writer, and payload buffers return to the worker
that allocated them. See [routing](../../src/server/routing.rs) and
[queue ownership](../../DESIGN.md#bounded-resources).

A single stream can use several query cores. A slow socket can still
put pressure on one writer, and several slow peers can consume all
admission credits. The server does not migrate outstanding jobs or
live sockets. The default remains one query worker.

## Experiment

All throughput runs used native Linux loopback on a Ryzen 9 5900HX
with eight physical cores and two hardware threads per core. Linux
was 7.3.0-27-generic with HPET as the clock source and the powersave
governor. These details matter for a timing-intensive generator. Each
service thread was pinned to a different physical core before
readiness. Each pair of generators shared one physical core. The harness checked
the actual CPU masks. It ran one server and client at a time.

| Configuration | Receiver | Queries | Writers | Server cores |
| --- | ---: | --- | --- | ---: |
| 1 × 1 × 3 | 0 | 2 | 4, 6, 8 | 5 |
| 1 × 2 × 2 | 0 | 2, 8 | 4, 6 | 5 |
| 1 × 2 × 3 | 0 | 2, 10 | 4, 6, 8 | 6 |
| 1 × 3 × 3 | 0 | 2, 10, 12 | 4, 6, 8 | 7 |

To reproduce the six-core layout directly, specify the CPU IDs for
each role. The query and writer counts follow from the lists.

```sh
target/release/uring-kv serve snapshot.lsm --table-policy warm \
  --receiver-cpu 0 --query-cpus 2,10 --writer-cpus 4,6,8
```

The archived runs used the earlier positional syntax. The runner
now passes the equivalent role options and verifies the same thread
masks and startup fields.

**Main comparison.** Four generators on 12, 14, 13, 15. The first
three configurations each saw the same six schedules, using all six
orders per index and nominal rate. Moving CPU 8 from sending to lookup
holds the server core count fixed. Adding CPU 10 keeps all three
writers. The single-worker reference uses the same build.

**Scaling.** Two generators on 14 and 15 leave room for a third query
worker. Hold all three writers fixed. Compare only within this group
because the generators have just one physical core.

**Polling.** Four generators as in the main comparison. Compare one
and two query workers with three writers, each with adaptive polling
and with all idle polls disabled. Both variants use the same
`tuning-lab` build. Turning off active waits changes how often threads
have to wake each other. CPU here includes that extra work.

**Receiver diagnostic.** Six generators on 10, 12, 14, 11, 13, 15.
Compare the two five-core layouts at 700k scheduled GETs/s. Repeat
with only receiver polling disabled (`--receive-polls 0`), leaving
query and writer policies adaptive. A second workload changes all
keys to out-of-range misses. This removes candidate reads, bulk
response bytes and client payload verification together. Both
four-way comparisons use four balanced orders per workload.

### Workload and accounting

* Each fresh process opens the same immutable eight-run snapshot as
  the [warm Redis comparison](../demand/compare/warm-redis/README.md).
  There are 65,536 numeric keys with 4 KiB values. The runner primes
  the file and checks that all 66,057 pages are resident. Both variants
  use Rust `--table-policy warm` with the page directory enabled.
  The default locks 1,056 KiB of indexes. The buffered control reads
  index pages via io_uring. Both learn which records can use mmap
  during the run. The server must report zero storage read bytes
  during the sampled interval and workers must have no major faults.
* The [combined arrival model](../../docs/demand.md) adds bursts to a
  Poisson background. All 128 persistent streams see the same burst
  state. Demand is half the named rate during quiet periods and 2.5
  times the named rate during bursts. Mean durations are 15 ms and
  5 ms respectively. Actual counts vary by seed. Each opportunity
  selects a stream uniformly, with one miss per 20 opportunities
  per stream except in the miss-only control.
* The client can have up to 16 live GETs per stream and sends one per
  write. It skips arrivals more than 50 µs behind schedule. These
  arrivals never reach the server. Client backoff and full windows
  are counted separately. The server targets 700 µs average residence.
* Each trial has one second of warmup followed by one measured second
  at the same rate. Goodput counts verified hits and misses completed
  within 2 ms of scheduled arrival. Reply p99 covers every answered
  GET from scheduled arrival, **including late replies**. A refused
  request gets no reply and contributes no latency sample. We verify
  that every admitted GET completed and the client received all of
  those replies. The CSVs also include time from wire start to reply.
* Client metrics describe the measured phase. Thread CPU is scheduler
  runtime from `/proc` over roughly the middle 900 ms of that phase.
  100% is one logical CPU and includes polling and kernel execution
  charged to the thread. It excludes work charged elsewhere. Fields
  beginning with `run_` include warmup and shutdown. Rates and p99s
  are medians over runs. Paired changes compare matching arrival seeds
  before taking the median. Medians of separate columns do not
  necessarily add up or reproduce the paired differences.

## Reproduce and inspect

Only the final build is included here. We repeated the 228-trial
comparison after tightening memory ordering on wakeup disarm. The
preliminary measurements are excluded. The 32 receiver trials used
the same final binaries as the repeat. Across both groups the client
verified 76,712,919 replies including warmup. KVM was used separately
for cold eBPF correctness checks.

The [main measurements](results/) and [receiver measurements](receiver/)
include compressed raw observations, machine and executable hashes,
per-trial metrics, per-thread samples, medians and paired differences.
The [validator](results.py) checks client bins against the arrival
schedule, server admission, publication, retirement, payload bytes,
per-worker counters, mappings, CPU placement and file I/O totals.

Run from the repository root. Regeneration from the saved archives
requires Python 3.10+ and fresh output directories. Add `--replay`
after building to regenerate schedules with a single generator.

```sh
dir=experiments/query-workers
python3 -B "$dir/results.py" "$dir/results/measurements.jsonl.xz" target/check-workers
python3 -B "$dir/results.py" "$dir/receiver/measurements.jsonl.xz" target/check-rx --receiver
```

Fresh measurements need the stated CPU topology, enough lockable
memory, loopback TCP and io_uring. Review the CPU maps before using
the scripts on a different host. Run the sweeps sequentially.

```sh
dir=experiments/query-workers
out=target/query-workers
bash "$dir/build.sh"
python3 -B "$dir/measure.py" "$out/main-new"
python3 -B "$dir/measure.py" "$out/rx-new" --receiver
python3 -B "$dir/results.py" "$out/main-new" "$out/main-results" --archive --replay
python3 -B "$dir/results.py" "$out/rx-new" "$out/rx-results" --receiver --archive --replay
python3 -B "$dir/report.py" --results "$out/main-results" --receiver "$out/rx-results" --output "$out/report.html"
```
