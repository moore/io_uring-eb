# Why the prototype trails Redis and LMDB on resident data

**Each GET spends too much CPU checking time and moving a reply through
separate I/O operations.** The surprising part is the clock. On this
machine, reading monotonic time once takes about 1.4 µs. An ordinary hit on
the original path reads it six times. The whole server spends about 20 µs
of CPU per reply. The clock alone can therefore account for roughly 8 µs.
Some of those reads protect deadlines.

We tested a combination that keeps fresh time at the decision points. It
reads into reusable buffers through io_uring, groups ready replies on each
TCP stream, skips a check on an unused pipe and omits two statistics
timestamps. **The original splice path remains the default.**

The [follow-up experiment](ADMISSION.md) moves latency estimation off the
reactor, varies how often the server reads the clock at admission and tests
the resulting limits against fixed caps and independent client deadlines.

## What changed in practice

These [validation runs](results/diagnosis/validation/summary.csv) used one
server CPU, eight persistent connections, 4 KiB values and the same 2 ms
client deadline. Each number is the median **correct, on-time GETs/s**
over three fresh runs. A skipped, dropped, late or rejected GET earns zero.

| Workload | Original | Combined experiment | Redis 8.0.5 | LMDB over TCP |
| --- | ---: | ---: | ---: | ---: |
| Resident, 300k scheduled/s, 1 live GET per stream | 44,885 | 73,361 | 73,118 | 103,873 |
| Resident, 300k scheduled/s, 4 live GETs per stream | 49,250 | **85,897** | 130,159 | 102,910 |
| Resident, 60k scheduled/s, no client cap | 45,171 | **60,000** | 60,000 | 60,000 |
| Resident, 100k scheduled/s, no client cap | 40,823 | **82,352** | 100,000 | 99,990 |
| 512 MiB, cold start, 60k/s, 4 live | 32,771 | **58,351** | — | 37,074 |
| 512 MiB, resident start, 60k/s, 4 live | 47,148 | **60,000** | — | 59,800 |

At four live GETs, throughput rose **74%** and CPU per completed reply fell
from **20.33 to 11.59 µs**. Redis needed 7.67 µs and the LMDB adapter 9.82 µs.
The original ranged from 49,124 to 49,363 timely GETs/s and the combined
experiment from 84,931 to 89,235. An independent [five-run comparison](results/diagnosis/clock/summary.csv)
gave 49,015 and 88,211. The improvement is repeatable here. A gap remains.

The 300k/s workload measures saturated throughput. At four live GETs the
client skipped 83.6% of scheduled starts with the original, 71.4% with the
combined variant, 56.6% with Redis and 65.7% with LMDB. The uncapped rows
send every scheduled request. Neither schedule opens a connection per GET.

## 1. Clock reads cost enough to change the ranking

A normal hit takes a timestamp at admission, dispatch, service start,
before the file read, before starting output and on completion. Service
start and completion are for statistics. The other four affect decisions.
See the [reactor](src/server.rs) and [policy](src/policy.rs).

Three checks point to the same cost.

- **Measure the clock alone.** A [standalone loop](results/diagnosis/clock-cost.csv)
  measured 1.357 µs per `Instant::now()` with one reader and 1.414 µs with
  five after subtracting the empty loop. The host reported `hpet` as its
  clock source. A [separate syscall count](results/diagnosis/clock-trace.txt)
  found 1,004 calls to `clock_gettime` for 1,000 reads plus four timing
  calls. We did not change the host clock. Other machines can have very
  different costs.
- **Add time reads to a simple server.** The [in-memory TCP control](src/socket_probe.rs)
  uses our index and frame format. With zero, two, four and six unused time
  reads, CPU per reply was 8.86, 11.84, 14.58 and 17.68 µs. Six reads cut
  throughput from 113,522 to 56,926 GETs/s. The median paired cost was
  1.46 µs per read across five trials.
- **Remove just two reads from our server.** On the original splice path,
  `--clock policy` took CPU from 20.42 to 17.66 µs and throughput from
  49,015 to 56,535. The paired saving was 1.36 µs per read. Every deadline
  gate still used fresh time. The server stopped measuring hit service
  time and late completions. The client continued to verify every reply and
  measure lateness independently.

![Adding and removing timestamp reads changes CPU per reply and timely throughput](results/diagnosis/clock/clock.svg)

The orange bars are **diagnostic only**. `--clock turn` reuses the first
timestamp after a poll and can start work that expired during I/O. Its
162,480 GETs/s with batching would overstate what we achieved under the
original deadline rules. We excluded it from the recommendations.

### Do the other servers read time as often?

In [30 separately traced runs](results/diagnosis/clock-calls.csv), the
original made 5.95 time-related system calls per reply at a window of four.
The combined variant made 3.69, Redis made 2.36 and the LMDB adapter made
zero. Redis also made 3.41 at a window of one. These are observed system
calls, including `gettimeofday` for Redis. The trace cannot see user-space
clock reads that never enter the kernel. We gave traced requests a one-second
budget and used only counts because tracing changes scheduling.

The [LMDB adapter](src/lmdb_baseline.rs) keeps one read transaction per
connection, borrows the mapped value and writes the header and body together.
It has no server-side deadline checks. Redis receives a standard GET without
a deadline. Both answer all requests they receive. The prototype can shed
work at the server.

### A prediction tested against LMDB

We used the earlier LMDB measurement of 9.56 µs of CPU per reply and the
standalone five-reader cost of 1.414 µs per read. Assuming one saturated
CPU, six added calls should reduce throughput to about **55,434 GETs/s**.
We [recorded the prediction](scripts/DIAGNOSIS-PLAN.md#prediction-on-a-different-server)
before changing the adapter.

Five [new trials per mode](results/diagnosis/holdout/summary.csv) used
seeds 142–146, one second of warmup, three seconds of measurement and
**100% hits**. Adding only six unused `Instant::now()` calls to each GET
reduced the adapter from **103,833 to 56,119** timely GETs/s, within 1.3%
of the prediction. The library, read transactions and socket writes stayed
the same. This also held for intermediate counts.

![Measured versus predicted throughput after adding clock reads to the LMDB adapter](results/diagnosis/holdout/prediction.svg)

CPU rose from 9.63 to 17.60 µs per reply. That 7.97 µs change is about
three quarters of the original 10.57 µs gap between the adapter and
our server in these trials. This is an estimate of the scale of the
effect. We cannot remove all six reads while retaining the precise policy.
On the same all-hit workload the original delivered 49,564 GETs/s, the
combined variant 88,089 and Redis 131,297. The result holds when the
client cannot change the mix of hits and misses by skipping starts.

## 2. Each splice involves more work than a warm file read

The [transfer controls](results/diagnosis/core/summary.csv) kept the same
reactor, queue, lookup, framing, deadline checks and statistics. Each row
uses five paired repetitions with four live GETs per stream.

| Change in this reactor | Timely GETs/s | CPU µs/reply |
| --- | ---: | ---: |
| Previous uninstrumented binary | 50,015 | 20.01 |
| Original file → pipe → socket via io_uring | 50,055 | 19.99 |
| Same splices and header, executed directly | 58,843 | 17.02 |
| Buffered ring read, separate header and body sends | 55,649 | 17.99 |
| Buffered ring read, one contiguous send | 60,528 | 16.56 |
| Same buffered operations forced onto workers | 52,071 | 19.19 |
| Direct pread and writev | 60,315 | 16.55 |
| RAM image and writev | 64,202 | 15.69 |

**Worker scheduling matters.** Upstream Linux 7.0 marks splices for
asynchronous execution during [splice preparation](https://github.com/torvalds/linux/blob/v7.0/io_uring/splice.c#L25-L39)
and routes them through the [submission path](https://github.com/torvalds/linux/blob/v7.0/io_uring/io_uring.c#L1753-L1804).
On this Ubuntu kernel, process CPU above the reactor thread's CPU was about
6.81 µs per reply on the original path and effectively zero on the hot
buffered path. This difference includes useful work performed by workers.
Switching both splices to direct execution saved 2.97 µs per reply in paired
trials. Forcing the buffered read and send onto workers via
[`IOSQE_ASYNC`](https://man7.org/linux/man-pages/man2/io_uring_enter.2.html)
cost 2.63 µs. These two interventions make a handoff cost plausible, although
they also change submission and completion behavior.

**Warm file access explains relatively little.** Replacing `pread` with
a RAM image in the same writev path saved only 0.87 µs per reply. Combining
a separate header and body send saved 1.42 µs. These estimates are medians
of within-repetition CPU differences. The interventions interact, so adding
the estimates would double-count some effects.

The [size controls](results/diagnosis/controls/summary.csv) provide another
check. With zero-byte values, the prototype issued no file reads and still
trailed at 77,088 GETs/s versus Redis at 145,082 and LMDB at 125,859.
Going from 512 bytes to 16 KiB changed the original from 50,994 to 49,116.
Fixed costs dominate in this range on this host. The linked chain helped
at one outstanding GET per connection, from 43,344 to 51,778, but still
trailed the buffered path at 57,271 in that closed-loop test.

## 3. Pipelining helps more when replies share a write

In the [output experiments](results/diagnosis/output/summary.csv), the
same buffered ring read followed by one direct nonblocking send achieved
60,499 timely GETs/s. Issuing consecutive sends before rotating connections
fell to 55,824. Grouping complete frames that were already ready into a
single `writev` reached **70,613**. Output calls fell from 1.00 to 0.47 per
reply. The server never waits to fill a batch. Skipping `FIONREAD` on pipes
used only as resource tokens brought that run to 75,820.

The [depth sweep](results/diagnosis/depth/summary.csv) made the distinction
visible. The same in-memory poll server with one live request per stream
delivered about 132k/s with or without grouping. With four live requests,
it delivered 112k/s individually and 250k/s grouped. These [transport
probes](results/diagnosis/socket/summary.csv) use blocking writes, skip
admission and ignore server deadlines. They isolate a mechanism and are
unsuitable as a replacement server.

In the validation runs, Redis rose from 73,118 to 130,159 as the limit
increased from one to four. Redis [INFO write events](https://redis.io/docs/latest/commands/info/)
fell from 1.00 to 0.316 per reply, about **3.17 replies per event**.
Our original still scheduled one output stage per reply. The combined
variant averaged 0.50 writes per reply. Redis events and prototype
operations are different counters, so treat the trend as supporting
evidence. The within-server write experiment is the stronger test.

## Why keep asynchronous reads?

A [cold-start control](results/diagnosis/storage/summary.csv) exposed the
risk of blocking the single reactor. At 60k scheduled GETs/s, synchronous
`pread` plus `writev` fell from 57,016 with a resident file to **5,202**
from a cold start. Buffered ring reads plus grouped writes delivered
50,599 from cold, even with all the original statistics and pipe checks.
The combined variant in validation reached 58,351.

Cold means the private file started at 0% residency, checked with
`mincore`. The file warms through half-second steps at 5k, 15k, 30k, 60k,
60k and 5k/s. The two 60k steps are averaged within a repetition. The
combined variant ended around 54% resident. LMDB's physical file was about
1,027 MiB for 512 MiB of logical values and the packed file was 512 MiB.
The cold result includes differences in layout, cache warming, scheduling
and shedding. Redis was only used as an in-memory reference.

## Recommendation

Start with the **buffered asynchronous read and immediate grouped output**
variant for 4 KiB GETs. Keep the precise policy checks and the independent
client deadline. Make expensive service-time statistics optional or sample
them. Before making this the default, rerun on the deployment CPU and kernel,
including slower readers and larger values. Clock cost is especially
machine-dependent. The current tests support keeping asynchronous reads
when the cache can miss.

The experimental configuration for an existing fixture is

```sh
target/release/uring-kv serve target/example --clients 8 --per-connection 4 \
  --transfer buffer --write-mode direct --writes batch --no-pipe-probe --clock policy
```

The [transfer controls](src/transfer/control.rs) reserve one reusable frame
per slot. The largest frame times the slot count must fit `--outbound`.
This is about 0.75 MiB with 192 slots and 4 KiB values. The original pipe
pool still bounds active transfers. Only a path that puts no bytes in its
pipes may disable the pipe check. A short `writev` advances only the frames
and bytes touched. An expired frame that has not started stops a group.
The [live tests](src/server/live.rs) cover partial headers and bodies,
expiry at output, disconnects and slot reuse. `--clock policy` reports
`service_timed=false`. Do not interpret the omitted timing counters as
zero service time or zero late completions.

## Measurement and reproduction

The archive includes 613 workload trials, of which 27 have extra
profiling timers. The 30 server traces and standalone timing loops are
separate. See the [experiment plan](scripts/DIAGNOSIS-PLAN.md), [runner and mode
definitions](scripts/diagnose.py) and [archive format](results/README.md).
The experiments ran as UID 1000 outside the restricted sandbox on a Ryzen
9 5900HX with Linux 7.0.0-44-generic and ext4 on NVMe. No host tuning or
global cache flush was used. The server was pinned to CPU 4. The generator
used CPUs 8, 10, 12 and 14 on separate physical cores. Storage and
closed-loop window controls used CPU 8 alone. Kernel work can run elsewhere.

- The main load schedules 300k starts/s over eight persistent loopback
  streams, 4,096 resident records, uniformly selected keys and every
  twentieth scheduled GET missing. A reply or timeout releases a live slot.
  A cap changes which requests are actually sent, including the miss mix.
  The client verifies every returned ID, status, length and byte, including
  late responses. Client and server totals reconcile.
- For each trial exclude the first 500 ms, then combine the next three
  500 ms intervals by scheduled start. Compute medians and extrema across
  trials. Seeds 42–46 are paired across modes and order rotates and reverses.
  The separate all-hit check uses longer trials and fresh seeds. The
  uncapped rate test uses one-second phases at 20k, 20k, 60k and 100k/s.
  Some generators fell behind during warmup. After warmup the validation
  suite had no unsent starts. One six-clock TCP probe missed 91 of 450,000
  measured starts. Those starts earned zero.
- CPU time per reply covers the entire trial including warmup and drain.
  We divide process CPU by all completed frames. The prototype and LMDB
  include process startup. Redis uses INFO deltas around the client run.
  The worker estimate subtracts [reactor thread CPU](https://man7.org/linux/man-pages/man2/getrusage.2.html)
  from process CPU. Time spent under the cap or handling drops can affect
  these ratios. Use the steady loads for component comparisons.
- Compare modes within a suite. The executable evolved as controls were
  added. Each directory records its hashes and arguments. The core suite
  also ran the exact [previous binary](results/matched/environment.json).
  Extra operation timers in the [profiling suite](results/diagnosis/profile/summary.csv)
  reduced buffered throughput to 35,269 from 59,765 in the ordinary output
  suite. Those timers motivated the clock tests. They distort the workload
  too much to provide an absolute time breakdown.

Use the [database setup instructions](COMPARISON.md#reproduce) for Redis,
LMDB and CPU selection. Choose fresh output paths. Use a normal Linux user
session that permits io_uring. Run each suite sequentially on an idle host.

```sh
cargo build --locked --release --features lmdb
for suite in core controls output profile storage clock socket depth validation holdout
do
    python3 scripts/diagnose.py --suite "$suite" --cpus 4 8 10 12 14 \
      --out "target/diagnosis/$suite" || exit 1
done
rustc --edition=2024 -O scripts/clock_cost.rs -o target/clock-cost
taskset -c 4,8,10,12,14 target/clock-cost 200000 7 1 2 3 5 > target/diagnosis/clock-cost.csv
strace -f -c -e trace=clock_gettime taskset -c 4 target/clock-cost 1000 1 1
python3 scripts/clock_trace.py --cpus 4 8 --out target/diagnosis/clock-calls.csv
python3 scripts/diagnosis_report.py --clock-cost target/diagnosis/clock-cost.csv target/diagnosis/*/
python3 scripts/diagnosis_plot.py target/diagnosis/clock --holdout target/diagnosis/holdout
```

For a quick run, use `--suite smoke`. The optional `--reference` in the
core suite takes a saved earlier server executable. Omitting it skips only
the historical binary comparison. The clock tracing script uses strace on
its own fresh child processes. The saved CSVs can be rechecked using only
Python, without any live server, ring or tracing permissions.
