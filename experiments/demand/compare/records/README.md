# One population per candidate or two buffered reads?

**On this warm snapshot, repeating `MADV_POPULATE_READ` on every
candidate was slower than the original two reads in all 48 pairs.**
Linux handed every population to an `io-wq` worker. The ordinary reads
completed without that extra queue. Remembering which records had
already been populated made repeated lookups faster, with a risk of
blocking after eviction.

**Archive.** The server used `--lsm-records reuse` by default during
this comparison. The [current policies](../../../../docs/lsm.md#choose-the-lsm-reader)
replace this selector. Use the [archived build](../REPRODUCE.md#native-record-comparison)
to reproduce earlier results. The [single buffered read](#can-an-ordinary-read-fetch-the-whole-candidate)
here uses a fixed-size benchmark fixture.

The [first-read follow-up](hybrid/README.md) tests a buffered whole
read on first access and mapped loads on repeats. It separates startup
from later traffic and measures three passes over the same keys.

The [native follow-up](native/README.md) compares both strategies
with direct mmap. It varies the fraction of records absent from the
Linux page cache and measures the effect on other clients.

[Release trials](trials.csv) · [Medians](summary.csv) ·
[Paired differences](pairs.csv) · [Queue events](trace.csv) ·
[Reproduce](../REPRODUCE.md#compare-whole-record-access)

## Release server

All runs use `--lsm-index locked --lsm-fences`. Only
[`--lsm-records`](../../../../docs/lsm.md#rust-record-options) changes.

- `read` is the original baseline. After a prefix match, read 264 bytes into key
  scratch space, then read the matching 4 KiB value into the response.
- `populate` submits one ring request covering the 4,112-byte candidate.
  On completion, check the full key in the mapping and copy the value.
- `reuse` does that on first access. A successful completion sets one
  bit for that table and row. A later probe goes directly to the mapping.

Each cell gives **timely GETs/s · percentage of scheduled demand served
within 2 ms · answer p99 in µs**. Each number is the median across 12
schedules. Hits and correct misses both count. Latency runs from
scheduled arrival to a complete reply and includes late answers. Skips
and unanswered requests count against coverage and have no latency.

| Mean GETs/s | `read` | `populate` | `reuse` |
| ---: | ---: | ---: | ---: |
| 100,000 | 98,466 · 99.92% · 166 | 96,995 · 98.77% · 348 | 97,332 · 99.87% · 79 |
| 200,000 | 162,874 · 83.46% · 785 | 150,676 · 76.50% · 1,143 | 182,974 · 92.77% · 131 |
| 700,000 | 328,796 · 47.81% · 778 | 256,071 · 36.40% · 1,136 | 368,875 · 53.45% · 134 |
| 1,000,000 | 357,270 · 36.04% · 781 | 271,745 · 27.46% · 1,142 | 434,211 · 43.99% · 147 |

At 200k/s, `reuse` delivered **11.0% more timely replies** than `read`
in the median within-seed comparison and reduced p99 by 653 µs. It
beat both alternatives on both measures in all 12 pairs at each of
200k, 700k and 1M/s. At 100k/s, `reuse` improved p99 in 11 of 12
pairs with essentially unchanged paired throughput. Its single slower
run remains in the summary. Actual arrival counts vary by seed, so
subtracting the column medians can give a different answer.

**The high rates test overload.** At 700k/s the generator missed its
50 µs launch allowance on 46.46% of scheduled arrivals with `reuse`,
19.28% with `read` and 15.72% with `populate`. At 1M/s it missed 55.43%
with `reuse`. This limits how much work the server receives. The
434k/s result measures timely responses for the entire setup. It does
not establish the server's peak capacity.

### Counting operations and kernel entries separately

One operation means one submission queue entry. The query worker can
submit several entries in one call. At 100k/s, population cut calls
per hit from 0.897 to 0.438, but p99 more than doubled. At 700k/s,
ordinary reads grouped more work into each call and the call counts
reversed. This is measured batching in the full server, with a fresh
admission and load-control history for every trial.

| At 700k/s, including warmup | Operations per hit | Operations per submit call | Submit calls per hit |
| --- | ---: | ---: | ---: |
| `read` | 2 | 10.16 | 0.197 |
| `populate` | 1 | 3.27 | 0.306 |
| `reuse` | 0.049 | 1.85 | 0.026 |

These are medians of per-run ratios. The numerator for operations is
`run_file_sqes + run_populates`. Submit calls are `run_ring_enters`,
which counts file-ring submissions separately from socket writes,
waits and worker handoffs. The reuse fraction across warmup and
measurement rose from 82.35% at 100k/s to 95.82% at 1M/s as more hits
shared a fixed set of records. The two CPU samples saw no increase in
major faults in any release run. One `populate` run (100k/s, seed 60101)
changed worker sets between samples and may undercount worker CPU.

## Why the kernel queues warm work

Both operations use the application's submission and completion queues.
There is an additional queue inside Linux. A regular buffered read
can complete as the kernel processes the submission, when the data is
already cached and the read would not block. For memory advice,
Linux sets `REQ_F_FORCE_ASYNC` when preparing the request.
[Linux `io_madvise_prep`](https://codebrowser.dev/linux/linux/io_uring/advise.c.html#44)
and the [`IOSQE_ASYNC` documentation](https://man7.org/linux/man-pages/man3/io_uring_sqe_set_flags.3.html)
explain the difference.

The worker executes the population before reporting completion.
A successful `MADV_POPULATE_READ` means the requested pages have had
readable page table entries at least once. Our record mapping is unlocked.
A later load can still fault after reclamation. See the
[Linux `madvise(2)` manual](https://man7.org/linux/man-pages/man2/madvise.2.html).

The guest counted kernel `io_uring_queue_async_work` events by opcode in a
[separate guest boot](trace.csv). The trace covers warmup and
measurement and had zero dropped events. Absolute hit counts differ
because the clients respond to backpressure. The useful comparison
is how many of each path's operations became worker jobs.

| Release mode | Verified hits | Read submissions | Advice submissions | Jobs queued to `io-wq` |
| --- | ---: | ---: | ---: | ---: |
| `read` | 1,132,615 | 2,265,230 | 0 | 0 |
| `populate` | 835,605 | 0 | 835,605 | 835,605 |
| `reuse` | 1,330,564 | 0 | 65,549 | 65,549 |

The `reuse` trace had 1,265,015 probes that skipped population.
Simultaneous first probes of the same record can both issue advice
before either completes. This explains how the submission count can
exceed 65,536 unique keys. One population covers the record header,
the complete key and the value. Its completion reports a status.
The query thread still copies the selected value into the writer's
pooled frame.

## Change only the dispatch decision

The [diagnostic build](../dispatch.patch) adds three controls in a
temporary source copy. `forced` sets `IOSQE_ASYNC` on just the initial
key read in an otherwise ordinary two-read hit. `inline` calls
`madvise(2)` on the query thread with the same range and advice as
`populate`. `direct` uses the mapped bytes immediately. These last two
can block the query thread on a cache miss. They are experimental
controls and are absent from the server CLI.

The [control trace](dispatch/trace.csv) counted **710,970** worker
jobs for 710,970 forced keys out of 1,421,940 reads. The standard
reader queued zero of 2,398,852 reads. Population queued all 915,466
advice requests. The inline and direct controls produced no worker
jobs. The traced boots are excluded from the timing results.

At **700k/s**, forcing just the key read off the query thread cost
**30.4%** of timely replies in the median paired comparison. It lost
in all ten pairs. Issuing the same population on the ring instead of
calling `madvise` directly cost **29.5%**, again in ten of ten pairs.
The two controls move the work in opposite directions and support the
same explanation. Neither gives a precise time spent waiting in a queue.

| Control | 100k/s · timely/s · p99 µs | 700k/s · timely/s · p99 µs | 700k/s · query CPU | 700k/s · worker CPU |
| --- | ---: | ---: | ---: | ---: |
| Two reads | 97,439 · 165 | 326,638 · 800 | 100.0% | 0 |
| Force only the key read | 91,191 · 1,145 | 225,914 · 1,139 | 73.0% | 26.5% |
| Ring population | 97,890 · 336 | 254,467 · 1,052 | 69.7% | 29.8% |
| Synchronous population | 98,638 · 97 | 361,274 · 1,045 | 99.9% | 0 |
| Direct mapped loads | 98,618 · 75 | 371,141 · 140 | 99.7% | 0 |

The short 100k/s tests occasionally had low coverage. Seed 60109
with synchronous advice served only 75.15% of scheduled demand despite
a 90 µs answer p99. All such trials remain in the summary.

All sampled workers in these 100 controls last ran on CPU 2, where
the query thread was pinned. At 700k/s, the combined CPU median was
99.4% for ring population. Sampling only the application thread would
have suggested spare capacity. A snapshot gives the most recent CPU
at each endpoint. It cannot establish continuous residency or account
for a worker that lived entirely between endpoints.

At 100k/s, synchronous population beat ring population on p99 in all
ten pairs. At 700k/s it won five, despite the throughput advantage in
all ten. The generator missed 41.4% of arrivals with synchronous
population and 46.2% with direct loads at 700k/s. To isolate the
record work from this feedback, the next test removes TCP completely.

[Control medians](dispatch/summary.csv) · [Paired differences](dispatch/pairs.csv) ·
[Individual trials](dispatch/trials.csv)

## Deliver the same 65,536 records without TCP

The [fixed-work test](probe.rs) starts at a known record offset.
Each trial uses the same 65,536 hits in a shuffled order shared by all
methods for that seed. The guest prefaults the mapping and checks 2,048
warmup replies byte for byte. The timed sweep validates each header,
full key and the first and last value bytes. Every method delivers the
full 4 KiB value to a reusable response buffer. There were zero minor
and major faults in all 192 timed sweeps.

Each cell shows **elapsed µs per hit**, the median of eight seeded
sweeps. The batch size is the number of independent hits issued together
before waiting for all completions in that step. The ordinary split
reader waits once for the keys and once for the values. The TCP server
can interleave unrelated work, so these are operation costs in a
controlled loop. They cannot predict a network request's p99.

| Fetch path | 1 hit | 8 hits | 32 hits |
| --- | ---: | ---: | ---: |
| Two ordinary ring reads | 2.67 | 1.55 | 1.48 |
| Two reads, key forced to a worker | 7.82 | 2.73 | 2.22 |
| One whole-record ring read, then copy | 1.64 | 1.02 | 1.01 |
| Ring population, then mapped load | 5.96 | 2.03 | 1.54 |
| Synchronous population, then mapped load | 1.18 | 1.11 | 1.12 |
| Direct mapped load | 0.29 | 0.28 | 0.29 |
| Two reads, key forced to CPU 4 | 12.41 | 3.27 | 2.35 |
| Ring population on CPU 4 | 10.97 | 2.67 | 1.91 |

With one hit in flight, **changing the dispatch path** for the same
population added 4.77 µs per hit in the median pair. **Doing the
population itself** added 0.89 µs over a direct mapped load. Forcing
an ordinary key read onto a worker added 5.14 µs. These differences
include submission, wakeup, scheduling and completion. They do not
isolate any one kernel function.

At 32 hits the extra cost of ring dispatch fell to 0.43 µs per hit,
while synchronous population still cost 0.83 µs over direct access.
Batching spreads some costs across records. It leaves the work of
checking the mapping on every hit. Using a separate idle physical core
for workers increased elapsed cost in all eight pairs at every batch
size on this KVM machine. The query thread waits for the entire batch
here. The result does not rule out useful overlap in other workloads.

[Fixed-work measurements](probe/trials.csv) · [Medians and ranges](probe/summary.csv)

## Can an ordinary read fetch the whole candidate?

The [temporary TCP control](../whole.patch) uses the same validated
record bounds. It issues one 4,112-byte buffered read into reusable
scratch space, checks the complete key, then copies the 4 KiB value
into the existing pooled reply. It never touches the record mapping.
The control relies on this fixture's exact numeric hits and fixed value
sizes. Handling prefix collisions and bounding scratch space for
large values would need separate design before offering it generally.

The [trace](whole/trace.csv) recorded zero worker jobs for 1,291,792 whole-record reads.
In the same boot, 2,419,048 split reads also queued zero jobs. All
857,535 ring populations became worker jobs. All three paths use the
same diagnostic executable. Compare them within this run.

| Mean GETs/s | `read` | `populate` | `whole` |
| ---: | ---: | ---: | ---: |
| 100,000 | 97,381 · 99.92% · 147 | 95,373 · 98.61% · 365 | 98,449 · 99.90% · 94 |
| 200,000 | 172,640 · 87.60% · 801 | 148,134 · 76.11% · 1,180 | 183,415 · 92.94% · 569 |
| 700,000 | 335,296 · 48.99% · 758 | 256,481 · 37.77% · 1,054 | 372,622 · 54.00% · 869 |

The same units apply as in the release table. The three entries in
each cell give timely GETs/s, coverage and answer p99 in µs. The
[paired analysis](whole/pairs.csv) uses 12 schedules per rate.

- At 200k/s, the whole read beat population by 22.3% and split reads
  by 6.3% on timely throughput. Its p99 fell by 625 µs and 239 µs
  respectively. It improved both measures in all 12 comparisons with
  each alternative.
- At 700k/s, it delivered 44.7% more timely replies than population
  and 11.1% more than split reads. Its p99 was 109 µs higher than
  split reads in the median pair. It lost on p99 in 11 of 12 pairs.
  The generator missed 44.64% of scheduled starts for the whole read.
- At 100k/s, the whole read and split reads delivered almost the
  same paired throughput. The whole read improved p99 in all 12 pairs.

The one-read control is worth considering for workloads where a
stale mapping could stall a query. An ordinary read can still require
asynchronous work on a cache miss. These trials give no estimate of
its cost on flash.

[Control trials](whole/trials.csv) · [Medians](whole/summary.csv) ·
[Queue events](whole/trace.csv)

## What the TCP trials measure

The workload matches the [combined-demand comparison](../README.md)
and its [higher rates](../high/README.md). KVM ran Linux
7.3.0-27-generic on a pinned Ryzen 9 5900HX with 16 logical CPUs.
The server used CPU 0 for receive, CPU 2 for queries and CPUs 4, 6, 8
for replies. Six generators used the other three physical cores.
Each of 128 persistent loopback connections had its own send window.
The arrival schedule mixed a continuous Poisson stream with shared
bursts. It switched between half and 2.5 times the nominal mean,
with mean OFF and ON durations of 15 ms and 5 ms.

The RAM-backed ext4 snapshot held 65,536 eight-byte keys in eight
interleaved tables with 4 KiB values. One in twenty scheduled arrivals
per stream targeted an absent key outside the table ranges. The send
rate and realized miss ratio depended on backpressure. The server kept
the 1,056 KiB index locked and used a 6,976-byte directory. Each hit
needed a single candidate. Real keys sharing a prefix can require more.
Each mapped mode used 2,112 bytes of record boundaries and an unlocked
file mapping. `reuse` added 8,192 bytes of history bits.

Each trial starts a fresh server, warms up for two seconds and measures
for two more. Trace and record counters cover both phases. CPU samples
cover about 1.8 seconds inside phase two and include polling. The
comparison balances trial position and predecessor at each rate and
pairs results by arrival seed. Its [checker](../record_stats.py)
reconciles every millisecond and checks all replies against the server
counters. The client verifies the expected hit or miss and the bytes of
each returned value. Different backpressure can change which requests
reach TCP even with identical scheduled demand. These results describe
a warm synthetic workload. They cannot predict cold storage latency.

The [reproduction commands](../REPRODUCE.md#compare-whole-record-access)
regenerate every CSV from the archived guest JSON or rerun the guests.
The archives include machine settings and binary hashes for each boot.
