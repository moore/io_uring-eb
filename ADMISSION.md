# Controlling GET latency from a background thread

This experiment retained individual deadline checks. The
[100 ms admission experiment](COUNTER-ADMISSION.md) reuses the control
rule with a single sample per decision and no timestamps on the reactor.

A single **700 µs mean server target** worked for two paths with very
different capacities. At 150,000 scheduled GETs/s the controller chose
limits averaging 29 GETs for splice and 83 for buffered reads. The
estimated means were **690 and 693 µs**. Both used the same starting
limit of 32 and a separate 2 ms client deadline.

For this host I would use **buffered io_uring reads, grouped writes and
one arrival timestamp per socket read**. When service costs vary, let
the helper choose how many GETs to admit and share the cap across streams.
Keep fresh dispatch, read and output checks. This is an
opt-in experiment. The default remains splice with a fixed per-stream limit.

[Explore the trials offline](results/admission/explore.html) ·
[Compare Redis and LMDB](#matched-database-comparison) ·
[How to run it](#reproduce) · [Measurement plan](scripts/ADMISSION-PLAN.md) ·
[Raw results and field definitions](results/README.md#adaptive-admission)

![On-time throughput, cap and estimated residence as offered load changes](results/admission/sweep/feedback.svg)

## What the limit buys

These are the [five-run sweep](results/admission/sweep/summary.csv) medians
for the one-second peak. Each cell gives **verified on-time GETs/s** and
**p99 in µs among timely replies**. A verified miss counts as a successful
GET. A dropped, late or rejected request earns zero. A short p99 can
therefore coexist with heavy losses. The client sent every scheduled GET
during these peak intervals on eight persistent TCP streams.

| Admission and clock policy | Splice | Buffered reads and grouped writes |
| --- | ---: | ---: |
| 16 per stream | 1,703 / 1,997 | 100,110 / 1,870 |
| 4 per stream | 34,258 / 1,904 | 69,879 / 739 |
| 4 per stream, early drop and rotation | **46,711 / 1,003** | 80,542 / 579 |
| Fixed global 32 | 40,955 / 1,859 | 90,601 / 469 |
| Fixed global 64 | 34,325 / 1,990 | 110,336 / 796 |
| Fixed global 128 | 3,261 / 1,998 | 113,066 / 1,345 |
| Adaptive, fresh arrival | 40,881 / 1,734 | 112,506 / 996 |
| Adaptive, one arrival timestamp per read | 42,242 / 1,719 | **127,340 / 896** |
| Adaptive, last background tick | 43,997 / 1,664 | 129,641 / 948 |
| Adaptive, fresh arrival and attempted refusal replies | 32,878 / 1,622 | 107,296 / 1,034 |

Three effects matter separately.

1. **Declining work early saves CPU.** With four slots per connection,
   admitting no more than four was already possible. Enabling a redundant
   shared ceiling also let us skip the arrival clock on excess requests and
   rotate first access between streams. Those two changes together improved
   both paths before any feedback ran.
2. **Feedback avoids picking one fixed depth for both paths.** A cap of
   128 was competitive on buffered reads and disastrous on splice. A cap
   of 32 kept splice productive but cost about 22k timely buffered GETs/s
   relative to feedback. Four per stream with early drops still beat the
   original adaptive policy on splice. A tuned fixed cap can win.
3. **Sharing arrival time helps most when requests arrive together.**
   With the same controller, buffered throughput rose from 112,506
   (110,902–112,547) to 127,340 (126,136–128,498). That is a 13.2% gain.
   About 15.1% of offered work still timed out. Reusing the background tick
   bought another 1.8% at this deadline, with a substantial short-budget risk.

Explicit refusals use stream and output resources. In the buffered test,
4.72% of starts received a timely refusal and 23.75% timed out. Only
107,296/s completed on time, down from 112,506/s with silent shedding.
For splice the timely refusal rate was 15.13%. The optional rejection
mode allows at most one pending overload reply per stream, only when a
slot and output space are available. It can still drop silently. None of
these overload refusals starts file I/O.

## Does the helper measure the right thing?

A queue can stay short even while a response waits behind other output.
The [precisely timed runs](results/admission/calibration/costs.csv) found
**35 µs waiting in the FIFO versus 694 µs total** for splice. Buffered reads
spent 184 µs in the FIFO versus 684 µs total. A controller watching only
queue time could see plenty of headroom on splice even at saturation.
The helper counts **all admitted but unfinished GETs**, including the queue,
file reads and pending responses. The estimate applies
[Little's law](https://doi.org/10.1287/opre.9.3.383)
to the measured population. Over a finite interval, requests crossing the
window boundary and work missed between samples introduce error.

```text
departures = previous outstanding + new admissions − current outstanding
mean residence in µs ≈ integrated outstanding GETs over time / departures
```

The [reactor](src/server.rs) publishes occupancy and cumulative admissions
in one atomic value. A [helper](src/admission.rs) integrates successive
occupancy samples with a trapezoid, using actual elapsed monotonic time.
Expiry and disconnect count as exits. Work declined before admission and
rejection-only frames are excluded. No wait for the helper, lock or clock
read is needed to publish a change. The server still pays for atomics,
scheduling and the separate deadline decisions.

In the [calibration](results/admission/calibration/runs.csv), precise mode
also timed every completed GET from arrival to completion. Across six
saturated trials, the whole-run estimate and measured mean differed by
less than 5 µs in each trial. The two populations can differ if admitted
work is abandoned. The controller also omits the final partial window.
These comparisons include warmup and drain. The [light-load measurements](#when-sampling-undercounts-short-gets)
show where that agreement breaks down.

The normal helper requested eight samples per 4 ms window. The measured
windows were about 4.5 ms. It used about **1.1% of one CPU** under steady
load on the same CPU as the server. Requesting a 1 ms window produced
roughly 1.5 ms windows at 3.2–3.3% of a CPU. On this host
[one monotonic clock read cost about 1.4 µs](DIAGNOSIS.md#1-clock-reads-cost-enough-to-change-the-ranking).
Machines with cheaper clocks may see smaller gains.

### How much time did we actually save?

In the [steady buffered runs](results/admission/calibration/costs.csv),
the client offered 300,000 requests over two seconds. The following CPU
figures include the helper and all of the server's work, including declines,
divided by completed GETs. The clock counts cover the reactor. Throughput
excludes the first 500 ms of warmup.

| Same 700 µs controller | Reactor clock reads | Server CPU µs per completed GET | On time/s |
| --- | ---: | ---: | ---: |
| Full per-GET timing | 890,257 | 11.88 | 84,992 |
| Fresh policy clocks only | 737,191 | 9.04 | 111,133 |
| One arrival time per read | 659,311 | 7.84 | 128,705 |
| Background arrival time | 622,005 | 7.64 | 131,733 |

Omitting the two statistics timestamps saved 2.84 µs of CPU per completed
GET. That fits the independent clock-cost measurement. Sharing the arrival
timestamp saved a further 1.20 µs. These are end-to-end changes, including
the effect of different queue depths and write grouping. The helper still
took roughly 3,600 samples during the run.

### Varying the target

[Steady trials](results/admission/calibration/summary.csv) used 100k/s on
splice and 150k/s on buffered I/O. Each row uses a fresh arrival timestamp
and omits the two service statistics timestamps. Cells show timely GETs/s
and the worst half-second p99, in µs, then the median across three trials.

| Mean target | Splice | Buffered and grouped |
| ---: | ---: | ---: |
| 300 µs | 44,007 / 610 | 83,432 / 439 |
| 700 µs | 46,994 / 1,799 | 111,133 / 997 |
| 1,100 µs | 43,916 / 1,979 | 110,398 / 1,454 |

Starting the limit at 8 or 128 gave similar steady results. Splice settled
around 33 outstanding slots in both cases, buffered I/O around 83–85.
At 1,100 µs the buffered path approached the configured ceiling of 128.
A mean target controls the cost of accepting more work. It cannot
guarantee a particular tail latency or maximize timely throughput.

## Why the clock still matters

In the [500 µs deadline test](results/admission/short/summary.csv) we set
the mean target to 175 µs. On the 20k/s step, fresh arrival timing delivered
20,000/s on both paths. The previous background tick delivered **16,830/s
buffered and 16,834/s on splice**. Even a nominal 500 µs sampling interval
can already consume the entire budget. The client saw timeouts even
though the server had ample capacity. Shortening the requested window to
1 ms recovered 19,882/s and 20,000/s respectively at higher CPU cost.

At 100k/s, adaptive fresh timing yielded 69,368/s buffered with a timely
p99 of 298 µs. Fixed 32 yielded 86,972/s at 469 µs. The same fixed 32
yielded only 8,340/s on splice, where feedback delivered 37,488/s at
322 µs. **For tight deadlines use fresh arrival timing.**

## What happens when demand or storage changes?

The [storage trials](results/admission/storage/summary.csv) compared a
private 512 MiB file with 0% or 100% initial page residency. The file
warmed through 500 ms steps of 5k, 15k, 30k, 60k, 60k and 5k scheduled
GETs/s. The table averages the two 60k steps within each trial. It shows
median on-time GETs/s across three runs.

| Server policy | Splice, cold start | Splice, resident | Buffered, cold start | Buffered, resident |
| --- | ---: | ---: | ---: | ---: |
| 16 per stream | 414 | 2,050 | 60,000 | 60,000 |
| 4 per stream | 32,964 | 51,857 | 58,806 | 60,000 |
| Fixed global 32 | 32,465 | 52,855 | 58,772 | 60,000 |
| Adaptive, fresh | 31,624 | 51,750 | 58,522 | 60,000 |
| Adaptive, one timestamp per read | 32,761 | 51,995 | 59,035 | 60,000 |

With fresh arrivals, the average splice limit rose from 22.8 to 38.4
between cold and resident trials. Estimated residence stayed near target
at 686 and 692 µs. Buffered I/O had enough capacity to meet all demand
in the resident trial. Here a conservative admission decision can lose
useful work. In the cold-start case, the 16-per-stream buffered control
delivered every scheduled GET in the median trial. The adaptive buffered
path with shared read timestamps finished about 54% resident, so these
cold-start results include warming.

In the [300k/s trials](results/admission/pressure/summary.csv), an open
client and buffered feedback with one timestamp per read delivered
129,529 timely GETs/s. The average cap was 94.7 and the estimated mean
702 µs. With the client allowed four live requests per stream, it skipped
71.1% of starts. The same server delivered 86,685 timely GETs/s, never
hit its shared limit during the median measured interval, and held the
cap at 32. Its estimated mean was 342 µs. Fixed 32 with fresh arrivals
delivered 88,137/s in that case. Feedback has little opportunity to help
when a client already constrains the number of requests in flight.

In the [primary sweep](results/admission/sweep/runs.csv), 18 of 20 runs
with fresh or per-read adaptive timing recovered in the first two 100 ms
bins after the peak. The other two, both buffered, took 300 and 400 ms.
Recovery required two consecutive bins with at least 95% of pre-burst
timely throughput and p99 no greater than twice pre-burst p99 or 250 µs,
whichever was larger. The earliest possible confirmation was 200 ms.

## Does sharing the cap help?

The [fresh-seed repeat](results/admission/validation/summary.csv) used the
corrected server and the same 150k/s peak. **Every row here shares the
arrival time within one socket read**, including fixed controls. The
adaptive variants use the same 700 µs target. Each cell shows median
on-time GETs/s and timely p99 in µs across three runs.

| Global policy | Splice | Buffered and grouped |
| --- | ---: | ---: |
| Early drop, 4 per stream | 46,360 / 1,032 | 84,432 / 550 |
| Fixed 32 | 43,017 / 1,811 | 95,191 / 467 |
| Fixed 64 | 37,390 / 1,989 | 123,972 / 635 |
| Fixed 96 | 22,988 / 1,994 | **129,913 / 971** |
| Adaptive | 41,531 / 1,695 | 123,949 / 1,015 |
| Adaptive with `--fair-share` | **45,752 / 1,136** | **125,065 / 944** |

Sharing the adaptive cap improved splice throughput and p99 in all three
pairs. On buffered reads, the throughput difference was under 1% and
ranges overlapped. With sharing, the weakest stream delivered 98.2% of
the mean number of timely GETs per stream on splice and 99.1% on buffered
reads. These are balanced streams. They do not establish fairness with
different client speeds.

**Choose a fixed cap when service capacity is predictable.** Buffered
fixed 64 delivered nearly the same throughput as the undivided controller
at a shorter p99. Fixed 96 delivered 3.9% more than the shared adaptive
controller, but only half its timely throughput on splice. Sharing the
adaptive limit is a useful starting point when service costs vary. For a
500 µs deadline the [repeat](results/admission/edges/summary.csv) showed
mixed effects. With a fresh arrival clock, sharing increased splice from
37,806 to 39,026/s and reduced buffered throughput from 68,240 to 67,300/s.

## When sampling undercounts short GETs

At 20k/s on the buffered path, the [light-load check](results/admission/edges/costs.csv)
found an estimated **2.0 µs** against **20.2 µs** measured per GET.
The cap stayed at 32 in the median run because the server saw no pressure.
A low estimate alone cannot open the limit. A zero estimate can mean the
helper repeatedly saw an empty system between short GETs.

We [repeated the check](results/admission/placement/costs.csv) while pinning
only the helper to a spare physical core. Both variants used the same
binary and fresh seeds, with the reactor on CPU 4 and the sampler on
either 4 or 6. Pinning completed within 3.7 ms of starting the client.
Numbers are median whole-run means in µs from three runs per setting.

| Buffered, fully timed | Same CPU estimate | Same CPU measured | Spare CPU estimate | Spare CPU measured |
| --- | ---: | ---: | ---: | ---: |
| 20k/s | 3.1 | 20.4 | 20.7 | 20.0 |
| 60k/s | 220.5 | 227.7 | 151.3 | 151.7 |
| 150k/s | 679.0 | 678.9 | 676.1 | 675.1 |

This is consistent with the helper getting scheduled in idle gaps on the
shared CPU. A spare core changes which instants it sees and also changes
the load on the server, especially near capacity. With shared arrival
timestamps at 150k/s, [on-time throughput](results/admission/placement/summary.csv)
rose from 126,591/s to 129,656/s. The helper then used about 1.6% of an
additional CPU. Keep it on the server CPU when testing single-core capacity.
Use explicit timing for accurate measurements under light load.

## Matched database comparison

The [five-run comparison](results/diagnosis/feedback/summary.csv) repeated
the 2 ms sweep on the corrected build, using fresh seeds and no control
trace. The open column shows the 150k/s peak. The other workload scheduled
300k/s with at most four live GETs per connection. An answer or timeout
releases a client slot. Both count only verified on-time GETs. Every
percentage uses the full scheduled rate as its denominator.

The servers used the [same values and client checks](COMPARISON.md).
Redis served resident values with persistence off. LMDB used the project's
TCP adapter. Both answered all sent requests, including those already
expired. The prototype could drop work. The prototype's per-stream safety
ceiling was 16 throughout this comparison.

| Server | Open, on time/s | Open timeouts | Four live, on time/s | Skipped | Timeouts |
| --- | ---: | ---: | ---: | ---: | ---: |
| Splice, 16 per stream | 1,610 | 98.93% | 56,125 | 81.29% | 0% |
| Buffered, 16 per stream | 100,544 | 32.97% | 87,911 | 70.70% | 0% |
| Buffered, fixed 96, per read | 127,613 | 14.92% | 89,404 | 70.20% | 0% |
| Buffered, adaptive, fresh | 112,010 | 25.33% | 80,505 | 73.16% | 0% |
| Buffered, adaptive, per read | 126,551 | 15.63% | 87,315 | 70.90% | 0% |
| Buffered, adaptive, per read, shared | 123,644 | 17.57% | 86,675 | 71.11% | 0% |
| Redis 8.0.5 | 150,000 | 0% | 131,209 | 56.26% | 0% |
| LMDB over TCP | 2,854 | 98.10% | 103,620 | 65.46% | 0% |

At the open peak, feedback and one timestamp per read delivered **25.9%
more** than the original buffered policy in this comparison. The change
includes early shedding, rotation and clock sharing. Compared with adaptive
fresh timing alone, the improvement was **13.0%**. The fixed 96 control
was 0.8% faster than adaptive per-read timing, with overlapping ranges
(125,208–128,266 versus 124,487–126,783) and a higher timely p99 (1,042
versus 976 µs). Redis met all 150,000 deadlines in each of the five peak
intervals. At 100k/s the buffered 16-per-stream control and Redis delivered
100,000/s and the per-read controller delivered 99,710/s.

The LMDB adapter's low open result comes from a backlog. It answered
all peak requests, but 98.1% were late in the median trial. With the
client enforcing four live requests per stream, LMDB outperformed the
prototype. In that test, whole-run CPU time per completed reply was 7.59 µs
for Redis, 9.76 µs for LMDB and 11.50 µs for adaptive buffering with
per-read timing. The 32 client slots left little opportunity for server
feedback. The results support reducing clock overhead and bounding overload.
Redis still has a substantial CPU advantage in this workload.

## Checks and limitations

- Across **496 admission trials and 80 matched database trials**, the
  client scheduled 161,700,000 GETs and sent 128,470,091. Server totals
  matched all 83,449,349 fully received frames, including refusals and
  2,154,832 late replies. The remaining 45,020,742 sends matched the
  prototype's silent drops. Client-side limits skipped 33,210,484 starts.
  All 19,425 unsent starts occurred in warmup.
- The [offline audit](scripts/admission_report.py) checks each trial's
  schedule, client and server accounting, per-stream totals, control
  bounds and decisions. It reconciles 201,084 control windows. Stalls
  were tested with a deliberately gated read. They did not occur during
  the recorded control windows.
- All 43 Rust tests passed on the host including the live ring and TCP
  tests. The 17 Python tests covered measurement accounting, selection,
  aggregation and invalid traces. A separate 12-trial smoke run checked
  the final build. Pilot and smoke trials are excluded from the tables.

## How the control loop behaves

- With `--target-us`, the server starts a separate thread on first accept.
  The starting limit is 32 unless overridden with `--initial-limit`. It is
  clipped to the ceiling by default. `--max-outstanding` sets this ceiling
  or a fixed shared cap if no target is selected. Without an explicit
  ceiling, the adaptive mode uses the pipe count plus queue capacity, 192
  with the defaults. Without a cap or target the original admission
  behavior applies.
- Every eight samples the helper compares its estimated mean with the
  target. Above 110% of target, if there was a refusal or average occupancy
  reached half the limit, it cuts toward departure rate × target. A cut
  removes at least one slot when possible and at most half. Below 90%, it
  adds one sixteenth of the limit, rounded down with a minimum of one,
  only after refusing work at the shared limit or stream share. Idle
  windows hold the limit. Existing GETs drain normally after a reduction.
- With unfinished work and no departures for at least the target time,
  the helper halves the limit. A stalled connection exposed a failure in
  the first build. Shrinking to one slot while a single read was stuck
  could also block a healthy peer. The corrected build keeps room for one
  additional GET beyond the busiest peer during stalls, within the hard
  ceiling. With an explicit ceiling greater than one, a single peer can hold
  at most that ceiling minus one in adaptive mode. A one-slot ceiling
  necessarily serializes access. See the [gated-read test](src/server/live.rs).
- The shared cap applies before enqueueing. A valid request over capacity
  normally costs no timestamp. Hard limits for the stream, queue, reads,
  output bytes and transfer slots remain in effect. Streams rotate first
  access. `--fair-share` also divides the cap among readable streams and
  streams holding work, rounding each share up and keeping the total cap.
- `--clock precise` retains full timing. `--clock policy` keeps all policy
  clocks but omits service start and completion statistics. `--clock receive`
  does the same and timestamps the first eligible frame of a socket read,
  reusing that time only for frames completed by that read. `--clock sampled`
  uses the most recent helper tick for arrival. Earlier anchors can shorten
  a deadline. All four check fresh time at dispatch, before file I/O and
  before beginning output in the staged tests. Once the first bytes are
  sent, the server must finish the frame or close the connection. The
  diagnostic `--clock turn` is incompatible with feedback. The client still
  times every logical GET independently.
- `--control-us` requests a window length, with 4,000 µs as the default.
  `--control-trace` stores the first 8,192 windows for the final JSON report.
  The server also reports limits, rises, falls, stalls, total departures and
  helper CPU. `stats.limited` counts pressure at a shared limit or share,
  `untimed_drops` counts silent capacity drops that avoided the clock and
  `overload_replies` counts attempted overload replies. The completed
  rejection total can be smaller if a reply expires before output.

## Reproduce

These runs used Linux 7.0.0-44-generic, ext4, an AMD Ryzen 9 5900HX and
the HPET clock source. The ordinary host account (UID 1000) could use
io_uring outside the restricted sandbox. No root or clock changes were
needed. The reactor and helper shared CPU 4. Four generators ran on CPUs 8,
10, 12 and 14. Kernel work may run elsewhere. Choose five available CPUs on
distinct physical cores. Loopback, one host, 4 KiB values and short runs
limit what we can infer about a deployment.

The default data file held 4,096 records, fully resident before the trial.
Every twentieth scheduled key missed. Each trial used a fresh process,
eight persistent connections and a private ephemeral port. The main sweep
used 500 ms each at 20k (warmup), 20k, 60k, 100k, 150k, 150k, 20k and 20k
scheduled GETs/s. The two peak steps were combined inside each repetition.
The server and client have slightly different time origins. The graph
uses the midpoint of each control window to match it to a 100 ms client
bin. Summary estimates use whole windows within each selected interval.
A p99 excludes timed-out requests. Ranges show the observed minima and maxima.

Each suite records a build hash in its environment file. Calibration and
the primary sweep used the first controller build (`eb00c934d3b7…`).
Neither recorded a stalled window. After the gated-read fix, the remaining
trials used `ac2ffff0c64e…`. We excluded an interrupted set of 14
short-deadline runs and repeated that suite in full. The first two suites
can be rerun on current source, with the corrected stall handling. Within
each suite the modes share a binary, paired seeds and rotated run order.
After a CPU accounting comment was updated, the final rebuild had a
different file hash (`6fbc535c2bc8…`). Its machine code and read-only
data sections matched the corrected benchmark binary byte for byte.

Use a fresh output directory for each suite. The sampler placement check
requires a sixth available core. Skip that diagnostic on a smaller machine.
The LMDB feature and Redis are required only for the last comparison. See the
[local Redis instructions](COMPARISON.md) if needed.

```sh
cargo build --locked --release --features lmdb
for suite in calibration sweep short storage pressure edges validation
do
  python3 scripts/admission.py --suite "$suite" --cpus 4 8 10 12 14 \
    --out "target/admission/$suite" || break
done
python3 scripts/admission.py --suite placement --cpus 4 8 10 12 14 --spare-cpu 6 \
  --out target/admission/placement
python3 scripts/admission_report.py target/admission/*/
python3 scripts/admission_plot.py target/admission/sweep
python3 scripts/diagnose.py --suite feedback --cpus 4 8 10 12 14 --out target/feedback-db
python3 scripts/diagnosis_report.py target/feedback-db
python3 scripts/admission_view.py target/admission --comparison target/feedback-db
```

To check the saved trials offline, substitute `results/admission/*/` for
the report and `results/diagnosis/feedback` for the database report. See
the [quick start](README.md#try-feedback-admission) for one server and client.
