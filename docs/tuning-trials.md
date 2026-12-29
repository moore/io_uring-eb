# How the server settings were chosen

See the [integrated comparison](tuning-results.md) for the current
server versus the original release and [the tuning guide](autotuning.md)
for the algorithms, counters and controls. This log records the tests
that informed the design. Development used one Linux host and the same
client release throughout. The first 34 series comprised 3,968 trials
with eight matched seeds per comparison. The final evaluation used
fresh seeds.

## What changed in isolation

Each percentage compares two versions or settings at that step. Rates are
medians of paired changes. These numbers cannot be added together.
The commit column points to each accepted implementation. The
benchmark archive records the fixed controls and measured counters.
Exploratory versions called out below helped decide which changes to
keep. Some early discarded versions have no saved source patch.

| Step | Commit | Evidence used for the decision |
| --- | --- | --- |
| 1. Measurement | `ca8eb7c` | Split global, blocked and per-stream refusals. Only demand eligible for global credits can justify growth. Every trial checks the two clock reads per drain plus one per intervening count window. |
| 2. Initial window | `d2cca56` | The local send estimate rounded to a burst and limited by resources gave +1.4% at 128 streams with a 792 µs paired reduction in answer p99. The light load without warmup had a 134 µs p99 increase. |
| 3. Useful concurrency | `34c09c0` | Capping peaks at mean rate × target cost 2.7% on the 125 µs case. Median p99 went from 831 to 1,829 µs. Allowing burst headroom and rolling back unproductive trials restored throughput (+1.6% vs the previous stage). |
| 4. Feedback | `b0590bb` | The variation-based margin and error-dependent step kept median paired throughput within 1% on five cases. The tight-target and load-step cases reduced paired p99 by 244 and 296 µs. |
| 5. Payload storage | `7186e30` | At 8 and 128 streams with 4 KiB values, median peak use was 121 and 99 frames out of 2,048 possible. Lazy allocation matched that demand. RSS need not decrease compared with the old pool of 64. |
| 6. Read depth | `fe784d1` `ad9a8b5` | A longer observation window reduced median deferrals due to read depth from 592 to 32 at 8 streams compared with the first adaptive version. A separate read feedback loop lost 7.4% on the storage trial. Reusing the admission limit instead won 7/8 pairs on storage (+3.2%) and tight (+2.1%) against the same lookup calibration. |
| 7. Per-stream allowance | `aca5dc2` | With up to 64 live GETs per client, lending unused credits improved a single stream by 79% against a fixed limit of 16, with a 26 µs paired p99 increase. No cross-client batching. |
| 8. Writers | `614f81b` `bd913c1` | At 4,000 streams with five server cores, three writers instead of two raised timely throughput 18.2% at the cost of roughly one core. On six cores a fourth writer reduced p99 but also took another core. Measuring isolated ring reads on an anonymous file timed an extra kernel helper, selected too few writers and increased p99 from 53 to 568 µs on six cores. The final probe uses a warm positional read. |
| 9. Send ring | `65df36c` | At 4,000 streams, a cap of 64 gave essentially the same throughput and p99 as 8. Direct sends had median p99 of 810 µs against 75 µs at 8. Calibrating a cap on a scratch ring stayed within 1% of the previous rate across four other cases. |
| 10. Same-socket writes | `98ef44d` | With a limit of 64 live GETs per client, forcing one reply per send reduced throughput by 62–63% on one and eight streams. Automatic gathering averaged about 14 and 7.6 replies per send. With 128 streams it averaged 1.003. The paired rate stayed within 2% of a fixed 32-frame allowance across the four cases. |
| 11. Receiver polling | `66e5498` | The first version disabled polling when service threads shared CPUs. On two cores that cost 11.9% against the old 32 polls. Using the measured full exchange and scaling by available cores improved throughput by 9.6% in a fresh comparison (7/8 wins). Counting receipts as new reasons to spin used another 0.36 core on eight streams for a 1.2% paired increase. |
| 12. Channel waits | `57372a9` `40c8a11` | Against 1,024 spins, independent budgets saved 0.53 core at 8 streams and 0.78 core at 20,000/s, with under 0.4% paired rate change in that sweep. At 1,000/s the first check lost 6.1%. A repeat with longer phases lost 0.3% and used 0.05 fewer cores. [Correcting the clock cost](#correcting-the-cost-measurement) changed the result at high concurrency. |
| 13. Receiving | `02f5de3` | [Adjusting group size and read length](#readiness-and-per-stream-reads) reduced reads per GET when clients could send larger groups. |
| 14. Work per turn | `185a4a6` | [Collecting replies and releasing receipts independently](#processing-turns) improved timely rate 1.85% across 128 streams. |

## Why the low-load results move around

Each `quiet` trial used 2.5 seconds of warmup and 2.5 seconds measured,
with 8 matched seeds for each of 5 policies. Rank the 40 trials for
each load by answer p99. These are medians of the 10 lowest and
10 highest p99 runs across policies.

| Offered/s | Answer p99, µs | Server runnable wait, ms/s | Generator runnable wait, ms/s | Timely/s |
| ---: | ---: | ---: | ---: | ---: |
| 1,000 | 308 → 2,093 | 7.60 → 51.68 | 0.18 → 0.20 | 995 → 890 |
| 20,000 | 64 → 1,735 | 11.03 → 67.99 | 0.19 → 0.16 | 19,945 → 18,032 |

In the slower trials the server spent much more time runnable and waiting for a CPU. This measure sums the threads and excludes blocked
time. [Linux scheduler statistics](https://docs.kernel.org/scheduler/sched-stats.html#proc-pid-schedstat).
The association alone cannot show what delayed an individual GET.
At 1,000/s all runs kept 64 admission credits. None of the confirmation
trials deferred a reduction at that load. Large differences in p99
between those two versions at that load cannot be attributed to a
different admission decision.

## How much the benchmark placement matters

On the build with independent spin budgets, `57372a9`, we ran the
same executable twice per seed. The receiver, worker and writers either
each had a designated physical core or could move within the **same**
affinity set. The clients kept their placement. All eight pairs are
included, with 1.6 seconds of warmup and 1.6 seconds measured.

| Streams and load | Timely/s, pinned → Linux | Median paired rate change | Answer p99, µs, pinned → Linux |
| --- | ---: | ---: | ---: |
| 8 at 1k/s | 960 → 1,000 | +3.5% | 1,322 → 92 |
| 128 at 20k/s | 19,183 → 19,997 | +3.0% | 1,466 → 55 |
| 4,000 at 700k/s | 307,662 → 207,465 | −32.2% | 87 → 2,526 |

At 4,000 streams the writers' aggregate runnable wait went from
about 2 to 446 ms per second. Client startup was similar (5.24 vs
5.25 seconds). At 128 streams and 700k/s, throughput changed by less
than 0.4%. This is why the final comparison includes multiple layouts
and why the service leaves thread placement to Linux.

### Isolating writer wakeups

In `scheduling` the service threads could move within five cores. Each
of the following rows used the same 4,000-client workload, eight runs
with 1.4 s of warmup and 1.4 s measured. The query worker and writers
can each be switched back to the original 1,024-check wait. With
three writers, changing just the writer wait recovered much of the
throughput lost to early parking.

| Wait policy | Timely/s | Answer p99, µs | Timeouts | CPU cores | Writer runnable wait, ms/s |
| --- | ---: | ---: | ---: | ---: | ---: |
| Original server, two writers | 250,005 | 1,225 | 5.36% | 3.98 | 2 |
| Both automatic, two writers | 255,303 | 969 | 5.45% | 3.85 | 1 |
| Both automatic, three writers | 230,786 | 2,394 | 7.57% | 3.86 | 362 |
| Query fixed, three writers | 236,287 | 2,725 | 7.20% | 4.15 | 269 |
| Writer fixed, three writers | 297,498 | 987 | 0.44% | 4.92 | 4 |

The median writer with the first independent budgets attempted
40,474 parks in a run. A writer allowed 1,024 checks attempted 1,436.
That larger allowance costs CPU. It also changes how often other
threads need to wake a writer. These results do not isolate the cost
of any one wake or TCP send.

### A slow drain can be a misleading signal

A short burst can empty after a scheduling delay. An experiment
required a second slow drain before reducing credits. Two alternatives
used that rule only without eligible pressure or limited each such cut
to the size of one growth step. Full count windows could always shrink
immediately.

On the 125 µs pulse, confirmation raised the median minimum credit
count from 1 to 32 in `short-drains`. It gained 1.2% in paired timely
rate, with 5 of 8 wins. The slowest run was 122k/s against 132k/s.
On sustained demand at the same target its median paired rate change
was under 0.1%, but its worst run was 195k/s against 289k/s. The other
variants moved the median paired rate by less than 1% on each of five
cases. These results do not establish a reliable improvement from
delaying or limiting the cut.

### Correcting the cost measurement

Changing from an empty receive to the actual writer queue-length
check alone gave −1.1% at 4,000 streams in `writer-gaps`. Allowing a
wake exchange for each possible peer in a send group gained 22%
but spent an extra 0.27 CPU core on the eight-stream case. Crediting
only the peers found after a successful check lost 6.5% at 4,000
streams. These rules also couple two otherwise independent settings.

This host reported `hpet` as its clock source. In a separate optimized
test, the median of 101 back-to-back Rust timing intervals with empty
bodies was 1,397 ns. The same queue-length check and spin hint measured
58.9 ns each at 32 checks, 18.6 ns at 1,024, and 17.5 ns at 4,096.
The clock accounted for a large part of the shorter estimate.
The archive contains the local measurement and output under
`calibration/`. The operating system's clock source was left alone.

The chosen probe uses 1,024 cheap checks per measurement. The number
of checks allowed during service is calculated from the measured cost
and varies with arrivals. In `check-cost`, eight streams delivered
697k/s at +0.03 core relative to the first automatic policy. At
4,000 streams with Linux placing the threads, timely rate reached
307k/s (+19.3%, 6/8 pairs), answer p99 was 389 µs and timeouts dropped
by 5.55 percentage points in paired comparisons. At 128 streams on
six cores it lost 2.4% and spent another 1.32 cores. The paired
p99 change there was −33 µs. That layout leaves two physical cores
for four generator threads. Concurrency alone does not guarantee a
benefit from keeping more writers runnable.

### Readiness and per-stream reads

At the usual client settings, the automatic receiver's median paired
rate was within 0.5% of the old four-event, 1,024-byte path on all
four `receive` cases. On the tight target the separate median p99 fell
from 977 to 527 µs, but p99 actually rose in five of the eight matched
pairs. Treat that tail result as inconclusive. The follow-up added
nonempty read and ready-group counts. It allowed **each** client to
have 64 live GETs and put up to 64 of its own GETs in one write.

| Streams | GETs per socket read, fixed → automatic | CPU µs per completed GET | Timely/s | Answer p99, µs |
| ---: | ---: | ---: | ---: | ---: |
| 1 | 31.3 → 62.9 | 2.95 → 2.83 | 265,360 → 263,803 | 241 → 245 |
| 8 | 28.4 → 47.6 | 2.65 → 2.52 | 683,359 → 679,792 | 391 → 378 |

The table uses the new code with the old receiver limits forced and
then automatic (`old` and `receive2` in `receive-bursts`). Against the
separate pre-change executable, the paired rates changed −0.6% and
−2.8%. The repeatable benefit here is fewer reads per GET.

### Processing turns

The `turns` series isolated the number of jobs dispatched, replies
collected, sockets written and receipts retired. The `arrivals` series
changed only the accept limit against the otherwise automatic variant.
A limit of one accept per turn showed no material change in steady
4,000-stream throughput. Startup of the generators ranged from about
3.2 to 5.3 s at that setting and remained near 5.2 s with the automatic
limit. This includes the client's connection setup.

At eight streams, restricting collection to four replies at once
dropped replies per send from 8.75 to 3.26. It cost about 0.9 of a core.
At 128 streams, limiting **output** to four sockets instead raised
timely rate 1.1% relative to the previous implementation, winning 7/8
pairs. That same limit lost 1.3% at the tight target. Small output turns and small reply collection limits have different costs.

The final version bounds each output turn by the calibrated group
size while letting the writer collect more replies. In `rounds`
it beat the previous implementation in all eight 128-stream pairs
(+1.85%, paired answer p99 down 127 µs). The tight-target rate
changed −0.49% and its paired p99 fell 260 µs. With 4,000 streams
it reached 308k/s and 75 µs p99, a paired rate change of −0.14%.
The individual accept, dispatch and receipt choices showed much
weaker effects. Their independent work limits make progress bounded,
but these results do not establish a speedup from each one.

## First integrated comparison

The first complete implementation was `a12fbec`. The control was
`74e4656`. Each comparison uses eight seeds and two copies of the
original control. These tables use the [same definitions](tuning-results.md#how-to-read-the-comparisons)
as the final comparison. We kept this first set of results so the
effect of the subsequent correction is visible.

At **4,000 connections on five cores** (`busy`), three writers
delivered 306,202 timely GETs/s compared with 250,897 using two
writers on the original server. The new server beat both controls
in all eight blocks. This cost about one additional CPU core.
Timeouts fell from 5.61% to 0.0016% at the median. The table rounds
the latter to 0.00%.

There is still a tail risk. Answer p99 in the eight automatic runs
was 97, 825, 2,301, 73, 76, 75, 2,517 and 70 µs. In the two runs
above 2 ms the writers collectively waited runnable for 53 and
166 ms per second, versus under 13 ms/s in the other six. Both
runs still beat their controls on timely rate. The scheduling
counters show an association and cannot identify the cause of an
individual timeout.

At **128 connections on four cores** (`fan`), the gain was smaller,
about 1–2% over the two controls. With three available cores
(`three`), keeping one
writer avoided running four threads on three cores. Aggregate
writer wait fell from 899 to 0.03 ms/s. Timely rate rose about
10% and timeouts increased by 0.27 percentage points.

At **eight connections** (`bulk`), throughput was near the
700k/s offer and the paired rate change was below the control
variation. The server saved 0.63 core but added 18 µs to paired p99.
At 20k/s offered to 128 connections (`light`), CPU use fell from
1.68 to 0.78 cores. The separate `idle` workload sends 1,000/s.
The [fragmented request check](tuning-results.md#fragmented-requests-and-stalled-peers)
includes a period with no complete GETs.

With a **125 µs server target** (`tight`), median server residence
was 58 µs while median client answer p99 was 1,044 µs. The paired
p99 change was +112 µs against A and +1 µs against B. The two
controls differed by 474 µs in median absolute terms. There is no
clear tail improvement at this target.

<details>

<summary>First comparisons, one row per workload</summary>

| Case | Timely GETs/s | Paired rate vs A / B | A/A | Won / lost to both | Answer p99, µs | Timeout % | Server cores |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `single` | 156,867 → 158,955 | +1.1% / +2.6% | 3.3% | 3 / 1 | 100 → 102 | 0.10 → 0.00 | 1.17 → 0.68 |
| `bulk` | 695,014 → 697,368 | +0.2% / +0.9% | 5.4% | 5 / 1 | 137 → 153 | 0.03 → 0.01 | 2.94 → 2.30 |
| `fan` | 298,922 → 303,495 | +1.3% / +2.2% | 0.9% | 7 / 0 | 565 → 471 | 0.29 → 0.01 | 3.99 → 4.00 |
| `busy` | 250,897 → 306,202 | +20.7% / +20.3% | 1.6% | 8 / 0 | 1,302 → 87 | 5.61 → 0.00 | 3.97 → 5.00 |
| `light` | 19,900 → 20,000 | +0.5% / ≈0% | 0.7% | 0 / 2 | 60 → 55 | 0.10 → 0.00 | 1.68 → 0.78 |
| `idle` | 1,000 → 1,000 | ≈0% / ≈0% | 0.2% | 0 / 1 | 90 → 90 | 0.00 → 0.00 | 0.12 → 0.07 |
| `tight` | 299,359 → 297,454 | -0.1% / +0.3% | 1.0% | 3 / 2 | 705 → 1,044 | 0.53 → 0.56 | 4.00 → 4.00 |
| `miss` | 344,650 → 346,118 | +0.4% / +0.2% | 1.0% | 4 / 3 | 348 → 450 | 0.25 → 0.05 | 4.00 → 3.99 |
| `three` | 153,210 → 162,390 | +9.8% / +10.2% | 3.5% | 7 / 0 | 603 → 512 | 0.15 → 0.42 | 2.84 → 2.99 |
| `six` | 237,915 → 236,645 | -0.4% / -0.7% | 0.3% | 0 / 8 | 258 → 55 | 0.12 → 0.02 | 3.99 → 5.88 |
| `share` | 169,439 → 177,745 | +6.4% / +10.1% | 8.2% | 5 / 0 | 589 → 468 | 0.17 → 0.31 | 1.96 → 1.95 |
| `wide` | 70,394 → 75,542 | +10.6% / +5.1% | 8.0% | 5 / 0 | 1,854 → 1,777 | 1.09 → 0.88 | 3.19 → 3.11 |
| `spike` | 292,543 → 300,807 | +2.2% / +0.2% | 2.1% | 5 / 0 | 1,193 → 521 | 0.59 → 0.11 | 3.99 → 3.99 |
| `pulse` | 179,984 → 180,000 | ≈0% / ≈0% | 0.0% | 4 / 3 | 34 → 36 | 0.01 → 0.00 | 4.00 → 3.99 |

</details>

### First reserved cases

The first integrated build gained 14–16% at **1,024 streams on
five server cores** (`many`). It beat both controls eight times and
halved median p99. It also used an extra core. At **eight streams
and 1.5M/s offered** (`peak`) it sustained 1.00M timely GETs/s.
The rate difference was inside baseline noise. CPU use fell by
0.64 core in paired runs and p99 rose 42 µs against both controls.
The 700k/s offer in `bulk` would have hidden this capacity.

Two cases need particular attention. The `mixed` case **lost 40%**
against A. It ran with 32 streams, 64-byte values, half misses,
a 350 µs target and three available cores. In five blocks it
started at 32 credits and reached 206–371k/s. The other three
started at 64 and reached 625–848k/s. In the first block the
automatic server recorded 4,325 per-stream refusals and 1,129
global refusals. After 4,477 retirements its credit limit stopped
changing at 114. The first block of the original server also had
uneven load. Its quietest and busiest streams sent 244 and 61,312
GETs, compared with 27,290 and 29,049 in the automatic run.

In `smt`, with 1,024 streams and generators running on sibling
CPUs, the six-writer choice **lost 15–17%** against both controls,
in spite of much lower answer p99. All eight runs lost to both
controls. The four-core overload at 4,000 connections saw about 10%
timeouts on both versions. The 1 MiB case missed the 2 ms deadline
on roughly 5% of sent requests on both. Neither case established a
throughput advantage for the new server.

| Case | Timely GETs/s | Paired rate vs A / B | A/A | Won / lost to both | Answer p99, µs | Timeout % | Server cores |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `peak` | 976,579 → 999,877 | +2.2% / +0.3% | 4.6% | 5 / 1 | 111 → 153 | 0.20 → 0.01 | 3.70 → 3.04 |
| `mixed` | 590,304 → 366,631 | -39.9% / -38.2% | 5.4% | 3 / 5 | 214 → 240 | 0.46 → 0.40 | 2.35 → 2.96 |
| `many` | 285,659 → 325,571 | +14.3% / +15.9% | 1.5% | 8 / 0 | 2,023 → 996 | 2.49 → 0.19 | 3.99 → 5.00 |
| `empty` | 344,751 → 345,909 | +0.3% / +0.2% | 0.6% | 3 / 2 | 490 → 394 | 0.11 → 0.02 | 4.00 → 4.00 |
| `heavy` | 1,586 → 1,608 | +1.3% / -7.3% | 9.4% | 2 / 3 | 2,969 → 2,941 | 5.10 → 5.27 | 1.07 → 1.00 |
| `overload` | 229,339 → 234,231 | +3.1% / +3.1% | 4.3% | 4 / 2 | 3,268 → 3,338 | 10.36 → 10.10 | 3.79 → 3.88 |
| `smt` | 274,332 → 229,417 | -16.5% / -15.2% | 1.5% | 0 / 8 | 577 → 62 | 0.50 → 0.03 | 4.00 → 5.00 |

<details>

<summary>Storage and CPU assignment checks on the first implementation</summary>

Each trial starts without warmup, after requesting eviction of just
the generated record file, and runs for 1.2 s. The `storage` fixture
(256 MiB) appeared during development. The `cold` and `disk` fixtures
(256 MiB and 1 GiB) were held back. Process read accounting through
the end of the CPU sample shows that these runs did issue storage
reads. The middle column covers the middle 1.0 s only. Repeated
accesses can still hit the cache as a run progresses.

Throughput differences were within baseline variation on all three
workloads. Compared with A, the automatic server saved 0.23, 0.65
and 0.40 core respectively in paired measurements. On `disk` the
median peak number of concurrent reads doubled from 32 to 64 and
median answer p99 dropped by 47 µs in paired comparisons. All three
mean residence estimates stayed well under the 1,400 µs target.
The separate median rates and paired changes have opposite signs
on `storage` and `disk`. There is no reliable storage speedup here.

| Case | Timely GETs/s | Paired rate vs A / B | A/A | Won / lost to both | Answer p99, µs | Timeout % | Server cores |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `storage` | 185,488 → 175,634 | +5.0% / +1.2% | 5.5% | 5 / 3 | 1,657 → 1,600 | 0.53 → 0.35 | 3.69 → 3.31 |
| `cold` | 52,132 → 53,331 | -0.5% / -4.2% | 7.8% | 3 / 4 | 1,462 → 1,377 | 0.20 → 0.18 | 2.63 → 1.97 |
| `disk` | 140,985 → 138,316 | +1.3% / +3.3% | 6.8% | 3 / 3 | 1,889 → 1,847 | 0.83 → 0.56 | 3.51 → 3.11 |

| Case | Read MiB including setup | Mid-phase MiB | Peak concurrent reads | Mean server µs | Convergence ms |
| --- | ---: | ---: | ---: | ---: | ---: |
| `storage` | 255.7 → 255.7 | 252.8 → 251.5 | 32 → 64 | 65 → 86 | 600 → 600 |
| `cold` | 255.9 → 255.9 | 192.0 → 163.7 | 32 → 28 | 73 → 81 | 450 → 350 |
| `disk` | 508.9 → 498.6 | 503.6 → 495.0 | 32 → 64 | 158 → 175 | 800 → 800 |

Pinning each service role to a separate core preserved the gain
at 4,000 streams, with notably more variation in low-load p99.
The paired p99 at 20k/s rose 294 µs against A and 226 µs against
B. At 128 streams on six cores, all four writers had room to run,
but they gained no throughput. The service spent an extra 1.90
cores and lowered paired p99 by 166 µs. The generators shared the
last two physical cores.

| Case | Timely GETs/s | Paired rate vs A / B | A/A | Won / lost to both | Answer p99, µs | Timeout % | Server cores |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `bulk` | 693,319 → 698,101 | +0.7% / +0.2% | 0.8% | 3 / 1 | 130 → 154 | 0.02 → 0.01 | 2.98 → 2.28 |
| `fan` | 299,347 → 305,732 | +1.6% / +2.0% | 0.7% | 7 / 0 | 584 → 482 | 0.28 → 0.01 | 3.99 → 3.99 |
| `busy` | 249,277 → 308,222 | +22.9% / +18.6% | 4.1% | 7 / 1 | 1,397 → 74 | 5.71 → 0.00 | 3.98 → 5.00 |
| `light` | 19,770 → 19,908 | +0.1% / ≈0% | 1.1% | 2 / 3 | 280 → 359 | 0.23 → 0.05 | 1.52 → 0.76 |
| `idle` | 987 → 972 | +0.5% / -0.3% | 2.2% | 2 / 3 | 1,049 → 1,287 | 0.13 → 0.13 | 0.12 → 0.06 |
| `six` | 240,465 → 238,778 | -0.6% / -0.9% | 0.4% | 0 / 6 | 209 → 44 | 0.06 → 0.00 | 3.99 → 5.89 |

With 900 ms of warmup and 900 ms measured on one server core, the
automatic choice of one writer plus shared-CPU wait budgets more
than doubled throughput at eight streams. Both versions distributed
work very unevenly at 128 streams. The median sent fairness index
was only 0.19 with automatic settings and 0.08 with control A. The
per-stream sent count in the middle was about 18 GETs for the
entire 1.8 s run. Total timely throughput hides long individual
backoffs in this case.

| Case | Timely GETs/s | Paired rate vs A / B | A/A | Won / lost to both | Answer p99, µs | Timeout % | Server cores |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `bulk` | 148,577 → 386,884 | +162.1% / +177.3% | 7.9% | 8 / 0 | 296 → 386 | 0.29 → 0.11 | 1.00 → 1.00 |
| `fan` | 54,742 → 104,212 | +94.2% / +85.8% | 18.9% | 8 / 0 | 475 → 535 | 0.39 → 0.45 | 1.00 → 1.00 |

</details>

<details>

<summary>First admission and startup checks</summary>

Every one of the 192 automatic trials above finished with a run-wide
estimated mean below the server target. The server approximates mean
residence from the depth seen at retirement and elapsed busy time.
Depth at retirement can differ from time-weighted depth. These
checks cannot rule out short excursions beyond the target.

Across all phases the server received 110,138,043 GETs, completed
109,701,431 and refused 436,612. Of these, 390,284 hit the global
limit and 46,328 hit a stream limit. The receiver recorded 1,441,637
full drains and 7,264 intermediate count windows, giving exactly
2,890,538 service clock reads. Every connection sent at least one
request. The archive preserves per-run admission changes, including
the last 32 decisions when a run made more changes.

In the first 192 automatic runs on the main, reserved and storage
workloads, calibration took 7.11 ms at the median and under
10 ms. The combined budget is about 250 ms. Median launch to
listen was 10.36 ms. At 4,000 connections in `busy`, preparing the
client took 5.27 seconds. A throughput comparison starting at
process launch would be dominated by that interval.

Both 128-stream tests promptly returned to about 20,000/s after
the down-step. At 4,000 connections and 100,000/s after overload,
median recovery time was 400 ms with either server. One original
trial failed to reach the threshold. This short test leaves little
information about sustained recovery or idle clients rejoining.

| Case | Convergence, ms | Recovery GETs/s | Recovery, ms |
| --- | ---: | ---: | ---: |
| `spike` | 150 (8/8) → 0 (8/8) | 19,953 → 20,000 | 0 (8/8) → 0 (8/8) |
| `pulse` | 0 (8/8) → 0 (8/8) | 19,975 → 20,000 | 0 (8/8) → 0 (8/8) |
| `overload` | 400 (8/8) → 100 (8/8) | 93,872 → 93,589 | 400 (7/8) → 400 (8/8) |

</details>

## Following up the two regressions

### When fair sharing breaks a useful batch

The first 32-stream test (`mixed`) varied more than the two controls.
The receiver set aside up to one credit for every active stream.
It could refuse a GET from a client above its share with many credits
still free. A refusal reduces the client's send window. That gives the
writer fewer replies to combine in the next send. The admission
controller ignores per-stream refusals when deciding whether to
increase the global limit.

In `small-fit`, each policy ran with eight seeds, one second of warmup
and one measured second. The controls below change one decision at a
time, except the last row.

| Policy | Timely/s | Answer p99, µs | Replies per send | CPU cores | Final credits |
| --- | ---: | ---: | ---: | ---: | ---: |
| Initial automatic build | 376,565 | 243 | 2.34 | 3.00 | 116 |
| Two writers | 816,784 | 223 | 6.25 | 1.63 | 288 |
| Start at 64 credits | 699,609 | 246 | 4.91 | 2.30 | 192 |
| Start at 128 credits | 846,053 | 195 | 9.26 | 1.53 | 308 |
| Always 128 credits | 419,088 | 251 | 2.61 | 2.99 | 128 |
| Always 16 per stream | 846,690 | 206 | 8.52 | 1.50 | 323 |
| Always 128 total and 16 per stream | 802,190 | 105 | 6.61 | 2.05 | 128 |

Simply starting with a larger window left a bad run at 429k/s.
Restoring the old per-stream allowance beat the first automatic
policy in all eight pairs. Five of those runs started at 32 credits
and all five exceeded 840k/s. The fixed allowance would prevent a
single busy client from using the idle capacity measured in step 7.

In the next test (`loan`), every variant started with 32 credits.
Every stream already holding a credit counted as active. We compared
three ways of letting a stream above its share draw on spare credits,
plus the original and fixed controls. Each variant ran eight times
with 800 ms of warmup and 800 ms measured.

| When to stop lending | Timely/s | Answer p99, µs | Replies per send | Cores | Wins vs first rule |
| --- | ---: | ---: | ---: | ---: | ---: |
| Fewer credits free than active peers | 333,404 | 236 | 2.06 | 3.00 | — |
| Fixed per-stream limit of 16 | 845,018 | 202 | 8.24 | 1.57 | 8/8 |
| Reserve at most one epoll turn | 842,066 | 168 | 7.50 | 1.56 | 8/8 |
| Limit borrowed slots to remaining spare capacity | 805,042 | 180 | 7.31 | 1.47 | 7/8 |
| Reserve only the last credit | 845,570 | 162 | 7.27 | 1.56 | 8/8 |

We chose the last rule in `3fda897`. Its slowest run delivered 817k timely GETs/s.
The per-stream sent counts had a median Jain's index of 0.997,
where 1 means every client sent equally many GETs. The least active client
sent over 75% of the median count in each run. The busy
eight-stream case changed +0.16% in paired rate. Each stream keeps
its hard resource limit. Refusing a borrower above its share still
cannot trigger global growth. A new kernel test checks both outcomes
with four live connections.

### How much a writer helps on shared cores

In `writer-fit` the same server ran with different writer counts
while Linux assigned the service threads to CPUs in the same set.
Each row uses eight runs with 900 ms of warmup and 900 ms measured.
The server chose four writers in `six` and six in `smt`.

| Case | Writers | Timely/s | Answer p99, µs | Timeouts | CPU cores |
| --- | ---: | ---: | ---: | ---: | ---: |
| Six server cores | 2 | 240,975 | 499 | 0.11% | 3.99 |
| Six server cores | 3 | 242,578 | 463 | 0.03% | 4.42 |
| Six server cores | 4 automatic | 239,142 | 69 | 0.00% | 5.88 |
| SMT | 2 | 268,116 | 634 | 0.40% | 4.00 |
| SMT | 3 | 245,184 | 1,965 | 3.72% | 4.40 |
| SMT | 4 | 243,683 | 243 | 0.25% | 5.92 |
| SMT | 6 automatic | 229,293 | 63 | 0.07% | 5.01 |

With six server cores, the generators share the remaining two
physical cores. Two writers used 1.89 fewer cores and raised paired
throughput 0.8%, at a cost of 407 µs of p99. On the SMT case, two
writers gave a 19.8% paired rate increase over six writers. Three
writers had especially high scheduler wait at 196 ms/s.

### Isolating physical core contention

We held the candidate from the first evaluation at two writers and
used 24 seeds on the SMT workload. Linux could either place the four
server threads freely within eight allowed cores or each thread was
pinned to a specific core in the same set. Pinning rotated by one
core per block. The same four generator threads used the same
logical CPUs throughout. Their overlap with the **pinned** server
therefore changed. Each phase lasted 800 ms.

| Shared physical cores when pinned | Seeds | Pinned timely/s | Linux timely/s | Paired change with pinning | Pinned p99, µs |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 0 | 3 | 275,478 | 276,659 | −0.4% | 518 |
| 1 | 6 | 248,640 | 278,359 | −11.0% | 1,132 |
| 2 | 6 | 231,070 | 277,894 | −15.5% | 1,288 |
| 3 | 6 | 214,939 | 277,716 | −22.1% | 1,894 |
| 4 | 3 | 215,100 | 274,669 | −22.8% | 71 |

The same binary used about four server cores throughout. With
three or four shared cores, the pinned configuration lost 22.4%
in the nine paired runs. With zero or one it lost 7.1% in nine.
Throughput fell even when p99 looked excellent. Each count also
changes which roles share a physical core. These are small groups
and we do not know each thread's exact placement in the Linux runs.

The six-writer server has eight roles competing for eight cores.
The four generators run on siblings of four of those cores. A
two-writer server has only four roles, leaving enough room for
Linux to keep them separate. The placement experiment demonstrates
that co-location alone can reproduce a penalty of this size. It
cannot attribute the entire difference to sharing. We kept startup
selection independent of the number of generators. They start after
calibration, and a remote workload would have no such contention
with local generators. See the [final comparison](tuning-results.md)
for the same test with the production controls.

## A normal launch exposed another tradeoff

The next comparison used `3fda897` with the new lending rule.
In `release` the server and generators had separate CPU sets.
In `natural` both processes inherited all 16 logical CPUs and
Linux scheduled every thread. Both studies repeated the original
release twice in each of eight blocks.

On the separate sets, 4,000 streams delivered 306,725 timely
GETs/s against 258,431, with accepted p99 of 74 µs against 832 µs.
The automatic server won seven blocks and lost one. In that
block p99 reached 3,497 µs. On three cores (`three`) the new
lending rule reached 241,320/s at 433 µs p99, after the first
automatic build had reached 162,390/s at 512 µs with earlier seeds.

With all CPUs available, the new server chose six writers in
every run. Median calibrated send cost divided by the larger of
receive and query cost was 9.0, with a range of 7.64–10.73. Sizing
for full theoretical demand frequently requested more writers
than the host could provide. The server therefore allocated all
available cores even when the extra writers helped little.

At 4,000 streams the automatic server won all eight blocks with
298,735/s against 226,783. At 128 streams it lost all eight, with
275,169/s against 299,917. At the high eight-stream offer it
also lost all eight, delivering 872,831/s against 960,863.

### Changing only the writer count

In `normal-writers` we kept both processes free to use the whole
machine. Each test ran for one second of warmup and one measured
second with eight seeds. The table shows medians over those seeds.

| Streams | Writers | Timely/s | Accepted p99, µs | Timeouts | Cores |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 8 at 1.5M/s | 2 | 992,494 | 160 | 0.01% | 3.20 |
| 8 at 1.5M/s | 3 | 961,862 | 162 | 0.01% | 3.37 |
| 8 at 1.5M/s | 4 | 892,303 | 158 | 0.00% | 3.41 |
| 8 at 1.5M/s | 6 | 854,609 | 164 | 0.00% | 3.48 |
| 128 | 2 | 303,398 | 494 | 0.03% | 3.99 |
| 128 | 3 | 301,218 | 49 | 0.00% | 4.96 |
| 128 | 4 | 276,638 | 40 | 0.00% | 5.99 |
| 128 | 6 | 274,054 | 56 | 0.04% | 5.32 |
| 4,000 | 2 | 211,390 | 2,094 | 6.54% | 3.96 |
| 4,000 | 3 | 288,504 | 1,742 | 5.10% | 4.99 |
| 4,000 | 4 | 327,918 | 378 | 0.15% | 5.89 |
| 4,000 | 6 | 303,245 | 1,750 | 1.89% | 7.71 |

At 4,000 streams four writers beat six in all eight pairs.
The median paired gain was 8.15%, with 1.81 fewer CPU cores and
1,528 µs lower p99. At eight streams the gain was 4.07%, winning
seven of eight pairs. At 128 streams, changing six to four writers
had no consistent throughput effect and used another 0.67 core.
Three writers performed well on eight and 128 streams. On 4,000
they lost to six in seven pairs and increased the timeout rate.

### Deciding when to stop adding writers

In `writer-rule` we tried two startup rules with the same unrestricted
placement and timing. Assume one send takes time `S`. If the work
divides evenly, adding writer `n` saves `S / (n × (n − 1))` per GET.
Compare that saving with `U`, the slower of receiving and looking up
a GET. One rule (`margins`) stops before the first writer whose
saving is at most `U`. The other (`bend`) includes that writer.
Keeping one more gives unevenly loaded sockets some extra capacity.
No rule waits to see the benchmark workload. Both respect the
[available cores](autotuning.md#choosing-writers).

The rates in this table are paired changes against `3fda897`, which
selected six writers. The first new rule selected three and the second
selected four on this host. P99 and core changes compare the second
rule with the original six writers within each seed.

| Streams | Stop before | Include one more | Wins including one more | Δ p99, µs | Δ cores |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 8 at 1.5M/s | +5.09% | −0.15% | 3/8 | −1 | −0.12 |
| 32 mixed | +0.06% | +0.22% | 4/8 | −8 | −0.06 |
| 128 | +8.40% | +1.07% | 4/8 | −18 | +0.73 |
| 1,024 | +4.25% | +11.06% | 8/8 | −1,009 | −1.79 |
| 4,000 | −3.16% | +4.31% | 5/8 | +79 | −1.98 |

We kept the second rule in `0662300`. With 4,000 streams the first
rule lost seven of eight pairs, raising timeouts by 3.68 percentage
points. At 1,024 streams, Jain's index of requests sent per client
fell from 0.99 to 0.79 with the first rule. It stayed at 0.99 with
the second. The price of the second rule was lower peak throughput
for eight streams compared with the first and higher CPU use at 128
streams compared with both alternatives.

The 4,000-stream p99 is particularly sensitive to the summary used.
The separate medians fell from 977 to 796 µs while the paired change
was +79 µs. These runs do not demonstrate a reliable tail improvement
at that load. The [final comparison](tuning-results.md) uses new
seeds and two matching copies of the original release.
