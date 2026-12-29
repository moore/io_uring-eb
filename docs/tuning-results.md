# Automatic server tuning on a single Linux host

At **4,000 persistent connections**, with five server cores and
separate generator CPUs, the automatic server delivered
**306,282 timely GETs/s** against **251,482** on
the original release. It won all eight blocks and used about one
more core. Median accepted p99 fell from 1,094 to 70 µs. Two of
those eight runs still exceeded 2 ms at p99.
The [latency follow-up](../experiments/p99-0662300/README.md)
shows how writer count, CPU placement and the choice of summary
statistic affected that result.

On a normal launch, with both processes free to use the machine,
the server picked four writers. At 4,000 connections it reached
319,024/s against 215,704. At 128 connections it used two more
cores, handled 4.4–5.5% fewer timely GETs, and cut p99 from 629 to
38 µs. At eight connections with a high enough offer to find the
peak, the original server was faster in every block.

The server used in this study exposed four performance controls. They set the
estimated mean residence target, response memory, maximum connections
and measurement interval. Keep the default interval of 10,000
retirements or a full drain. The current server also supports
[explicit CPU placement](autotuning.md#cpu-placement).
See the [operator guide](autotuning.md),
[decision log](tuning-trials.md) and [GET lifecycle](../DESIGN.md).

The results below come from 45 workload and CPU combinations,
each with eight matched blocks of three runs. We checked the same
client and protocol throughout. Short local tests cannot establish
how many writers a physical network will sustain. The most useful
next comparison would put the client on a separate machine and
measure timely GETs, tail latency and CPU per reply at equal load.

[Main results](#main-comparison) · [Normal launch](#normal-launch-with-all-cpus-available) ·
[Fresh workloads](#five-fresh-workloads) · [CPU sharing](#how-core-sharing-changes-the-result) ·
[Storage](#file-reads-and-cache-state) · [io_uring](#what-actually-reached-io_uring) ·
[Queue checks](#what-happens-if-we-park-immediately) ·
[Admission](#latency-memory-and-admission) · [Reproduce](#reproducing-the-full-comparison)

## How to read the comparisons

The control is `74e4656` with its original defaults. The candidate is
the normal release at `0662300`. All three runs in a block use the
same client from `74e4656`. Each virtual client has one persistent TCP
connection, its own send window and its own pacing. Offered load is
a ceiling. The generator can back off or decline work locally.

* **Timely** counts verified GETs completed within the client's 2 ms
  deadline per second. Useful bytes count the value on timely hits.
  Misses and empty hits contribute zero bytes.
* **Answer p99** is the 99th percentile over verified replies,
  including pacing and late replies. An unanswered GET has no answer
  time. The timeout fraction counts late and unanswered GETs divided by
  sent GETs. The server aims for a mean residence time from admission
  to retirement. It has no measure of time waiting in TCP before admission.
* **Cores** sums the scheduled CPU time of the receiver, query worker
  and writers. It includes unsuccessful polling. The CPU sample excludes
  100 ms at each end of the measured phase. Rates cover the full phase.
* **A → automatic** shows separate medians over eight seeds.
  **A** and **B** are the same baseline executable run twice per seed.
  Each paired change is the median of eight changes measured within
  seeds. **A/A** is the median absolute change from A to B. Changes of
  that size can come from the control alone. **Won / lost** counts
  seeds where the candidate beat both controls or trailed both on
  timely rate. Ties and results between the controls count toward neither.
  Ratios of medians can differ from the paired changes.

The test machine was a Ryzen 9 5900HX with eight physical cores and
16 logical CPUs running Linux 7.0.0-44-generic. It used the HPET clock
and the `powersave` governor with `amd-pstate-epp`. Every comparison
ran as an ordinary Linux user outside the command sandbox, which
blocks io_uring. No second machine or physical network was available.
We left CPU quotas, clock source and the system page cache settings alone.

The runner shuffles variants and reverses the order in the next
block. In the main comparison Linux schedules the server threads
within an assigned CPU set. The generators use separate physical
cores where possible and share siblings as needed. The `smt` case
and two fresh workloads put the generators on siblings of server
CPUs. The normal launch test leaves all CPUs available to both
processes. The two 4,000-stream cases in the main comparison and recheck
suites use different server and generator allocations. The 1 MiB case
gives both servers 64 MiB plus 832 bytes to fit 64 frames, including
headers, on the original release.

A steady case runs for 1.2 s of warmup and 1.2 s of measurement.
A step test runs three successive phases of 1.2 s each. We compare
the middle phase and report recovery separately. The storage and
one-core cases have their own timing below.

<details>

<summary>Workloads, targets and CPU assignments</summary>

| Case | Streams | Server cores / client threads | Value | Miss rate | Target µs | Offered GETs/s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| `single` | 1 | 3 / 1 | 4 KiB | 0% | 700 | 300k |
| `bulk` | 8 | 4 / 4 | 4 KiB | 5% | 700 | 700k |
| `fan` | 128 | 4 / 4 | 4 KiB | 5% | 700 | 700k |
| `busy` | 4,000 | 5 / 6 | 4 KiB | 5% | 700 | 700k |
| `light` | 128 | 4 / 4 | 4 KiB | 5% | 700 | 20k |
| `idle` | 8 | 4 / 4 | 4 KiB | 5% | 700 | 1k |
| `tight` | 128 | 4 / 4 | 4 KiB | 5% | 125 | 700k |
| `miss` | 128 | 4 / 4 | 0 | 100% | 700 | 1000k |
| `three` | 128 | 3 / 4 | 4 KiB | 5% | 700 | 700k |
| `six` | 128 | 6 / 4 | 4 KiB | 5% | 700 | 700k |
| `share` | 128 | 2 / 4 | 64 B | 50% | 350 | 500k |
| `wide` | 128 | 5 / 6 | 64 KiB | 0% | 700 | 100k |
| `spike` | 128 | 4 / 4 | 4 KiB | 5% | 700 | 20k → 700k → 20k |
| `pulse` | 128 | 4 / 4 | 4 KiB | 5% | 125 | 20k → 180k → 20k |
| `peak` | 8 | 4 / 4 | 4 KiB | 5% | 700 | 1500k |
| `mixed` | 32 | 3 / 4 | 64 B | 50% | 350 | 850k |
| `many` | 1,024 | 5 / 6 | 4 KiB | 0% | 1,400 | 800k |
| `empty` | 128 | 4 / 4 | 0 | 0% | 350 | 900k |
| `heavy` | 32 | 4 / 4 | 1 MiB | 5% | 1,400 | 5k |
| `overload` | 4,000 | 4 / 8 | 4 KiB | 5% | 700 | 100k → 1000k → 100k |
| `smt` | 1,024 | 8 / 4 | 4 KiB | 5% | 700 | 700k |
| `short` | 48 | 4 / 4 | 64 B | 0% | 350 | 900k |
| `medium` | 24 | 3 / 4 | 4 KiB | 5% | 700 | 800k |
| `header` | 16 | 3 / 3 | 0 | 0% | 700 | 1200k |
| `neighbors` | 512 | 8 / 6 | 4 KiB | 0% | 350 | 500k |
| `shared` | 256 | 6 / 4 | 4 KiB | 0% | 1,400 | 1000k |
| `storage` | 128 | 4 / 4 | 4 KiB | 0% | 1,400 | 250k |
| `cold` | 32 | 5 / 6 | 64 KiB | 50% | 1,400 | 60k |
| `disk` | 128 | 4 / 4 | 4 KiB | 0% | 1,400 | 250k |

</details>

## Main comparison

**4,000 streams on five server cores.** Three writers beat the two
original writers in every block. Timely rate improved by 19–20%
against the two controls. The server delivered 1,137 MiB/s of useful
payload. It spent one more core, raising estimated CPU time per
verified reply from 15.80 to 16.31 µs.

Median p99 fell from 1,094 to 70 µs. The individual automatic p99
values were 67, 74, 73, 67, 2,767, 66, 61 and 2,914 µs. In the two
slow runs, the writers collectively spent 187 and 116 ms/s runnable
and waiting for a CPU, compared with at most 2.1 ms/s in the others.
Those two runs lost 6.31% and 5.28% of sent GETs to timeouts.
Their p99 still exceeded 2 ms after excluding client pacing.
These counters show an association. They cannot explain any single
timeout. The automatic median timeout rate was 0.00054%, which
rounds to 0.00% in the table.

**128 streams on different CPU sets.** On four server cores
(`fan`), automatic operation beat both controls in seven of eight
blocks. The 1% rate improvement was similar to the control variation.
On three cores the paired gain was 69–76%. One writer let the three
roles fit on three cores. Aggregate writer wait for a CPU fell from
907 to 0.04 ms/s. The aggregate gain hides uneven send rates. Jain’s
index of GETs sent rose from 0.243 to just 0.467 out of 1. The
quietest client sent about ten GETs over both phases. On six cores
the automatic server used 1.83 extra cores with slightly lower
throughput. The four generators shared the remaining two physical
cores in that case.

**Lower load.** At eight streams with 700k/s offered, the throughput
change was smaller than the difference between the two controls.
The server saved 0.68 core and added 12 µs to paired p99 against A.
At 20k/s with 128 streams it used 0.76 cores instead of 1.70, with
a 0.17% drop in paired rate. The `idle` test offers 1,000/s.
See the [fragmented request check](#fragmented-requests-and-stalled-peers)
for a pause with no complete GETs.

**Latency tradeoffs.** The two-core case (`share`) gained throughput
at the cost of 304–338 µs of paired p99. At the 125 µs server
target (`tight`) the automatic mean estimate was 55 µs. Client p99
varied substantially, even between the two identical controls. The
64 KiB case (`wide`) also showed substantial run-to-run variation.

| Case | Timely GETs/s | Paired rate vs A / B | A/A | Won / lost to both | Answer p99, µs | Timeout % | Server cores |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `single` | 153,870 → 156,842 | +1.7% / +2.2% | 3.5% | 4 / 0 | 101 → 105 | 0.13 → 0.01 | 1.14 → 0.67 |
| `bulk` | 683,178 → 697,869 | +2.4% / +2.3% | 4.5% | 5 / 1 | 134 → 146 | 0.02 → 0.01 | 2.99 → 2.31 |
| `fan` | 299,798 → 303,650 | +1.0% / +1.2% | 1.0% | 7 / 1 | 565 → 516 | 0.29 → 0.01 | 3.99 → 3.99 |
| `busy` | 251,482 → 306,282 | +20.2% / +19.4% | 1.9% | 8 / 0 | 1,094 → 70 | 5.28 → 0.00 | 3.98 → 5.00 |
| `light` | 20,000 → 19,966 | -0.2% / -0.2% | 0.1% | 1 / 4 | 53 → 57 | 0.00 → 0.02 | 1.70 → 0.76 |
| `idle` | 1,000 → 1,000 | ≈0% / ≈0% | 0.0% | 0 / 1 | 90 → 91 | 0.00 → 0.00 | 0.12 → 0.07 |
| `tight` | 298,379 → 298,867 | +0.1% / +1.6% | 1.3% | 3 / 1 | 405 → 421 | 0.44 → 0.37 | 4.00 → 4.00 |
| `miss` | 344,212 → 345,580 | +0.5% / +0.6% | 0.4% | 7 / 0 | 506 → 398 | 0.25 → 0.01 | 4.00 → 4.00 |
| `three` | 157,219 → 278,060 | +69.2% / +76.2% | 2.8% | 8 / 0 | 687 → 493 | 0.14 → 0.08 | 2.85 → 2.96 |
| `six` | 238,382 → 237,488 | -0.4% / -0.4% | 0.3% | 2 / 5 | 181 → 91 | 0.07 → 0.02 | 3.99 → 5.81 |
| `share` | 158,329 → 174,305 | +9.3% / +6.5% | 6.9% | 7 / 0 | 665 → 962 | 0.21 → 0.35 | 1.97 → 1.94 |
| `wide` | 70,915 → 75,280 | +5.4% / +3.1% | 12.7% | 3 / 0 | 1,860 → 1,802 | 1.00 → 1.05 | 3.20 → 3.02 |
| `spike` | 299,145 → 303,193 | +1.5% / +1.8% | 1.0% | 6 / 0 | 623 → 504 | 0.43 → 0.18 | 4.00 → 3.99 |
| `pulse` | 179,955 → 179,559 | ≈0% / ≈0% | 0.4% | 4 / 3 | 35 → 55 | 0.00 → 0.04 | 3.99 → 3.70 |

## Normal launch with all CPUs available

Both processes inherited all 16 logical CPUs. Linux placed every
thread on the host's eight physical cores and their siblings. The
startup probe selected **four writers in all 48 runs**. The original
release used two. This is the closest test here to starting the
service and benchmark from a shell on this machine.

**4,000 connections.** The new server beat both controls on timely
GETs/s in every block. It used about 1.8 more CPU cores. Estimated
CPU time per completed reply fell from 18.17 to 17.77 µs. Sent
counts were more even across streams, with Jain’s index rising from
0.799 to 0.993. Tail latency varied widely. Automatic p99 exceeded
the 2 ms deadline in four of eight runs, ranging from 266 to
3,672 µs. The two control rates also differed substantially.
The median absolute difference between them was 14.1%.

**1,024 connections.** Both comparisons gave a 39% paired gain.
Timeouts fell from 2.64% to 0.40%. The extra two cores raised
CPU per completion from 15.20 to 16.42 µs. This workload uses
all hits, with a 1,400 µs server target.

**128 connections.** The automatic server lost 4.4–5.5% of throughput,
consumed two more cores and lowered accepted p99 from 629 to 38 µs.
All eight automatic p99 values were at or below 40 µs when rounded.
With four writers, 0.7% of sends went through the socket rings.
Each writer had fewer ready sockets to combine.

**Eight connections.** At 700k/s offered the rate change was within
the control variation. With 1.5M/s offered the new server lost to
both controls every time, even though the paired differences were
smaller than the typical absolute difference between the controls.
Accepted p99 increased about 50 µs. The [writer sweep](tuning-trials.md#changing-only-the-writer-count)
also found that two writers delivered more timely GETs at this load.

| Case | Timely GETs/s | Paired rate vs A / B | A/A | Won / lost to both | Answer p99, µs | Timeout % | Server cores |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `bulk` | 690,455 → 691,884 | -0.1% / -0.5% | 0.8% | 4 / 4 | 140 → 157 | 0.04 → 0.02 | 3.13 → 2.74 |
| `fan` | 299,888 → 283,864 | -5.5% / -4.4% | 1.4% | 0 / 7 | 629 → 38 | 0.34 → 0.00 | 3.98 → 5.99 |
| `busy` | 215,704 → 319,024 | +42.0% / +49.5% | 14.1% | 8 / 0 | 2,036 → 1,847 | 5.95 → 1.29 | 3.97 → 5.81 |
| `mixed` | 833,884 → 846,618 | +1.5% / +2.0% | 1.3% | 8 / 0 | 83 → 122 | 0.35 → 0.10 | 2.81 → 2.10 |
| `many` | 258,723 → 361,929 | +38.5% / +38.8% | 4.8% | 8 / 0 | 2,034 → 1,277 | 2.64 → 0.40 | 3.99 → 5.92 |
| `peak` | 960,708 → 884,309 | -6.1% / -3.8% | 6.5% | 0 / 8 | 111 → 160 | 0.21 → 0.01 | 3.71 → 3.43 |

## Rechecking the difficult cases

The first full evaluation identified two large regressions. We
changed [how a busy stream borrows credits](tuning-trials.md#when-fair-sharing-breaks-a-useful-batch)
and [how many writers to start](autotuning.md#choosing-writers)
before repeating these cases with new seeds.

* **Small replies on three cores.** With 32 streams, 64-byte values
  and half misses, the first candidate lost about 40%. With the
  lending correction the server won every block against both
  controls. It delivered 846,792/s at 188 µs p99. A single writer
  kept up with demand. The quietest stream sent a median 56,744
  GETs over the run, up from 354, with the same client. The sent
  fairness index rose from 0.785 to 0.999.
* **1,024 streams.** On five server cores with the generators
  elsewhere (`many`), three writers delivered a 15% paired rate
  gain. P99 fell from 2,017 to 507 µs. When the generators ran
  on siblings of server CPUs (`smt`), the new four-writer server
  still lost to both controls in all eight blocks. Throughput fell
  11% and CPU time per completed GET rose from 14.53 to 24.28 µs.
  The two cases also differ in the offered rate, misses, number
  of generators and server target. See the [controlled placement
  comparison](#how-core-sharing-changes-the-result).
* **Peak with eight connections.** With four server cores and
  1.5M/s offered, timely throughput reached 1,001,319/s, or
  3,716 MiB/s. The paired gain of about 4% was close to the 3.7%
  control variation. Two writers saved 0.72 core compared with
  the original two-writer server, at the cost of 43 µs of p99.
  The normal launch selected four writers and lost throughput.
* **Missed deadlines.** With 1 MiB values, both servers missed
  roughly one in twenty deadlines. With four server cores and
  4,000 clients stepping to 1M/s offered, about one in ten timed
  out. Neither case established a consistent throughput advantage.
  Both automatic server means were below their targets. The local
  estimate cannot account for client pacing or the time in TCP.

| Case | Timely GETs/s | Paired rate vs A / B | A/A | Won / lost to both | Answer p99, µs | Timeout % | Server cores |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `peak` | 949,112 → 1,001,319 | +4.3% / +3.9% | 3.7% | 6 / 1 | 111 → 155 | 0.21 → 0.00 | 3.69 → 2.97 |
| `mixed` | 591,137 → 846,792 | +41.6% / +41.4% | 1.7% | 8 / 0 | 232 → 188 | 0.53 → 0.09 | 2.38 → 1.53 |
| `many` | 285,072 → 327,637 | +15.2% / +15.1% | 1.7% | 7 / 1 | 2,017 → 507 | 2.53 → 0.07 | 3.99 → 5.00 |
| `empty` | 343,628 → 348,121 | +0.7% / +0.6% | 0.5% | 6 / 1 | 659 → 476 | 0.30 → 0.06 | 3.99 → 3.99 |
| `heavy` | 1,745 → 1,835 | +7.9% / +4.9% | 6.7% | 4 / 2 | 3,105 → 2,944 | 5.63 → 4.94 | 1.10 → 1.06 |
| `overload` | 244,994 → 243,965 | -0.6% / -1.0% | 3.4% | 0 / 4 | 3,348 → 3,241 | 10.15 → 10.02 | 3.97 → 3.93 |
| `smt` | 275,186 → 245,478 | -11.2% / -11.4% | 0.8% | 0 / 8 | 476 → 47 | 0.26 → 0.05 | 4.00 → 5.96 |

## Five fresh workloads

We set these five combinations aside before settling on the final
credit and writer rules. No observation from this group contributed
to either rule. The same executable ran all the final comparisons.

* **Smaller deployments.** On three server cores, 24 connections
  with 4 KiB values (`medium`) gained 74% and sent much more evenly.
  The quietest client sent about 32,872 GETs across both phases
  against 204 on A. With 16 streams of empty hits (`header`) the
  server reached 1.20M/s. Empty hits need no file read or value
  transfer. Both cases used a single writer.
* **64-byte values.** With 48 streams (`short`) the new server
  used 1.20 fewer cores. It beat both controls seven times, with
  paired rate gains smaller than the control variation. P99 rose
  about 110 µs while the timeout fraction fell.
* **Competing for physical cores.** With 512 streams, eight server
  cores and six generators on sibling CPUs (`neighbors`), four
  writers raised throughput by 38%. They used 1.79 more cores.
  With 256 streams on six server cores and four co-located
  generators (`shared`), four writers lost to both controls
  seven times. Throughput fell 5–11% while p99 fell from 202 to
  42 µs. CPU cost rose from 15.11 to 25.57 µs per completed GET.
  The startup probe cannot predict which cores will be busy
  when clients arrive.

| Case | Timely GETs/s | Paired rate vs A / B | A/A | Won / lost to both | Answer p99, µs | Timeout % | Server cores |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `short` | 886,259 → 897,105 | +1.3% / +4.3% | 5.8% | 7 / 0 | 97 → 211 | 0.37 → 0.10 | 3.04 → 1.84 |
| `medium` | 450,529 → 777,741 | +73.7% / +73.7% | 2.7% | 8 / 0 | 375 → 342 | 0.54 → 0.03 | 2.50 → 2.19 |
| `header` | 608,444 → 1,198,598 | +96.3% / +95.3% | 3.7% | 8 / 0 | 461 → 110 | 0.43 → 0.01 | 2.64 → 1.58 |
| `neighbors` | 257,802 → 364,917 | +38.4% / +37.6% | 10.6% | 8 / 0 | 1,911 → 1,392 | 1.25 → 0.42 | 3.99 → 5.77 |
| `shared` | 264,715 → 233,842 | -11.3% / -4.9% | 5.7% | 0 / 7 | 202 → 42 | 0.13 → 0.08 | 4.00 → 5.98 |

## How core sharing changes the result

Hold the server on four CPUs, using two writers, and run 1,024
connections with 4 KiB values, 5% misses, a 700 µs target and
700k/s offered. With `apart`, the four generators run on separate
physical cores. With `smt`, the same generators run on the other
hardware thread of each server core. We verified that the records
match within each seed apart from the case name and generator CPUs.

**Moving only the generators reduced timely throughput every time.**
The median within-seed loss was 21.7% on the automatic server,
20.3% on control A and 19.2% on B. CPU use stayed at four cores.
On the automatic server, CPU time per completed GET rose from
14.60 to 18.58 µs while p99 fell from 1,395 to 73 µs. The same
700k/s offer generated 276,035 sends/s on separate cores and
215,221/s on shared cores. A load generator sharing physical
execution resources can change both the workload it delivers and
the rate the service can sustain.

The following rows compare releases at each placement. With the
same number of writers, the automatic server was within control
variation on separate cores. It lost 1.0–1.7% on shared cores.
The much larger `smt` loss in the earlier table occurs with eight
available server cores and four writers. The [placement study](tuning-trials.md#isolating-physical-core-contention)
shows how that choice leaves fewer physical cores free for the
generators.

| Case | Timely GETs/s | Paired rate vs A / B | A/A | Won / lost to both | Answer p99, µs | Timeout % | Server cores |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `apart` | 273,035 → 273,252 | +0.4% / +1.3% | 1.7% | 3 / 1 | 1,270 → 1,395 | 1.07 → 0.96 | 4.00 → 4.00 |
| `smt` | 217,956 → 215,221 | -1.0% / -1.7% | 0.7% | 0 / 6 | 75 → 73 | 0.00 → 0.00 | 4.00 → 4.00 |

### Pinning each service thread

With a separate CPU assigned to each service thread the 4,000-stream
gain held at about 20%, with one more server core in use. Automatic
p99 ranged from 62 to 2,385 µs. One block exceeded the deadline.

Light-load p99 was sensitive to placement and execution order.
At 20k/s, separate median p99 rose from 74 to 598 µs while the
median **paired** change was only +8 µs against A and +14 µs
against B. The controls themselves differed by 531 µs in median
absolute p99. The automatic server saved 0.90 core. At 1,000/s,
even the control failed to sustain the offer in some runs. The
default server leaves thread placement to Linux.

| Case | Timely GETs/s | Paired rate vs A / B | A/A | Won / lost to both | Answer p99, µs | Timeout % | Server cores |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `bulk` | 693,986 → 689,212 | -0.7% / -1.3% | 0.3% | 2 / 4 | 135 → 152 | 0.01 → 0.02 | 2.91 → 2.32 |
| `fan` | 299,349 → 304,848 | +1.6% / +2.0% | 1.7% | 6 / 0 | 568 → 486 | 0.28 → 0.01 | 3.99 → 4.00 |
| `busy` | 253,568 → 307,175 | +20.7% / +19.7% | 2.0% | 8 / 0 | 922 → 72 | 5.23 → 0.00 | 3.99 → 5.00 |
| `light` | 19,919 → 19,759 | -0.2% / +0.8% | 2.8% | 2 / 2 | 74 → 598 | 0.07 → 0.22 | 1.66 → 0.76 |
| `idle` | 955 → 969 | +1.3% / +0.8% | 5.1% | 4 / 1 | 1,536 → 1,288 | 0.56 → 0.30 | 0.12 → 0.06 |
| `six` | 239,951 → 238,989 | -0.5% / -0.5% | 0.4% | 2 / 4 | 122 → 43 | 0.00 → 0.00 | 3.99 → 5.90 |

### One CPU for the server

Here the receiver, query worker and all writers share a single
logical CPU. Each trial uses 900 ms of warmup and 900 ms measured.
The automatic server chose one writer and disabled extra idle
checks. It beat both controls in all eight blocks at both loads.

Eight connections delivered nearly triple the original throughput
at the cost of 66–85 µs of paired p99. With 128 streams the rate
more than doubled, but a small number of clients still generated
most of the work. Jain’s index of GETs sent moved from 0.076 to
0.160. On both servers, the median stream sent only 18 requests
across the full 1.8 s. A high aggregate rate gives little assurance
about service to an individual client here.

| Case | Timely GETs/s | Paired rate vs A / B | A/A | Won / lost to both | Answer p99, µs | Timeout % | Server cores |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `bulk` | 138,563 → 402,520 | +189.1% / +186.2% | 9.2% | 8 / 0 | 301 → 367 | 0.30 → 0.02 | 1.00 → 1.00 |
| `fan` | 49,486 → 109,463 | +110.2% / +133.1% | 11.2% | 8 / 0 | 506 → 535 | 0.49 → 0.16 | 1.00 → 1.00 |

## File reads and cache state

Each trial ran for 1.2 s without warmup. We asked Linux to evict
only the generated record file before launch. The `storage` and
`cold` files contain 256 MiB of records and `disk` contains 1 GiB.
The first read column shows the process's storage read count in MiB
through 100 ms before the end. The second covers the middle 1.0 s.
All three tests caused substantial physical reads. The cache could
still serve repeated requests as the trial progressed.

**No clear throughput winner.** The two controls differed by about
11% on the smaller files. With the 1 GiB file the automatic release
lost 5.8% against one control and gained 1.2% against the other.
Median peak concurrent reads rose from 32 to 78 on that file. The
server saved 0.41 core in paired runs against A and reached the
rate threshold about 150 ms sooner at the median.

The automatic server also reduced CPU use with 64 KiB values and
half misses (`cold`), saving 0.65 core. The tradeoff was higher
answer p99. Paired p99 rose 164 µs against A and 702 µs against B.
The median absolute difference between A and B was 672 µs.

| Case | Timely GETs/s | Paired rate vs A / B | A/A | Won / lost to both | Answer p99, µs | Timeout % | Server cores |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `storage` | 183,974 → 190,329 | +1.8% / +8.3% | 11.1% | 4 / 1 | 1,667 → 1,558 | 0.52 → 0.31 | 3.68 → 3.53 |
| `cold` | 53,857 → 53,522 | -0.4% / -7.3% | 10.5% | 2 / 4 | 1,263 → 1,443 | 0.28 → 0.28 | 2.57 → 1.94 |
| `disk` | 147,235 → 144,288 | -5.8% / +1.2% | 4.9% | 3 / 4 | 1,861 → 1,830 | 0.67 → 0.65 | 3.54 → 3.14 |

| Case | Read MiB including setup | Mid-phase MiB | Peak concurrent reads | Mean server µs | Convergence ms |
| --- | ---: | ---: | ---: | ---: | ---: |
| `storage` | 255.7 → 255.8 | 252.4 → 249.5 | 32 → 64 | 67 → 84 | 650 → 600 |
| `cold` | 255.8 → 255.7 | 187.3 → 186.4 | 31 → 32 | 79 → 83 | 450 → 450 |
| `disk` | 529.7 → 529.6 | 523.8 → 522.2 | 32 → 78 | 162 → 176 | 800 → 650 |

## What actually reached io_uring

Commit `3eab77c` introduced io_uring for grouped socket sends.
Both the control and the current server keep that division of work.
The receiver uses epoll for readiness and makes nonblocking socket
reads. Each hit with a nonempty value issues a file read through
io_uring. Idle query workers can wait on that ring in epoll. Writers
send one ready socket directly with a vectored write. They use
io_uring when several sockets are ready at the same time, then reap
the group before moving on. An unwritable socket waits for epoll.
The brief queue checks before parking acquire no spinlock.

The following counters cover full automatic runs. A send is one
socket operation. Several replies for that socket can share it.
A ring group submits operations for different sockets. The ring
share counts socket operations, independent of how many replies or
TCP packets each one produces. CPU columns are the median sampled
cores for the three roles, summing all writers in each run.

| Case | GETs/read | Replies/send | Sends via ring | Sends/group | Receiver cores | Query cores | Writer cores |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `single` | 15.99 | 15.99 | 0.0% | — | 0.15 | 0.25 | 0.26 |
| `bulk` | 15.85 | 8.82 | 51.3% | 2.23 | 0.44 | 0.77 | 1.05 |
| `fan` | 1.00 | 1.02 | 94.1% | 3.70 | 1.00 | 1.00 | 2.00 |
| `busy` | 1.00 | 1.00 | 11.4% | 2.31 | 1.00 | 1.00 | 3.00 |
| `light` | 1.00 | 1.00 | 12.6% | 2.13 | 0.28 | 0.21 | 0.28 |
| `three` | 1.00 | 1.76 | 99.8% | 7.96 | 0.98 | 1.00 | 0.99 |
| `six` | 1.00 | 1.00 | 3.7% | 2.91 | 1.00 | 1.00 | 3.81 |
| `wide` | 1.00 | 1.00 | 58.7% | 2.79 | 0.67 | 0.66 | 1.69 |
| `mixed` | 12.77 | 8.43 | 92.2% | 4.09 | 0.45 | 0.42 | 0.66 |
| `many` | 1.00 | 1.00 | 16.7% | 2.67 | 1.00 | 1.00 | 3.00 |
| `smt` | 1.00 | 1.00 | 1.5% | 3.08 | 1.00 | 1.00 | 3.96 |
| `neighbors` | 1.00 | 1.00 | 58.8% | 2.64 | 1.00 | 1.00 | 3.77 |

At 128 connections on four cores, 94.1% of sends used the ring,
with about 3.7 sockets per group. With 4,000 connections and a
third writer, only 11.4% did. The same 128-connection workload
on a normal launch selected four writers and used the ring for
0.7% of sends. One ready socket per writer is enough to keep
several writers sending at once without any cross-socket group.

A single busy client sent nearly 16 GETs per read. The single
writer combined about 16 replies at a time with direct vectored
writes. These measurements separate the two types of batching.
More open connections alone do not guarantee larger ring submissions.

### How much checking happens while a thread waits?

In a normal launch the query thread used a full core both at
eight connections under peak offer and at 128 connections. It
made **0.22 versus 60.62** extra checks for work per completed GET.
The same CPU utilization can accompany very different amounts
of useful work.

The receiver polls epoll with a zero timeout. The query worker and
each writer can try their own queues again before parking. Counts
below are per completed GET over all phases unless marked per 1,000.
A writer hit means work arrived during that series of checks. A park
means the thread took its waiting path. It can still find work before
sleeping. These events count work gaps. No spinlock is involved.

Writer columns sum all writers. CPU is sampled during the measured
phase. These counters cannot tell us the exact fraction of CPU spent
checking or the time a wakeup would have taken.

| Case | Writers | Query cores | Writer cores | Receiver polls | Query checks | Writer checks | Writer hits per 1k | Writer parks per 1k |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `bulk` | 4 | 0.84 | 1.39 | 0.75 | 0.06 | 1.45 | 0.9 | 74.5 |
| `peak` | 4 | 1.00 | 1.82 | 0.80 | 0.22 | 1.78 | 1.3 | 79.2 |
| `fan` | 4 | 1.00 | 3.99 | 5.01 | 60.62 | 271.06 | 946.1 | 14.6 |
| `many` | 4 | 1.00 | 3.92 | 2.13 | 15.48 | 48.42 | 135.1 | 30.4 |
| `busy` | 4 | 1.00 | 3.82 | 1.79 | 13.39 | 59.79 | 160.4 | 43.8 |
| `mixed` | 4 | 0.49 | 1.07 | 0.96 | 0.19 | 0.83 | 1.1 | 43.8 |

<details>

<summary>Queue checks with separate CPU allocations</summary>

| Case | Writers | Query cores | Writer cores | Receiver polls | Query checks | Writer checks | Writer hits per 1k | Writer parks per 1k |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `single` | 1 | 0.25 | 0.26 | 0.45 | 0.14 | 1.87 | 0.0 | 62.5 |
| `bulk` | 2 | 0.77 | 1.05 | 0.72 | 0.04 | 0.70 | 0.7 | 45.0 |
| `fan` | 2 | 1.00 | 2.00 | 4.67 | 54.61 | 1.32 | 10.2 | 4.7 |
| `busy` | 3 | 1.00 | 3.00 | 4.19 | 48.60 | 91.58 | 436.4 | 1.2 |
| `light` | 2 | 0.21 | 0.28 | 6.65 | 2.43 | 25.40 | 2.1 | 899.5 |
| `idle` | 2 | 0.02 | 0.02 | 7.30 | 14.43 | 58.53 | 0.0 | 1000.8 |
| `three` | 1 | 1.00 | 0.99 | 1.77 | 73.02 | 0.08 | 0.0 | 1.0 |
| `six` | 4 | 1.00 | 3.81 | 7.00 | 80.25 | 411.76 | 801.2 | 98.3 |

</details>

At 128 streams with all CPUs available the four writers collectively
made 271 checks per reply. They found work before parking frequently,
and answer p99 was low. Even so, CPU time per completion rose by
almost 8 µs compared with the original server. A policy that saves
wakeups can be expensive when several queues are short.

### What happens if we park immediately?

For `normal-waits` we changed only the extra queue checks. One
experiment build, four writers, inherited CPUs, eight matched seeds
and one second each of warmup and measurement. The receiver always
uses its usual policy. An immediate park still checks for work during
the transition to sleep. Each change below compares with the same
build using automatic waits on both the query worker and writers.

| Connections | Park immediately on | Paired rate change | Rate wins | Δ accepted p99, µs | Δ timeout, points | Δ cores |
| ---: | --- | ---: | ---: | ---: | ---: | ---: |
| 8 at 1.5M/s | Query | −0.85% | 3/8 | +3 | +0.001 | −0.04 |
| 8 at 1.5M/s | Writers | −4.16% | 3/8 | +7 | +0.002 | −0.11 |
| 8 at 1.5M/s | Both | −1.82% | 2/8 | +4 | +0.005 | −0.08 |
| 128 | Query | +5.13% | 7/8 | +18 | +0.105 | −0.37 |
| 128 | Writers | +1.84% | 7/8 | +13 | +0.173 | −0.90 |
| 128 | Both | +3.75% | 6/8 | +37 | +0.028 | −1.14 |
| 4,000 | Query | +1.30% | 5/8 | −82 | −0.149 | −0.16 |
| 4,000 | Writers | +0.76% | 5/8 | −28 | −0.017 | −0.30 |
| 4,000 | Both | +0.64% | 5/8 | +40 | +0.039 | −0.48 |

At 128 connections, parking the query thread raised timely rate
from 281,999 to 295,472/s. Median p99 rose from 40 to 57 µs. Query
CPU fell from 1.00 to 0.76 core. The writer threads collectively
fell from 3.99 to 3.86 cores. Parking both sets of threads reduced
total CPU from 5.99 to 4.85 cores. Some of the CPU cost observed in
the normal launch is avoidable at this load.

At eight connections the query thread still used 0.99 core when
told to park immediately. At 4,000 connections, all three changes
saved CPU but the rate gains were inconsistent. Parking changes
when threads run and how many replies accumulate. The CPU differences
include those effects. We kept the adaptive waits. The main weakness
is that an individual thread can justify another check by saving a
wakeup even when the whole service would benefit from yielding.

## Latency, memory and admission

CPU per completion includes verified late replies. Mean server
residence, peak queue length, buffer use and credit limits cover the
whole run. The other single values are for automatic operation.
Peak frames count simultaneous payloads in use. The physical cap
limits response storage. The process also holds an index, connection
state, ring storage and channels. Only values that require file reads
need a pooled frame. Unanswered counts cover the measured phase.
All peaks and counters below are medians of per-run values, rounded
for display.

In **all 360 automatic trials** in the final comparison, the
run-wide estimated mean was below the configured target. The server
estimates residence using depth sampled at retirement and elapsed
busy time. Depth at retirement can differ from time-weighted depth.
A run-wide mean can also hide bad intervals and individual deadlines.

Across all phases the automatic server received 293,084,269 GETs,
completed 292,346,886 and refused 737,383. Of these, 718,476 reached
the global limit and 18,907 reached a per-stream limit. There were
no blocked-stream or zero-budget refusals. Each connection sent at
least one request. The receiver recorded 2,181,612 full drains and
14,308 intermediate count windows. That gives exactly **4,377,532
service clock reads**. Their frequency ranged from one per 10,000
retirements to two per isolated GET. The archive retains the last
32 changes to the admission limit in each run, or the full list if shorter.

Across all 360 runs, peak outstanding GETs reached 418, peak
queued GETs 349, peak concurrent file reads 110 and maximum allocated
response frames 412. The highest simultaneous frame utilization was
53.1% of the allowed pool, with 1 MiB values. These maxima occurred
in different trials. No benchmark exhausted the allowed production
pool or hit the 4,096-GET channel ceiling.

<details>

<summary>Useful payload, CPU, admission and memory by workload</summary>

| Case | MiB/s | CPU µs per completion | Mean server µs | Peak queued | Peak frames / cap | Writers | Initial → final credits | Unanswered |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `single` | 612.7 | 7.45 → 4.24 | 33 → 34 | 28 | 28 / 2,048 | 1 | 64 → 64 | 0 |
| `bulk` | 2,589.7 | 4.36 → 3.32 | 68 → 77 | 128 | 138 / 2,048 | 2 | 64 → 161 | 42 |
| `fan` | 1,126.8 | 13.29 → 13.15 | 91 → 86 | 46 | 116 / 2,048 | 2 | 64 → 129 | 44 |
| `busy` | 1,136.6 | 15.80 → 16.31 | 330 → 20 | 60 | 72 / 2,048 | 3 | 64 → 77 | 2 |
| `light` | 74.1 | 85.07 → 38.30 | 37 → 41 | 46 | 64 / 2,048 | 2 | 64 → 70 | 0 |
| `idle` | 3.7 | 119.87 → 66.60 | 55 → 56 | 1 | 1 / 2,048 | 2 | 64 → 64 | 0 |
| `tight` | 1,109.1 | 13.39 → 13.37 | 56 → 55 | 32 | 64 / 2,048 | 2 | 32 → 64 | 1,231 |
| `miss` | 0.0 | 11.60 → 11.56 | 53 → 52 | 50 | 0 / 2,048 | 2 | 64 → 138 | 35 |
| `three` | 1,031.9 | 18.08 → 10.69 | 179 → 239 | 48 | 122 / 2,048 | 1 | 64 → 130 | 114 |
| `six` | 881.3 | 16.74 → 24.45 | 24 → 17 | 50 | 75 / 2,048 | 4 | 64 → 84 | 44 |
| `share` | 5.3 | 12.33 → 11.11 | 200 → 200 | 64 | 42 / 2,048 | 1 | 32 → 64 | 426 |
| `wide` | 4,705.0 | 44.71 → 39.80 | 168 → 154 | 64 | 64 / 1,023 | 3 | 64 → 64 | 624 |
| `spike` | 1,125.1 | 13.35 → 13.16 | 66 → 75 | 44 | 110 / 2,048 | 2 | 64 → 112 | 614 |
| `pulse` | 666.3 | 22.17 → 20.59 | 18 → 24 | 24 | 32 / 2,048 | 2 | 32 → 25 | 88 |
| `peak` | 3,715.8 | 3.89 → 3.00 | 64 → 95 | 128 | 163 / 2,048 | 2 | 64 → 181 | 33 |
| `mixed` | 25.8 | 4.11 → 1.82 | 77 → 77 | 232 | 168 / 2,048 | 1 | 32 → 317 | 893 |
| `many` | 1,279.8 | 13.85 → 15.26 | 230 → 29 | 50 | 105 / 2,048 | 3 | 64 → 100 | 282 |
| `empty` | 0.0 | 11.62 → 11.46 | 68 → 58 | 60 | 0 / 2,048 | 2 | 64 → 120 | 233 |
| `heavy` | 1,737.9 | 590.02 → 553.97 | 1,002 → 1,092 | 19 | 32 / 64 | 2 | 64 → 64 | 0 |
| `overload` | 905.3 | 15.70 → 15.52 | 161 → 167 | 93 | 115 / 2,048 | 2 | 64 → 108 | 22,582 |
| `smt` | 910.9 | 14.53 → 24.28 | 60 → 19 | 93 | 123 / 2,048 | 4 | 64 → 134 | 150 |
| `short` | 54.8 | 3.42 → 2.05 | 47 → 88 | 306 | 326 / 2,048 | 2 | 64 → 364 | 1,010 |
| `medium` | 2,886.2 | 5.52 → 2.82 | 122 → 137 | 288 | 343 / 2,048 | 1 | 64 → 388 | 236 |
| `header` | 0.0 | 4.32 → 1.38 | 91 → 48 | 228 | 0 / 2,048 | 1 | 64 → 279 | 120 |
| `neighbors` | 1,425.5 | 15.38 → 15.91 | 247 → 45 | 94 | 130 / 2,048 | 4 | 64 → 126 | 1,748 |
| `shared` | 913.4 | 15.11 → 25.57 | 44 → 17 | 55 | 96 / 2,048 | 4 | 64 → 106 | 222 |
| `storage` | 743.5 | 20.02 → 18.46 | 67 → 84 | 48 | 84 / 2,048 | 2 | 64 → 91 | 486 |
| `cold` | 1,670.5 | 48.73 → 36.33 | 79 → 83 | 58 | 32 / 1,023 | 3 | 64 → 64 | 58 |
| `disk` | 563.6 | 23.90 → 21.76 | 162 → 176 | 48 | 92 / 2,048 | 2 | 64 → 92 | 728 |

</details>

<details>

<summary>How work was shared across streams and why the server refused GETs</summary>

Counts here include all phases. Quietest and median refer to GETs sent per stream. Jain’s index is 1 when every stream sends the same positive number of GETs. It measures how evenly the clients sent work. The original client reports timely completions only in aggregate. Single refusal counts refer to the automatic server. Separate medians need not add up to the median total.

| Case | Jain’s index | Quietest stream | Median stream | Total refusals | Global | Per stream | Blocked |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `single` | 1.000 → 1.000 | 367,564 → 376,780 | 367,564 → 376,780 | 484 → 0 | 0 | 0 | 0 |
| `bulk` | 1.000 → 1.000 | 196,252 → 203,875 | 200,450 → 208,812 | 624 → 300 | 256 | 48 | 0 |
| `fan` | 0.990 → 0.994 | 3,382 → 3,660 | 5,522 → 5,473 | 2,688 → 677 | 674 | 2 | 0 |
| `busy` | 0.916 → 1.000 | 18 → 181 | 170 → 184 | 41,128 → 584 | 584 | 0 | 0 |
| `light` | 1.000 → 1.000 | 346 → 346 | 362 → 361 | 159 → 162 | 162 | 0 | 0 |
| `idle` | 1.000 → 1.000 | 300 → 300 | 300 → 300 | 0 → 0 | 0 | 0 | 0 |
| `tight` | 0.992 → 0.995 | 3,436 → 4,097 | 5,400 → 5,414 | 3,105 → 3,072 | 3,012 | 33 | 0 |
| `miss` | 0.993 → 0.996 | 4,244 → 4,970 | 6,212 → 6,145 | 2,064 → 484 | 482 | 2 | 0 |
| `three` | 0.243 → 0.467 | 10 → 10 | 61 → 106 | 684 → 588 | 484 | 128 | 0 |
| `six` | 0.997 → 0.998 | 3,688 → 3,798 | 4,248 → 4,255 | 876 → 430 | 425 | 5 | 0 |
| `share` | 0.339 → 0.412 | 10 → 11 | 122 → 536 | 743 → 1,261 | 1,230 | 26 | 0 |
| `wide` | 0.945 → 0.943 | 52 → 49 | 1,398 → 1,472 | 1,466 → 1,498 | 1,492 | 0 | 0 |
| `spike` | 0.995 → 0.999 | 2,216 → 2,744 | 3,213 → 3,225 | 1,634 → 795 | 790 | 8 | 0 |
| `pulse` | 1.000 → 1.000 | 2,012 → 1,986 | 2,049 → 2,045 | 252 → 476 | 476 | 0 | 0 |
| `peak` | 0.999 → 1.000 | 271,052 → 282,860 | 282,064 → 295,583 | 4,954 → 384 | 265 | 142 | 0 |
| `mixed` | 0.785 → 0.999 | 354 → 56,744 | 50,974 → 61,950 | 7,846 → 2,910 | 2,688 | 201 | 0 |
| `many` | 0.776 → 0.998 | 20 → 571 | 731 → 754 | 19,861 → 3,418 | 3,418 | 0 | 0 |
| `empty` | 0.987 → 0.997 | 2,806 → 5,101 | 6,238 → 6,236 | 2,992 → 1,270 | 1,266 | 4 | 0 |
| `heavy` | 0.771 → 0.729 | 14 → 14 | 132 → 133 | 0 → 0 | 0 | 0 | 0 |
| `overload` | 0.885 → 0.891 | 46 → 45 | 126 → 127 | 24,050 → 22,857 | 22,857 | 0 | 0 |
| `smt` | 0.998 → 0.992 | 530 → 476 | 647 → 572 | 6,036 → 1,628 | 1,626 | 1 | 0 |
| `short` | 1.000 → 1.000 | 40,124 → 44,234 | 43,207 → 44,823 | 8,158 → 3,132 | 3,086 | 46 | 0 |
| `medium` | 0.691 → 0.978 | 204 → 32,872 | 59,122 → 76,129 | 6,138 → 2,312 | 1,990 | 331 | 0 |
| `header` | 0.833 → 1.000 | 2,045 → 178,628 | 104,446 → 179,294 | 5,238 → 886 | 762 | 127 | 0 |
| `neighbors` | 0.800 → 0.993 | 20 → 1,278 | 1,344 → 1,654 | 8,990 → 5,052 | 5,051 | 0 | 0 |
| `shared` | 0.953 → 0.998 | 1,149 → 1,972 | 2,409 → 2,161 | 2,002 → 726 | 712 | 0 | 0 |
| `storage` | 0.971 → 0.966 | 348 → 660 | 1,852 → 1,912 | 1,046 → 486 | 485 | 0 | 0 |
| `cold` | 0.983 → 0.985 | 1,236 → 1,277 | 2,168 → 2,152 | 98 → 58 | 48 | 0 | 0 |
| `disk` | 0.815 → 0.736 | 24 → 16 | 1,659 → 1,799 | 800 → 728 | 642 | 74 | 0 |

</details>

<details>

<summary>Wire latency, paired answer p99, CPU per timely GET and peak memory</summary>

Wire latency excludes pacing and includes both TCP directions. Lower p99 counts improvements over A out of eight seeds. Peak RSS is the process high-water mark when the CPU sample ends.

| Case | Wire p99, µs | Paired p99 change vs A / B, µs | A/A p99 µs | Lower p99 vs A | CPU µs per timely GET | Peak RSS, KiB |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| `single` | 101 → 105 | +4 / +4 | 1 | 0 | 7.45 → 4.24 | 3,908 → 4,926 |
| `bulk` | 134 → 146 | +12 / +13 | 5 | 0 | 4.36 → 3.32 | 3,914 → 5,440 |
| `fan` | 553 → 511 | -31 / -77 | 55 | 7 | 13.30 → 13.15 | 3,960 → 5,382 |
| `busy` | 910 → 70 | -862 / -765 | 319 | 6 | 15.81 → 16.31 | 5,404 → 7,082 |
| `light` | 53 → 57 | +4 / +3 | 2 | 2 | 85.07 → 38.36 | 3,950 → 5,152 |
| `idle` | 90 → 91 | +2 / +2 | 5 | 2 | 119.87 → 66.60 | 3,888 → 5,128 |
| `tight` | 289 → 334 | -33 / -281 | 639 | 5 | 13.40 → 13.37 | 3,956 → 5,176 |
| `miss` | 490 → 398 | -125 / -110 | 128 | 7 | 11.60 → 11.56 | 3,798 → 4,570 |
| `three` | 614 → 489 | -193 / -151 | 136 | 8 | 18.09 → 10.69 | 3,958 → 5,184 |
| `six` | 173 → 91 | -62 / -283 | 143 | 7 | 16.74 → 24.45 | 3,952 → 5,628 |
| `share` | 597 → 376 | +304 / +338 | 73 | 3 | 12.35 → 11.13 | 3,814 → 4,712 |
| `wide` | 1,335 → 1,195 | -37 / -33 | 89 | 7 | 44.97 → 39.99 | 7,672 → 8,834 |
| `spike` | 451 → 450 | -189 / -436 | 551 | 6 | 13.35 → 13.16 | 3,946 → 5,340 |
| `pulse` | 35 → 54 | +18 / +10 | 29 | 2 | 22.17 → 20.59 | 3,958 → 5,056 |
| `peak` | 111 → 155 | +43 / +43 | 2 | 0 | 3.89 → 3.00 | 3,916 → 5,512 |
| `mixed` | 224 → 188 | -55 / -13 | 26 | 6 | 4.12 → 1.82 | 3,806 → 4,722 |
| `many` | 646 → 506 | -1520 / -1516 | 4 | 8 | 14.00 → 15.26 | 4,314 → 5,920 |
| `empty` | 641 → 475 | -188 / -159 | 78 | 6 | 11.62 → 11.46 | 3,816 → 4,586 |
| `heavy` | 2,876 → 2,674 | -237 / -109 | 203 | 5 | 623.37 → 581.47 | 69,252 → 37,310 |
| `overload` | 3,296 → 3,199 | -135 / -81 | 179 | 6 | 16.19 → 16.06 | 5,402 → 6,804 |
| `smt` | 474 → 47 | -350 / -374 | 148 | 7 | 14.53 → 24.28 | 4,314 → 6,256 |
| `short` | 97 → 211 | +110 / +111 | 36 | 0 | 3.42 → 2.05 | 3,820 → 4,948 |
| `medium` | 370 → 342 | -22 / -3 | 52 | 5 | 5.53 → 2.82 | 3,938 → 6,048 |
| `header` | 444 → 110 | -320 / -283 | 96 | 8 | 4.32 → 1.38 | 3,792 → 4,344 |
| `neighbors` | 644 → 450 | -536 / -516 | 36 | 8 | 15.46 → 15.92 | 4,110 → 6,032 |
| `shared` | 202 → 42 | -141 / -956 | 524 | 7 | 15.11 → 25.58 | 4,008 → 5,760 |
| `storage` | 289 → 518 | -160 / -94 | 66 | 7 | 20.03 → 18.48 | 8,168 → 8,248 |
| `cold` | 459 → 489 | +164 / +702 | 672 | 3 | 48.79 → 36.48 | 7,760 → 8,468 |
| `disk` | 374 → 456 | -32 / -45 | 20 | 6 | 23.96 → 21.81 | 22,496 → 22,640 |

</details>

## Startup and load changes

Launch time ends at the first report of the listen address.
Calibration is part of launch time. The client then opens the
connections and starts its generator threads. Preparation time
includes both operations. For one generator there is no separate
thread creation to observe.

Convergence is the start of two consecutive 100 ms bins reaching 95%
of the median rate in the second half of the measured phase. Count
from the first load or from the up-step. Recovery uses 95% of the new
offered rate after the down-step. A zero means both first bins
qualified. It cannot resolve changes within those bins. Parentheses
give the number of trials that reached the threshold. A rate can
converge quickly to a low value.

| Case | Convergence, ms | Recovery GETs/s | Recovery, ms |
| --- | ---: | ---: | ---: |
| `spike` | 0 (8/8) → 0 (8/8) | 19,999 → 20,000 | 0 (8/8) → 0 (8/8) |
| `pulse` | 0 (8/8) → 0 (8/8) | 20,000 → 20,000 | 0 (8/8) → 0 (8/8) |
| `overload` | 100 (8/8) → 100 (8/8) | 94,240 → 94,210 | 400 (8/8) → 400 (8/8) |

The automatic startup probes took **7.1 ms** at the median, ranging
from 6.5 to 20.2 ms across all 360 automatic trials. Launch through
listen took 10.2 ms at the median and 44.0 ms at most. All probes
finished within the 250 ms budget. Sixteen single-CPU trials disabled
extra idle checks. Eight two-CPU trials reduced the check budget
because the three roles shared CPUs. No trial needed a smaller kernel
ring. Every automatic run met the two-bin rate threshold, with a
median convergence time of 100 ms and a maximum of 2 s.

Both servers recovered immediately at the resolution of this test
after stepping down to 20k/s. At 4,000 streams, recovery to at least
95k/s took 400 ms at the median. Seven automatic runs reached the
threshold at 400 ms and one at 900 ms. The median across the
entire recovery phase was 94,210/s. Earlier bins count toward
that rate.

In `busy`, launch to listen took 10.5 ms with the automatic server.
Opening 4,000 connections and starting the generators took about
5.3 seconds on both releases. The measured rates assume persistent
connections and exclude that setup cost.

<details>

<summary>Startup, preparation and convergence by workload</summary>

| Case | Launch to listen, ms | Client preparation, ms | Calibration, ms | Convergence, ms |
| --- | ---: | ---: | ---: | ---: |
| `single` | 2.6 → 10.1 | — → — | 7.1 | 0 → 0 |
| `bulk` | 2.8 → 10.2 | 2.8 → 2.8 | 7.1 | 100 → 100 |
| `fan` | 2.7 → 10.5 | 6.0 → 7.2 | 7.3 | 100 → 200 |
| `busy` | 2.8 → 10.5 | 5,255.8 → 5,276.7 | 7.1 | 0 → 0 |
| `light` | 2.7 → 10.4 | 6.1 → 6.1 | 7.2 | 200 → 200 |
| `idle` | 2.5 → 10.3 | 2.7 → 2.8 | 7.1 | 0 → 0 |
| `tight` | 2.7 → 10.1 | 6.1 → 6.1 | 7.0 | 200 → 150 |
| `miss` | 2.7 → 9.9 | 6.1 → 6.1 | 7.0 | 200 → 200 |
| `three` | 2.6 → 10.1 | 6.5 → 7.1 | 7.1 | 550 → 650 |
| `six` | 2.6 → 10.4 | 6.0 → 6.1 | 7.1 | 200 → 100 |
| `share` | 2.5 → 9.9 | 6.0 → 6.1 | 7.0 | 600 → 200 |
| `wide` | 4.1 → 11.1 | 7.2 → 7.2 | 7.2 | 200 → 300 |
| `spike` | 2.7 → 10.0 | 6.0 → 6.1 | 7.1 | 0 → 0 |
| `pulse` | 2.6 → 10.0 | 6.0 → 6.1 | 7.0 | 0 → 0 |
| `peak` | 2.7 → 10.6 | 2.7 → 2.8 | 7.2 | 150 → 100 |
| `mixed` | 2.7 → 10.1 | 3.8 → 3.9 | 7.2 | 1,200 → 250 |
| `many` | 2.7 → 10.5 | 3,095.3 → 3,128.2 | 7.2 | 100 → 150 |
| `empty` | 2.6 → 9.9 | 6.0 → 6.0 | 6.9 | 250 → 200 |
| `heavy` | 29.9 → 9.9 | 3.9 → 3.9 | 7.1 | 500 → 450 |
| `overload` | 2.7 → 10.6 | 5,244.1 → 5,243.2 | 7.3 | 100 → 100 |
| `smt` | 2.7 → 10.3 | 3,098.6 → 3,089.6 | 7.1 | 100 → 100 |
| `short` | 2.8 → 10.2 | 3.9 → 3.9 | 7.1 | 100 → 100 |
| `medium` | 2.9 → 10.1 | 3.8 → 3.9 | 7.1 | 200 → 400 |
| `header` | 2.6 → 9.9 | 2.8 → 2.8 | 6.9 | 400 → 100 |
| `neighbors` | 2.6 → 10.4 | 2,059.1 → 2,055.5 | 7.2 | 100 → 200 |
| `shared` | 2.6 → 10.4 | 1,053.4 → 1,037.7 | 7.2 | 100 → 100 |
| `storage` | 7.6 → 15.9 | 6.1 → 7.2 | 7.1 | 650 → 600 |
| `cold` | 4.3 → 11.6 | 3.9 → 3.9 | 7.2 | 450 → 450 |
| `disk` | 26.9 → 39.5 | 6.7 → 6.2 | 7.4 | 800 → 650 |

</details>

## When to measure and when to hold the limit fixed

These two sensitivity checks used `3fda897` before the last change
to writer selection. Both rules select two writers on this allocation.
The `cadence` experiment changed one choice per run. It used 128 streams,
four server cores, 700k/s offered and eight seeds. Each phase lasted
800 ms. Every version samples on drain. Fixed credit limits still
compute each measurement. Clock reads below include warmup.

| Choice | Timely/s at 700 µs | Answer p99, µs | Clock reads | Timely/s at 125 µs | Answer p99, µs | Clock reads |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Automatic, 10,000 retirements | 301,716 | 472 | 750 | 299,185 | 768 | 784 |
| Every retirement | 257,932 | 1,935 | 393,107 | 34,380 | 1,997 | 70,400 |
| Every 1,000 | 303,728 | 393 | 1,162 | 296,972 | 829 | 1,310 |
| Every 100,000 | 300,952 | 477 | 639 | 291,950 | 1,682 | 813 |
| Fixed 32 credits | 283,988 | 1,881 | 986 | 290,744 | 1,784 | 842 |
| Fixed 128 credits | 301,803 | 450 | 787 | 304,265 | 510 | 736 |

**Keep the 10,000 default.** The 1,000 setting moved throughput by
+0.42% and −1.31% in paired comparisons. Waiting for 100,000 lost
2.05% at the tight target in all eight pairs. Drains can dominate
clock cost, so a longer interval need not reduce clock reads.

With the 125 µs target, **fixed 128** won all eight pairs against
automatic admission, by 1.68% with a 342 µs paired p99 improvement.
It used more credits and had a higher estimated mean, 81 µs against
53 µs. Both met the mean target in all eight runs. This is a case
where the automatic choice leaves useful capacity unused. The
same fixed value gave no consistent rate benefit at the 700 µs
target. We kept it as an experimental control.

### What costs so much at one retirement?

We repeated the two workloads with one lab binary and eight new
seeds in `cadence-cost`. Each row changes only the measurement
interval from 10,000 to one. Fixed admission still reads the clock,
estimates residence and records measurements on the usual boundaries.

| Server target | Credit policy | Timely GETs/s | Paired rate change | Paired p99 change | Final credit limit |
| ---: | --- | ---: | ---: | ---: | ---: |
| 700 µs | Fixed | 301,189 → 301,419 | +0.27% | +126 µs | 128 → 128 |
| 700 µs | Automatic | 301,661 → 253,539 | −15.46% | +1,450 µs | 124 → 24.5 |
| 125 µs | Fixed | 302,006 → 299,460 | −0.79% | +631 µs | 128 → 128 |
| 125 µs | Automatic | 294,523 → 34,862 | −87.86% | +1,107 µs | 51.5 → 3.5 |

At 125 µs the median clock count rose from 709 to 441,821 with
fixed admission. Tail latency suffered, but throughput stayed
within 1%. With feedback enabled, the same one-retirement interval
drove the limit down to three or four credits. This points to the
controller reacting to a very noisy estimate as the main reason
throughput collapsed. The fixed case includes accounting and
other effects of more frequent measurement. It cannot give a
standalone cost for a clock instruction. Half-credit medians
represent the middle two integer limits.

## Fragmented requests and stalled peers

In one four-second check all 4,096 slowly fragmented GETs returned
correct values. In a second run 4,083 of 4,088 slow peers got their
answers while eight independent busy peers delivered 674,578 timely
GETs/s at 174 µs answer p99. Of 2,699,118 fast requests sent, 437
were unanswered. The five slow and 437 fast requests without replies
matched the server's admission refusals in total. The mixed run
used about 4.08 server cores.

Each slow peer sends just three bytes and pauses before continuing.
With all slow peers connected and paused, the server accrued zero
additional process CPU ticks in 2,001 ms in the first run and 1,500 ms
in the second. The clock for this check resolves 10 ms per tick.
These are single checks of correctness and progress. The busy clients
start only after the quiet period.

```sh
auto=target/release/uring-kv
python3 -B scripts/slow_streams.py --connections 4096 --binary "$auto" \
    --busy 0 --idle-ms 2000 --ms 4000
python3 -B scripts/slow_streams.py --connections 4096 --binary "$auto" \
    --busy 8 --independent --idle-ms 1500 --ms 4000
```

The kernel tests separately cover a blocked socket on the same send
ring as a fast reader, partial writes, cancellation, slot reuse and
256 short connections cycling through four slots. Those tests check
credit and buffer ownership when a peer goes away.

## Reconciliation and tests

The final comparison covers 1,080 trials and 803,609,866 verified
answers across all phases. The complete study, including the first
validation, discarded alternatives and diagnostic runs, covers
**58 series, 7,032 trials and 4,108,038,399 verified answers**.
There are 4,936 comparisons pairing a variant with the first
variant in its series. Comparisons can share a control. The
fragmented-connection tests and standalone timer check are separate.

The runner and offline replay check that each sent GET is accounted
for, each retirement has a verified reply, every admission credit
returns, and refusals match unanswered requests. They check window
boundaries, payload sizes, active settings and resource limits
where recorded. All 360 automatic trials used one server binary.
Both controls and all clients used the original release binary.
The client sources and wire format are unchanged.

All 100 Rust tests passed separately in debug, release and a release
with `tuning-lab`, including 37 tests that require kernel support.
All 25 Python tests passed. The kernel checks were run as an ordinary
user outside the command sandbox.

```sh
cargo fmt --all -- --check
cargo clippy --locked --all-targets -- -D warnings
cargo clippy --locked --all-targets --all-features -- -D warnings
cargo test --locked -- --include-ignored --test-threads=1
cargo test --locked --release -- --include-ignored --test-threads=1
cargo test --locked --release --features tuning-lab -- --include-ignored --test-threads=1
python3 -B -m unittest discover -s scripts
```

## Reproducing the full comparison

Run from the repository root. Use a fresh output directory so archived
measurements and binaries remain intact. The full run requires Linux,
io_uring access, eight available physical cores with SMT, enough file
descriptors for 4,000 sockets per process and room for the disposable
datasets. To use fewer cores, choose a subset and see the affinity
options in the [runner guide](autotuning.md).

```sh
set -eu
mkdir -p target
run=$(mktemp -d "$PWD/target/validation.XXXXXXXX")
for revision in 74e4656 3fda897 0662300
do
    mkdir "$run/$revision"
    git archive "$revision" | tar -x -C "$run/$revision"
    cargo build --manifest-path "$run/$revision/Cargo.toml" \
        --release --locked --target-dir "$run/$revision/target"
done
base="$run/74e4656/target/release/uring-kv"
auto="$run/0662300/target/release/uring-kv"
compare_kv_case() {
    output="$run/$1"
    shift
    python3 scripts/tune.py --client "$base" --out "$output" "$@" \
        --variant "baseline=$base" --variant "repeat=$base" --variant "auto=$auto"
    python3 scripts/tune_report.py "$output" baseline --repeat repeat \
        --csv "$output/repeated-controls.csv" --medians-csv "$output/medians.csv"
}
compare_kv_case production --cases single bulk fan busy light idle tight miss three six share wide spike pulse \
    --no-server-pinning --warm --ms 1200 --seed 66101
compare_kv_case recheck --cases peak mixed many empty heavy overload smt \
    --no-server-pinning --warm --ms 1200 --seed 65101
compare_kv_case release-storage --cases storage cold disk \
    --no-server-pinning --ms 1200 --seed 65201
compare_kv_case release-placed --cases bulk fan busy light idle six \
    --warm --ms 1200 --seed 65301
compare_kv_case release-one --cases bulk fan \
    --server-cores 1 --no-server-pinning --warm --ms 900 --seed 65401
compare_kv_case fresh --cases short medium header neighbors shared \
    --no-server-pinning --warm --ms 1200 --seed 65501
compare_kv_case locality --cases apart smt \
    --server-cores 4 --no-server-pinning --warm --ms 1200 --seed 65601
compare_kv_case unrestricted --cases bulk fan busy mixed many peak \
    --inherit-affinity --warm --ms 1200 --seed 66201
```

Each directory includes the machine settings, per-trial CSV and
compressed observations. Keep them together for replay with
[the reporter](../scripts/tune_report.py). The [runner](../scripts/tune.py)
records executable hashes, complete arguments, allowed CPUs and
100 ms client samples. The archive includes separate tables for
per-trial metrics, medians, paired changes and comparisons with two
controls. It also includes the [development experiments](tuning-trials.md)
and the executable-to-commit map. The full sweep and generated
snapshots stay outside Git. The [latency follow-up archive](../experiments/p99-0662300/p99-check.zip)
includes 64 of these runs and 128 additional measurements.

For the admission sensitivity check use the same source for the
production and experiment builds at `3fda897`. The extra flags are only available
with `tuning-lab`.

```sh
auto="$run/3fda897/target/release/uring-kv"
cargo build --manifest-path "$run/3fda897/Cargo.toml" --features tuning-lab \
    --release --locked --target-dir "$run/lab"
fixed="$run/lab/release/uring-kv"
python3 scripts/tune.py --client "$base" --out "$run/cadence" --cases fan tight \
    --no-server-pinning --warm --ms 800 --seed 64001 \
    --variant "auto=$auto" --variant "low=$fixed,fixed-limit=32" \
    --variant "high=$fixed,fixed-limit=128" --variant "each=$auto,retire-every=1" \
    --variant "frequent=$auto,retire-every=1000" --variant "slow=$auto,retire-every=100000"
python3 scripts/tune_report.py "$run/cadence" auto
```

The clock-cost check uses the same lab build throughout. Both
fixed runs keep exactly 128 credits. The other two adapt normally.

```sh
python3 scripts/tune.py --client "$base" --out "$run/cadence-cost" --cases fan tight \
    --no-server-pinning --warm --ms 800 --seed 65701 \
    --variant "fixed=$fixed,fixed-limit=128" \
    --variant "fixed_each=$fixed,fixed-limit=128,retire-every=1" \
    --variant "auto=$fixed" --variant "auto_each=$fixed,retire-every=1"
python3 scripts/tune_report.py "$run/cadence-cost" fixed
python3 scripts/tune_report.py "$run/cadence-cost" auto
```

To measure how the query worker and writers wait, use the final
server with laboratory controls. Run all four variants from the
same binary on the inherited CPU set. The receiver still follows
its usual policy.

```sh
cargo build --manifest-path "$run/0662300/Cargo.toml" --features tuning-lab \
    --release --locked --target-dir "$run/wait-lab"
wait_lab="$run/wait-lab/release/uring-kv"
python3 scripts/tune.py --client "$base" --out "$run/normal-waits" --cases peak fan busy \
    --inherit-affinity --warm --ms 1000 --seed 66301 \
    --variant "auto=$wait_lab" --variant "qpark=$wait_lab,query-spins=0" \
    --variant "wpark=$wait_lab,writer-spins=0" \
    --variant "both=$wait_lab,query-spins=0,writer-spins=0"
python3 scripts/tune_report.py "$run/normal-waits" auto
```
