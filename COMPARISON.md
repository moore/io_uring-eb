# Redis, LMDB and the io_uring prototype

This is the original comparison. Later runs compare Redis with the
[per-GET FIFO](REDIS-MATCH.md) and [server batching](SERVER-BATCH.md)
using the same adaptive client.

**Use Redis as the in-memory reference and LMDB over TCP for file-backed
reads.** With 60,000 scheduled GETs/s and resident data, both databases
delivered a median of 60,000 correct responses/s before the 2 ms deadline.
The prototype delivered 45,758.5. This reruns the original workload on the
same host with fresh measurements for all three servers. The
[original measurement](RESULTS.md) at that rate was 44,833 for the prototype.

**The most useful overload comparison gives every client the same limit.**
The prototype can shed work at the server. If the other servers answer
every queued GET, they can spend most of their time returning expired
responses. A small client limit changed the ranking under severe overload.
Keep both the unrestricted and limited tests when evaluating future changes.

The [adaptive admission follow-up](ADMISSION.md#matched-database-comparison)
reruns both client policies with buffered reads, grouped writes and the
background controller. The measurements below describe the original server.

[Resident data](#resident-data) · [Bursts](#independent-bursts) ·
[Storage](#file-backed-reads) · [Client limits](#what-happens-if-clients-limit-their-pipelines) ·
[Reproduction](#reproduce)

## Same client policy for all three systems

Each connection allows **four live GETs**. A reply or the 2 ms timeout
releases a slot. A scheduled start that finds all four slots occupied is
skipped and earns zero. This works even when a server drops requests
silently. The client still reads and verifies late frames.

Each cell gives the median **correct GETs/s within 2 ms** over three runs,
followed by the percentage of scheduled starts skipped by the client.
The first three rows use one-second bursts on 16 MiB of resident values.
The others use 512 MiB of file-backed values with different initial cache
conditions. The eight streams share one server CPU throughout.

| Workload | io_uring | Redis | LMDB over TCP |
| --- | ---: | ---: | ---: |
| 100k/s burst | 48,769 (51.2%) | 99,682 (0.3%) | 96,126 (3.9%) |
| 200k/s burst | 49,505 (75.2%) | 125,170 (37.4%) | 103,075 (48.5%) |
| 300k/s burst | 49,468 (83.5%) | 132,761 (55.7%) | 103,395 (65.5%) |
| 60k/s, cold start | 33,075 (44.9%) | — | 37,562 (37.4%) |
| 60k/s, half resident | 38,403 (35.9%) | — | 51,207 (14.7%) |
| 60k/s, resident | 46,847 (21.9%) | — | 59,935 (0.1%) |

At **300k/s**, Redis delivered 2.68 times the prototype's timely rate
and LMDB delivered 2.09 times as much. The prototype ranged from 49,118
to 49,554 GETs/s. At **60k/s from a cold start**, the gap between LMDB
and the prototype narrowed to 4,487 GETs/s. These figures compare complete
servers with different protocols, storage layouts and execution models.
The [follow-up experiments](DIAGNOSIS.md) isolate transfer costs, clock
reads and response batching. They include a direct file read and vectored
socket write with the same framing and admission policy.

See [matched burst results](results/matched/summary.csv), [storage
averages](results/matched/combined.csv) and [client limits observed in
each run](results/matched/runs.csv).

## Resident data

The original fixed-rate schedule sends without a client cap and uses one
client CPU. Each step lasts two
seconds. Rates below are medians of correct GETs/s delivered before 2 ms.
The 100k row uses the first of two consecutive steps at that rate.

| Scheduled GETs/s | io_uring | Redis | LMDB over TCP |
| ---: | ---: | ---: | ---: |
| 20,000 | 20,000 | 20,000 | 20,000 |
| 35,000 | 35,000 | 35,000 | 34,995 |
| 45,000 | 44,982.5 | 45,000 | 44,996 |
| 50,000 | 46,986 | 50,000 | 49,986 |
| 60,000 | 45,758.5 | 60,000 | 60,000 |
| 80,000 | 43,025.5 | 80,000 | 79,996.5 |
| 100,000 | 40,860.5 | 100,000 | 88,487.5 |

At **60k/s**, none of the generators missed a send. The prototype delivered
76.3% of scheduled GETs and 168.6 MiB/s of timely record bodies, compared
with 222.7 MiB/s for each database. The p99 among timely replies was 902 µs
for the prototype, 194 µs for Redis and 48 µs for LMDB. The prototype's
three trials ranged from 45,031.5 to 46,170.5 GETs/s.

At **100k/s**, the single generator became a constraint. Its median p99
send lag for LMDB reached 1,984 µs, almost the entire deadline. One trial
left 6,207 of 200,000 starts unsent. LMDB ranged from 48,675 to 93,773.5
on-time GETs/s. Redis ranged from 98,040 to 100,000 with up to 577 unsent.
The prototype ranged from 40,661.5 to 41,459 with zero unsent. Use the
independent bursts below to compare that rate with more client CPU.

![On-time GETs per second across the rate sweep and independent bursts](results/comparison/comparison.svg)

### Matching concurrency

In this test each response or timeout releases a client slot and starts
another GET. The offered rates are different for each server. Each cell is
**timely / offered GETs per second**, taking the first step at each window.

| Slots per connection | io_uring | Redis | LMDB over TCP |
| ---: | ---: | ---: | ---: |
| 1 | 43,968 / 43,968 | 68,035 / 68,035 | 71,522 / 71,525 |
| 4 | 49,521 / 49,521 | 100,440 / 100,440 | 82,911 / 82,911 |
| 16 | 43,089 / 87,707 | 103,387 / 103,621 | 95,398 / 95,869 |
| 32 | 37,949 / 111,807 | 64,915 / 103,755 | 45,407 / 96,678 |

With one outstanding GET per stream, the separate linked-transfer trial
raised the prototype to **51,896.5** timely GETs/s. The corresponding Redis
and LMDB rates were 68,326.5 and 71,522.5. These are medians of the mean
of the last two seconds in each run.

## Independent bursts

Each trial starts fresh at 20,000 GETs/s, jumps to the indicated rate for
one second and returns to 20,000/s. Four client workers share the same
eight streams. Every scheduled GET in each peak second was sent. At
100k/s the median p99 send lag was under 8 µs for each system.

| Burst GETs/s | io_uring timely/s | Redis timely/s | LMDB timely/s | Recovery in ms, io_uring / Redis / LMDB |
| ---: | ---: | ---: | ---: | ---: |
| 100,000 | 40,784 | 100,000 | 99,724 | 200 / 200 / 200 |
| 160,000 | 28,513 | 160,000 | 2,258 | 200 / 200 / 500 |
| 200,000 | 24,675 | 2,759 | 1,175 | 200 / 700 / 1,000 |
| 240,000 | 21,725 | 415 | 1,048 | 200 / 1,100 / 1,400 |
| 300,000 | 18,062 | 262 | 935 | 200 / 1,700 / 2,000 |

At 160k/s Redis delivered every request on time in all three trials.
At 200k/s the individual Redis results were **2,759, 1,125 and 140,634**.
These short runs cannot pinpoint a precise capacity threshold. At 300k/s
Redis still answered all 300,000 GETs in each burst, but over 99.9% arrived
late. The prototype's higher useful rate at that load still meant only
6% of scheduled requests succeeded on time.

Recovery is confirmed after two consecutive 100 ms intervals with at least
95% of pre-burst goodput and p99 at most twice the baseline or 250 µs,
whichever is greater. The earliest confirmation is 200 ms. The measure
uses client data only. [All recovery times](results/comparison/recovery.csv)
and [phase summaries](results/comparison/summary.csv) show the individual
recovery measurements and the observed goodput ranges.

## File-backed reads

Both servers read 131,072 values, or 512 MiB of logical payload. Redis is
excluded because it holds the entire dataset in memory. Each row starts
with a different fraction of the data file in the page cache. The files
warm as the rate rises. The 60k/s column averages the last two half-second
steps at that rate within each trial. No sends were missed during those steps.

| Initial residency | Server | Timely/s at 15k | Timely/s at 60k | Final residency | Partition reads |
| ---: | --- | ---: | ---: | ---: | ---: |
| 0% | io_uring | 15,000 | 30,298 | 37% | 189 MiB |
| 0% | LMDB | 14,900 | 141 | 47% | 485 MiB |
| 50% | io_uring | 15,000 | 35,780 | 70% | 103 MiB |
| 50% | LMDB | 15,000 | 7,068 | 74% | 243 MiB |
| 100% | io_uring | 15,000 | 43,925 | 100% | 0 MiB |
| 100% | LMDB | 15,000 | 60,000 | 100% | 0 MiB |

The cold LMDB result counts replies within 2 ms. The adapter eventually
answered every GET. File size also matters. The packed prototype file
occupied 512 MiB and LMDB's data file about 1,027 MiB. The prototype
can skip file reads after shedding a request. Partition counters cover
the full run and can include unrelated reads. The measurements combine
layout, I/O, scheduling, queueing and the cost of sending responses.
They cannot establish a speedup from `io_uring` alone.

## What happens if clients limit their pipelines?

An unrestricted client can keep feeding a server long after its queue
contains more than 2 ms of work. To measure that effect, I repeated the
tests with a client that skips a start if its stream already has four
unanswered requests. Even an expired request holds its slot until a reply
arrives. Every skipped start still counts against the success rate.
The prototype keeps its server-side limit because a silent drop could
otherwise hold a client slot indefinitely.

![Effect of limiting the Redis and LMDB pipelines on burst and cold-start performance](results/control/control.svg)

This control used fresh runs for **both** the unrestricted and capped clients.
Cells give median timely GETs/s. The percentage in parentheses is the share
of all scheduled starts skipped by the client.

| Workload | io_uring | Redis | Redis capped | LMDB | LMDB capped |
| --- | ---: | ---: | ---: | ---: | ---: |
| 100k/s burst | 41,446 | 100,000 | 99,275 (0.7%) | 91,114 | 97,433 (2.6%) |
| 200k/s burst | 23,718 | 115,141 | 123,327 (38.3%) | 1,373 | 103,418 (48.3%) |
| 300k/s burst | 17,759 | 198 | 132,024 (56.0%) | 896 | 104,560 (65.1%) |
| 60k/s, cold start | 29,824 | — | — | 138 | 37,447 (37.5%) |
| 60k/s, half resident | 34,883 | — | — | 6,178 | 50,701 (15.5%) |
| 60k/s, resident | 44,315 | — | — | 59,974 | 59,955 (0.1%) |

At 300k/s the capped clients recovered in 200 ms in every repetition, the
same as the prototype. Capped Redis delivered 130,948–133,899 timely GETs/s.
At 100k/s this cap cost Redis about 0.7% of its useful rate. The cap is a
trade-off. At 200k/s unrestricted Redis varied from 1,889 to 200,000 in
this suite, again showing why that load alone is a poor guide to capacity.
See the [phase summaries](results/control/summary.csv), [file-backed
averages](results/control/combined.csv) and [recovery times](results/control/recovery.csv).

## What the baselines measure

**Redis** answers the practical question of how fast a stock in-memory
server can return these values over TCP. The runner starts Redis 8.0.5 with
one I/O thread, snapshotting and AOF disabled, and loads the exact key and
value bytes before timing. It sends one binary GET per lookup over eight
persistent connections. The client keeps each stream's IDs in order through
timeouts so a late response cannot be mistaken for the next one.
See the [Redis protocol](https://redis.io/docs/latest/develop/reference/protocol-spec/)
and [pipelining guide](https://redis.io/docs/latest/develop/using-commands/pipelining/).

**LMDB** is the closer file-backed comparison. The [TCP adapter](src/lmdb_baseline.rs)
imports the same key/value pairs into a memory-mapped database, opens it
read-only with readahead disabled and serves the prototype's wire format.
One blocking thread and one read transaction per connection share a single
CPU. Each write uses a header and a borrowed value in a vectored write.
These results include our adapter and networking. They apply to this use of
[LMDB](https://www.openldap.org/doc/admin24/backends.html), including its
page layout and our thread scheduling.

**The prototype** uses the [first experiment's](RESULTS.md) four-request
server limit on each stream, a resident index, an immutable data file and
independently scheduled file splices. Only the single-request chain test
enables `--linked`. Redis receives no deadline and the LMDB adapter ignores
the deadline field. Both answer every submitted GET. The prototype can
discard requests silently, saving work when the queue fills.

### Measurement rules

- Count a **timely GET** when the complete correct reply arrives in less
  than 2 ms, including confirmed misses. Time starts at the scheduled
  arrival for fixed rates. A late, skipped, unsent, rejected or unanswered
  GET earns zero. No retries. Latency percentiles describe timely GETs only.
- Use the same Rust generator, eight loopback TCP connections, 8-byte
  big-endian keys, 4 KiB values, uniform key selection and a missing key
  every twentieth request. Compare equal schedules using seeds 42, 43
  and 44. Rotate the order, restart servers for each run and take the median
  of the three trials. The small resident fixture has 4,096 records (16 MiB).
- Verify every returned status, length and payload, including late replies.
  Reconcile counts with Redis INFO and the other servers' final counters.
  Conventional server replies drain after expiration. The prototype has
  a 20 ms grace period. Time spent draining does not extend any deadline.
- Run as UID 1000 on Ubuntu 26.04.1, kernel 7.0.0-44-generic, Ryzen 9 5900HX,
  ext4 on NVMe. Pin the server processes to CPU 4. The client uses CPU 8,
  or CPUs 8, 10, 12 and 14 for independent bursts. All are on separate
  physical cores. Affinity limits the processes, and kernel work can run
  elsewhere. These are local system results with no external network hops.

## Reproduce

Use a Linux environment that permits ordinary-user `io_uring`, loopback TCP,
Rust, a C compiler, Python 3.10+ and util-linux. The optional `lmdb` feature
uses `lmdb-rkv` 0.14.0. The measurements used its bundled LMDB 0.9.24.
For Redis, use an executable on PATH, pass `--redis-server /path/to/redis-server`,
or extract the distribution packages privately. This Ubuntu example needs
no root privileges and starts no system service.

```sh
mkdir -p target/redis-bin/extracted
(cd target/redis-bin && apt-get download redis-server redis-tools liblzf1 libjemalloc2)
for package in target/redis-bin/*.deb; do
    dpkg-deb --extract "$package" target/redis-bin/extracted
done
```

The runner prefers an explicit path, then the private executable, then PATH.
It uses a temporary directory and private Unix socket to load and inspect
only the Redis child it launched. It verifies the PID and an empty database
first. Fixture creation and import are outside the timed workload.

Choose available CPUs on distinct cores using `lscpu -e=CPU,CORE`. The
first CPU runs the server. Specify one, two, four or eight client CPUs
after it. Use fresh output directories and allow about 1.6 GiB for scratch
data in the full suites. Run the suites separately so they do not compete
for resources. The commands below use three repetitions by default.

```sh
cargo build --locked --release --features lmdb
python3 scripts/compare.py --suite all --cpus 4 8 10 12 14 --out target/comparison
python3 scripts/compare_report.py target/comparison
python3 scripts/compare.py --suite control --cpus 4 8 10 12 14 --out target/control
python3 scripts/compare_report.py target/control
python3 scripts/compare.py --suite matched --cpus 4 8 10 12 14 --out target/matched
python3 scripts/compare_report.py target/matched
```

Use `--suite smoke --repeats 1` for a short check, `--suite hot` for the
original schedules, `--suite burst` for independent bursts or `--suite storage`
for file-backed tests. Use `--backends uring redis` to omit LMDB. The
[plan](scripts/COMPARISON-PLAN.md) specifies the schedules and
[measurement files](results/README.md) document the raw data and validation.

### Run history

The main run was interrupted during trial 59. I rechecked the 58 saved
trials and the executable hashes, then ran the remaining 32, starting
with the unfinished trial. Each completed case is a fresh process. Adding
the two client limits changed the executable between suites. Compare
engines **within** each suite. Each archive records its own binary hashes
and start time, and shares the same server implementation and Redis build.
All 207 runs passed the accounting checks. They include 90 main runs,
72 pipeline controls and 45 matched runs.
