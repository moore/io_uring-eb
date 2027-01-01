# Warm mmap and Redis across 8 to 4,000 TCP connections

[Interactive comparison](report.html) · [Medians and paired differences](summary.csv) · [All 228 trials](trials.csv)

At **eight connections** and 700k scheduled GETs/s, warm mmap delivered
382.3k timely replies/s against Redis's 260.2k. The median paired gain was
47.1%. Warm also had lower p99 (458 µs versus 783 µs). It led on both
measures in all six pairs at 300k/s, 700k/s and under combined bursts.
At 100k/s the throughput difference was small and Redis had lower
median p99.

At **32 connections**, Redis led on throughput and p99 in all six
300k/s pairs. At 700k/s warm varied widely (221–352k timely replies/s).
Its two fastest runs averaged 2.72 and 3.54 replies per send, compared
with 1.47–1.71 for the other four. Redis sustained 293–310k. This
is a useful setting for studying how the server gathers replies.

At **512 connections**, warm's median paired throughput advantage was
only about 1% at both high rates. It delivered more timely replies
and lower p99 in every pair. Close throughput is possible even after
the opportunity to coalesce replies has mostly disappeared.

At **4,000 connections**, the most useful comparison is 200k/s. The two
engines delivered about 174k timely replies/s with p99 under 1 ms.
Increasing demand to 700k/s added only 3.1k timely replies/s for warm,
and Redis's median fell slightly. Both exceeded the 2 ms deadline at p99.
Warm delivered 3.2% more timely replies in the median paired comparison
at 700k/s and had fewer deadline misses among sends. Redis had the
shorter tail at p99. Those two observations can coexist because the
share of late replies and how late they are measure different things.

## Throughput and latency

Each cell shows **timely GETs/s · reply p99 · missed deadlines among
sends**. The last two columns count matched pairs. Demand is Poisson
unless marked combined. We measured 32 and 512 connections only at
the two highest rates.

| Demand | Connections | Warm mmap | Redis | More timely replies for warm | Lower p99 for warm |
| --- | ---: | ---: | ---: | ---: | ---: |
| 100k/s | 8 | 98.8k · 315 µs · 0.07% | 99.8k · 290 µs · 0.01% | 1/6 | 3/6 |
| 100k/s | 128 | 99.1k · 390 µs · 0.15% | 99.4k · 307 µs · 0.03% | 2/6 | 3/6 |
| 100k/s | 4,000 | 96.8k · 359 µs · 0.05% | 97.4k · 390 µs · 0.04% | 2/6 | 3/6 |
| 200k/s | 8 | 197.6k · 320 µs · 0.05% | 192.6k · 459 µs · 0.02% | 5/6 | 5/6 |
| 200k/s | 128 | 192.2k · 508 µs · 0.06% | 192.6k · 673 µs · 0.07% | 4/6 | 6/6 |
| 200k/s | 4,000 | 174.7k · 752 µs · 0.27% | 173.2k · 850 µs · 0.08% | 3/6 | 4/6 |
| 300k/s | 8 | 278.6k · 380 µs · 0.01% | 240.6k · 649 µs · 0.01% | 6/6 | 6/6 |
| 300k/s | 32 | 225.9k · 1,657 µs · 0.24% | 291.2k · 1,471 µs · 0.04% | 0/6 | 0/6 |
| 300k/s | 128 | 220.5k · 1,514 µs · 0.34% | 233.4k · 1,759 µs · 0.27% | 2/6 | 4/6 |
| 300k/s | 512 | 214.6k · 1,479 µs · 0.54% | 211.9k · 1,764 µs · 0.46% | 6/6 | 6/6 |
| 300k/s | 4,000 | 177.2k · 2,539 µs · 2.40% | 177.5k · 2,400 µs · 2.70% | 3/6 | 3/6 |
| 700k/s | 8 | 382.3k · 458 µs · 0.02% | 260.2k · 783 µs · 0.00% | 6/6 | 6/6 |
| 700k/s | 32 | 257.0k · 1,699 µs · 0.26% | 301.6k · 1,794 µs · 0.10% | 2/6 | 6/6 |
| 700k/s | 128 | 234.0k · 1,775 µs · 0.47% | 257.1k · 1,829 µs · 0.32% | 2/6 | 5/6 |
| 700k/s | 512 | 215.4k · 1,783 µs · 0.68% | 211.5k · 1,918 µs · 0.81% | 6/6 | 6/6 |
| 700k/s | 4,000 | 177.8k · 3,232 µs · 4.84% | 172.4k · 2,361 µs · 5.85% | 6/6 | 2/6 |
| 200k/s combined | 8 | 160.9k · 436 µs · 0.07% | 138.3k · 734 µs · <0.01% | 6/6 | 6/6 |
| 200k/s combined | 128 | 134.9k · 1,705 µs · 0.31% | 138.3k · 1,812 µs · 0.25% | 1/6 | 5/6 |
| 200k/s combined | 4,000 | 89.8k · 2,403 µs · 2.71% | 90.7k · 2,336 µs · 2.67% | 2/6 | 2/6 |

## Where the work goes at 700k/s

The first two data columns use the warm server's socket counters. The
remaining columns show percentages of all scheduled arrivals for each
engine. The client skips arrivals when it falls behind the schedule.
It also holds back requests if the window is full, backoff is active or
the estimated latency exceeds the remaining budget.

| Connections | GETs per socket read | Replies per send | Warm dispatch skips | Redis dispatch skips | Warm gated | Redis gated |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 8 | 3.51 | 3.32 | 4.5% | 6.9% | 40.8% | 55.9% |
| 32 | 1.74 | 1.69 | 4.5% | 4.4% | 56.9% | 52.5% |
| 128 | 1.24 | 1.23 | 7.0% | 5.2% | 58.8% | 57.8% |
| 512 | 1.00 | 1.00 | 26.8% | 28.5% | 42.4% | 41.9% |
| 4,000 | 1.00 | 1.00 | 39.9% | 43.9% | 33.4% | 29.8% |

The network carries one GET per client write. At eight connections,
many GETs reach the same socket together. The warm receiver gets
3.51 GETs per successful read and the senders average 3.32 replies per
send. At 4,000 connections both ratios fall to 1.00. This supports the
hypothesis that sharing socket work helps at low connection counts.
Changes in the number of live requests, generator load and client
feedback occur at the same time, so the test cannot attribute the entire
difference to batching.

At 4,000 connections the generator skipped about two in five arrivals
on both protocols before even considering the send window. Backoff
accounted for another 31.3% of scheduled demand for warm and 28.0%
for Redis. Of the GETs actually sent to warm, 4.81% answered late and
0.03% went unanswered. The corresponding Redis figures were 5.85%
and zero. Warm's receiver used about 83% of one CPU, the query thread
72% and the busiest sender 43%. Server transmit rates were about
315 Mbit/s for warm and 295 Mbit/s for Redis. The generator is a clear
constraint in this case, even with headroom on the gigabit link.

### How stable was the 128-connection reference?

In the [earlier comparison](../README.md) warm and Redis delivered
258.6k and 258.8k timely replies/s at 700k/s. This sweep repeated all
128-connection trials. Medians were 234.0k and 257.1k. The new ranges
overlapped (224–269k and 223–264k), and Redis led on timely replies
in four of six matched pairs. This difference between sessions is a
reason to treat small leads cautiously.

## How to read the results

A **timely GET** returned the correct full value in under 2 ms from its
scheduled arrival on minimini. **Reply p99** uses that same start point
and includes all verified replies, even late ones. Unanswered requests
have no latency sample. The deadline miss rate divides late and unanswered
GETs by sends. Backoff, window limits, dispatch skips and the client's
latency check prevent a send and therefore have a different denominator,
the scheduled demand.

The report gives medians across six runs for each engine and setting.
Within each run the generator used 1 second of warmup and 1 second of
measurement. The 2 ms deadline is an end-to-end client deadline. The
server targets 700 µs mean latency for admission. We calculate the
paired gain on each seed before taking its median, so it can differ
from the ratio of two medians. The trial CSV includes the per-run
counts. Rates from short runs can vary, especially during overload.

## What stayed fixed

- We used the [same two hosts, binaries and CPU placement](../README.md#what-we-ran)
  as the original comparison, including the same Rust generator with a
  Redis protocol adapter. Redis 8.0.5 ran a main thread and four I/O
  threads. Warm mmap used a receiver, one query worker and three senders
  on the same five physical cores. Each trial used a fresh server.
- One 1 Gbit/s full duplex interface on each host carried the traffic.
  The generator used three workers on minimini and one persistent TCP
  stream per client. Both engines finished setup before timing. We
  verified all connection counts, with no Redis connection rejections
  or file descriptor pauses in uring-kv.
- All GETs targeted existing keys chosen uniformly from the same 49,152
  records, each with an 8-byte key and a 128-byte value. The warm reader
  locked the indexes of the eight-table snapshot, read new candidates
  via io_uring and reused mapped records. We skipped the fully locked
  variant. The warmup let the reader reuse many previously seen records
  without requiring every key to have been read.
- The load is aggregate across all connections. Poisson demand used a
  constant mean. Combined demand alternated between 100k/s and 500k/s
  with mean intervals of 15 and 5 ms, respectively. Its long-run mean
  is 200k/s. Each eligible arrival issued one GET per write.
- Seeds 60600–60605 replayed the same arrival times across counts. The
  connection assignment and resulting key sequences depend on the
  connection count. Each engine pair matched on the full schedule at
  that count, with opposite execution order on alternate seeds. Feedback
  determines which requests actually go on the wire.
- The first pass retested 128 connections alongside 8 and 4,000.
  A follow-up added 32 and 512 connections at the two highest rates
  using the same six seeds. These intermediate points are exploratory.

### Client behavior and measurement limits

The client starts each connection with a window derived from its share
of the load. It grows the window after sustained timely replies only
when that connection's mean interarrival time is shorter than the
deadline. At 4,000 connections even 700k/s averages just 175 GETs/s per
connection, or one every 5.71 ms. The measured peak live count per
stream was one at this concurrency. At eight connections it reached 16.
The client skips excess arrivals independently on each stream. Three
workers divide eight sockets 3/3/2 and 4,000 sockets 1,334/1,333/1,333.

Dispatch skips count arrivals more than 50 µs late at the generator.
A large share indicates that the generator failed to present the
intended load. The numbers describe what this end-to-end configuration
delivered. They cannot establish either server's capacity in isolation.

The `run_` fields include warmup. For warm mmap, `run_gets_per_read`
divides GETs by nonempty socket reads and `run_replies_per_send` divides
sent frames by send operations. Each io_uring send counts individually,
even when submitted in a batch. Neither measure is a packet count.
The server CPU and interface samples span approximately the middle
800 ms of measurement. CPU includes polling. `busiest_io_pct` covers
the busiest uring-kv sender or Redis I/O worker.

## Reproduce

Follow the [two-host setup and Redis prerequisites](../README.md#reproduce)
on a trusted LAN. Substitute the generator SSH alias, server address
and interface names. The server process needs a file descriptor limit
above the number of connections, for example `ulimit -Sn 8192` in a
shell with a sufficient hard limit. The driver uses `prlimit` for
large generator runs and adjusts the temporary Redis client limit.
It leaves both machines' persistent configuration unchanged.

```sh
lab=experiments/two-host-redis
out=target/two-host-redis/connection-repeat
bash "$lab/build.sh"
python3 -B "$lab/compare.py" --generator client-host --server-ip 192.0.2.10 \
  --interface eth0 --devices enp3s0 --seeds 6 --out "$out" \
  --connection-sweep 8 128 4000
python3 -B "$lab/compare.py" --generator client-host --server-ip 192.0.2.10 \
  --interface eth0 --devices enp3s0 --seeds 6 --out "$out" --resume \
  --connection-sweep 8 128 4000 --high-load-only 32 512
python3 -B "$lab/results.py" "$out" "$out/report" \
  --connection-sweep 8 128 4000 --high-load-only 32 512
```
