# TCP readiness, admission and slow readers

A connection can spend seconds waiting for the rest of a request.
It needs a socket and enough space for an incomplete frame. It takes
**no admission credit or file buffer** during that wait. A complete GET
is different. The server immediately decides whether to enqueue it or
discard it silently. A large value whose write has stalled can keep
both a credit and a buffer.

The [current server](../src/server.rs) splits TCP reception, query
execution and socket writes across a receiver, query worker and a
[calibrated number of writers](autotuning.md). Each has its own
`epoll` instance. The query worker owns the file `io_uring`.
Each writer can use a separate send ring for groups of ready sockets
and uses a direct vectored write for a lone socket.
The [design](../DESIGN.md#bounded-resources) describes the handoffs
and resource limits.

The following historical experiments used earlier fixed configurations.
See the [automatic server study](autotuning.md) for current settings.

## Silent refusals

The receiver drops refused GETs before enqueue. A refused ID creates
no work for the writer. The benchmark waits until the original deadline
and treats a missing answer as an unknown outcome. See the
[wire protocol](../SPEC.md#timing-and-failure) and
[timeout rules](../DESIGN.md#how-a-timeout-changes-the-window).

### Direct comparison with the previous release

Each row goes from `3eab77c` with explicit NAKs to silent refusals
and a window cut of one quarter. Both builds use their matching client.
Each client owns one persistent connection. Throughput counts verified
hits and misses within 2 ms. Accepted p99 includes pacing and late
verified answers.
A refusal is excluded from answer latency. With silence, a refused
request always counts as a timeout. The previous client tracked a
timely NAK separately. The last column counts matched runs where the
new client saw a lower accepted p99.

| Clients | Writers | Offer/s | Timely GETs/s | Accepted p99 µs | Timeouts | Sends per 1k timely GETs | Lower p99 |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 4,000 | 2 | 700k | 243,362 → 254,246 | 558 → 636 | 1.37% → 0.84% | 1,040.6 → 1,000.0 | 3/4 |
| 4,000 | 1 | 700k | 115,899 → 132,299 | 2,444 → 2,034 | 3.79% → 6.43% | 1,184.9 → 1,012.3 | 4/4 |
| 4,000 | 2 | 1,500k | 238,185 → 257,719 | 1,526 → 417 | 2.25% → 0.25% | 1,070.4 → 1,000.0 | 4/4 |
| 4,000 | 2 | 250k | 238,056 → 243,944 | 549 → 736 | 0.46% → 0.43% | 1,023.3 → 1,000.1 | 2/4 |
| 4,000 | 2 | 100k | 99,565 → 99,664 | 52 → 51 | 0.02% → 0.06% | 1,004.4 → 1,000.1 | 2/4 |
| 1,024 | 2 | 700k | 269,569 → 274,879 | 913 → 1,156 | 0.18% → 0.76% | 1,020.9 → 1,001.7 | 2/4 |
| 128 | 2 | 700k | 294,832 → 298,833 | 764 → 641 | 0.05% → 0.35% | 1,012.5 → 992.0 | 3/4 |
| 32 | 2 | 700k | 680,903 → 670,346 | 156 → 150 | 0.02% → 0.36% | 173.0 → 168.6 | 3/4 |
| 8 | 2 | 700k | 670,546 → 689,676 | 138 → 132 | 0.01% → 0.02% | 146.4 → 145.9 | 3/4 |
| 8 | 2 | 1,500k | 984,980 → 976,214 | 119 → 109 | 0.00% → 0.20% | 181.6 → 170.0 | 4/4 |
| 32 | 2 | 1,500k | 821,256 → 882,959 | 188 → 163 | 0.00% → 0.65% | 292.7 → 260.1 | 4/4 |

The final build used fewer sends per timely answer in 41 of 44 pairs.
At 4,000 clients, two writers and 700k/s offered, it delivered 4.5%
more timely answers per second. Over six seconds the server issued
1.52M sends versus 1.48M previously, while timely answers rose from
1.42M to 1.52M. At 1.5M/s offered, throughput rose 8.2% and accepted
p99 fell in all four pairs. With one writer, median p99 still exceeded
2 ms and the timeout rate rose.

Tail latency was variable. At 4,000 clients and two writers at 700k/s,
median p99 rose despite improving in three of four pairs. The original
run values in seed order were 3,113, 345, 658 and 459 µs. The new
values were 922, 332, 361 and 911 µs. At 1,024 clients, each build won
two pairs. The smaller client counts also show tradeoffs. At 1.5M/s
offered the eight-client case delivered 0.9% fewer timely answers,
while the 32-client case gained 7.5%.

Each performance metric is the median of four runs. Each pair shared a seed
(44001–44004). Each build ran first twice. We warmed up for three
seconds then measured three seconds at the same offered rate.
`output_calls` counts socket send operations across both phases.
We divide by all timely GETs in those six seconds. Writers can send
several frames to one socket per operation. A single ring submission
can include several operations, each with its own submission queue
entry and destination socket. These counts do not measure TCP packets.

The host was a Ryzen 9 5900HX on Linux loopback. The server used CPUs
0, 2, 4 and 6. Four generator threads used 8, 10, 12 and 14. The
fixture contained 4,096 warm 4 KiB values with a configured 5% miss
rate. Each connection had a ceiling of 16 live GETs and at most 16 GETs
per write. There was no shared client limit. To repeat the 4,000-client
case, build each version with `cargo build --locked --release`, create
the same fixture and start a fresh matching server for each run.
The command below is for the historical revisions. Omit `--writers 2`
when running the current release.

```sh
taskset -c 0,2,4,6 target/release/uring-kv serve target/example --clients 4000 --writers 2
```

From a second terminal, run the generator.

```sh
taskset -c 8,10,12,14 target/release/uring-kv bench --connections 4000 \
  --generators 4 --rates 700000,700000 --phase-ms 3000 --seed 44001
```

Use the second `phase` row for `goodput` and `answer_p99_us`.
Use both phases when normalizing final server counters. On this
host every unanswered ID in the silent runs was accounted for by
a server refusal after the final drain. A client cannot distinguish
a refusal from a slow GET at the time it expires.

### Isolating the client change

We first removed explicit NAKs and kept the original window halving.
With 4,000 clients and two writers at 700k/s, throughput rose from
224,508 to 251,954 timely GETs/s, but sends per answer increased at
eight and 32 clients. We then used a fixed silent server to compare
halving with removing one quarter of the slots on timeout. Both clients
doubled the pacing interval at one slot.

At 700k/s, cutting a quarter kept batches larger at eight and 32
clients and saved sends in every pair. Throughput was within 1% of
halving at those two client counts. At 1.5M/s, the smaller cut improved
throughput in seven of eight pairs and reduced sends per answer in
all eight. At 32 clients, timely throughput rose from 821k to 873k/s,
accepted p99 moved from 165 to 163 µs and timeouts rose from 0.36% to
0.64%. We chose the smaller cut for throughput and send efficiency.

With 4,000 clients even 1.5M/s offers just 375 GETs/s per client. The
2.67 ms period exceeds the 2 ms deadline. These clients start at one
slot and stay there, so changing the larger-window cut has no direct
effect. Variation between runs at this fanout can be substantial.

### One-slot backoff and pacing hints

We tested the alternatives in separate matched experiments with a
three-second warmup, three seconds of measurement at the same load
and a drop to 100,000 GETs/s for three seconds. These measurements
use the middle phase. Rates are medians across four seeds, timeout
percentages pool sent requests and p99 pools verified answer histograms.

- With 4,000 clients and two writers at 700,000 GETs/s offered, keeping
  75% of the window or nominal pacing rate after loss gave 246.0k timely
  GETs/s versus 245.7k for halving. With one writer, gentler backoff
  raised timeouts from 6.38% to 16.52%. It helped the first 500 ms of
  recovery, from 57.2k to 74.4k timely GETs/s. Steady load took priority.
- In runs with gentle backoff, we piggybacked a pacing hint on regular
  replies. Dividing the admission limit by the target latency and
  sharing it across recent senders gave only 65.2k timely GETs/s at
  4,000 clients and two writers. Basing the hint on measured retirement
  rate reduced timeouts from 1.45% to 0.41%, but throughput fell from
  246.1k to 236.7k and p99 rose from 854 to 1,084 µs. Neither hint
  shipped. Results depend on the tested estimator and workload.

## Historical measurements

The following results predate silent refusals. The measured servers
sent explicit negative acknowledgments (NAKs) for overload. Those
latencies and client reactions describe the older protocol. The
[current receiver](../DESIGN.md#refusing-a-get) counts refusals locally
and continues parsing without creating a reply.

## Independent clients

**Pacing made the largest difference at a window of one GET.** With
4,000 separate sockets at 700,000 GETs/s offered, each client could
send at most 175 GETs/s. Every write started one GET. Each client
controlled its own window, pacing and workload. There was no shared
concurrency limit.

The table shows median **timely hits and misses per second**. The
percentage in parentheses is the share of sent GETs that timed out.
The generator declines some offers before sending. Those offers use
no live slot and are excluded from both numbers.

| Offered GETs/s | Window only | Pace at one slot | Pace and estimate RTT |
| ---: | ---: | ---: | ---: |
| 100,000 | 98,158 (0.00%) | 98,329 (0.01%) | 95,591 (0.10%) |
| 150,000 | 410 (96.69%) | 86,487 (3.59%) | 92,187 (2.65%) |
| 700,000 | 1,709 (96.69%) | 105,721 (8.58%) | 102,191 (6.67%) |

With a window alone, a client could send again after a timeout even
while the server still owed it a reply. At 700k/s the median p99 of
all verified answers reached 150 ms against a 2 ms deadline. Many
NAKs also arrived late. Pacing spread out the next attempts and
declined offers whose pause already consumed the budget.

The last column adds the smoothed round trip to the remaining pause.
At 700k/s the generator declined about 571k GETs/s locally and sent
122k/s. The p99 for all verified answers was 2.53 ms including pacing
and 1.64 ms from the write. Compared with pacing alone, fewer sends
timed out, but timely throughput also fell by 3.3%. At 150k/s both
measures improved.

In a separate set of runs we added a margin equal to the smoothed
absolute prediction error. At 700k/s this reduced timeouts from
6.58% to 5.58% and timely throughput from 103,762 to 101,077 GETs/s.
We kept the simpler estimate.

Each cell uses three interleaved three-second runs, seeds 8700–8702,
with a fresh server and clients for each run. Paced clients shortened
their send interval by 1/16 on each timely answer. The temporary
controls disabled the RTT term, then also disabled pacing. The
three-thread server at `34b0faf` ran on CPUs 4, 6 and 2 with a ceiling
of 128 admitted GETs. Four generator threads shared CPUs 8, 10, 12
and 14. The workload used 4,096 cached 4 KiB values and 5% misses.
These short loopback tests share a host. They measure the cost of
separate senders and sockets, with no physical network between them.

### Recovery after a burst

The [three-phase run](../README.md#measure-backpressure) keeps the
same 4,000 sockets open as aggregate demand goes from 100k to 700k
and back to 100k GETs/s. Each phase lasts three seconds. The clients
keep their estimates and backoff across phases. The table reports
median timely answers per second over five paired runs with alternating
order, seeds 8800–8804.

| Recovery rule | Initial 100k/s | Overload at 700k/s | Back to 100k/s | Final second |
| --- | ---: | ---: | ---: | ---: |
| Shorten the interval by 1/16 on every timely answer | 95,942 | 100,718 | 72,993 | 82,019 |
| Also halve a long interval after a fast answer | 99,753 | 97,594 | 91,845 | 99,823 |

A long interval here means at least 100 ms, the lifetime of the RTT
estimate with this budget. The faster recovery requires a verified
answer in under 125 µs. It raised throughput during recovery by 26%.
During overload timely throughput was 3% lower and timeouts went from
7.34% to 7.47% of sends. These short runs vary with host load.

The distinction between local rejection reasons matters during
recovery. With gradual recovery the client declined 26,975 offers/s
after demand dropped. Just 49/s of those needed the RTT estimate
to reach the budget. The rest had too much backoff remaining.

### Does a falling RTT signal recovery?

We repeated the same three-phase cycle four times per policy, rotating
the order for seeds 8900–8903. The comparison kept the fast probe rule
above. At one slot, each additional signal increased the reduction in
the send interval from 1/16 to 1/4. The signal came from consecutive
updates to the same client's smoothed RTT, measured from write to
verified hit or miss. The first sample after expiry could not establish
a trend. Only a timely answer could accelerate sending.

| Additional signal | Timely/s at 700k | Timely NAKs | Timeouts | Timely/s back at 100k |
| --- | ---: | ---: | ---: | ---: |
| None | 102,151 | 9.18% | 7.05% | 91,545 |
| Any decrease in the average | 88,766 | 22.08% | 8.14% | 86,072 |
| Average falls at least 1/16 and latest RTT < 125 µs | 91,809 | 14.60% | 8.30% | 88,001 |
| Two decreases in a row and latest RTT < 125 µs | 98,926 | 12.47% | 7.94% | 90,621 |

Both percentages use sent GETs during overload as the denominator.
The three signals cost timely answers during both overload and recovery
in every paired run. A quick reply could pull the average down while
the server was still refusing work. When clients sped up too early,
they received more NAKs and had to slow down again.

### Using the RTT estimate for recovery

Next we tested whether the **average itself was low**. This comparison
used five matched cycles in rotating order, seeds 9000–9004. Every
client continued to back off on timeouts and NAKs and to use fast
probes after long pauses. A fresh smoothed RTT below 125 µs allowed
the client to shorten the interval by a quarter on a timely answer.
The third rule also required the average to have just fallen.

| Additional signal | Timely/s at 700k | Timeouts at 700k | First second back at 100k | Recovery average/s |
| --- | ---: | ---: | ---: | ---: |
| None | 95,996 | 8.01% | 77,480 | 91,201 |
| Low average | 102,278 | 6.79% | 84,533 | 93,834 |
| Low and falling average | 98,678 | 7.42% | 82,831 | 94,001 |

We kept the [low average rule](../DESIGN.md#how-a-timeout-changes-the-window).
It improved the first second of recovery in all five pairs, by 9%
when comparing medians. Over the full three seconds of recovery, it
won three pairs. The two rules using a low average finished within
0.2% of one another on that measure. Overload throughput varied
across pairs, so the higher median here is not a reliable peak.

With **1,024 clients** the same workload gave each client more frequent
observations. Across three matched cycles, seeds 9100–9102, the low
average rule raised median timely throughput in the first second
after the burst from 35,212 to 50,008 GETs/s. Over the full three
seconds it rose from 62,449 to 75,109 GETs/s. The cost was a 3.7%
decrease during overload, from 131,322 to 126,455 GETs/s. Both the
recovery gain and overload cost appeared in all three pairs.

The low average rule is a recovery heuristic for this workload.
On a network where the normal round trip already exceeds 1/16 of the
budget, clients will usually recover at the gradual rate.

## Three-thread server

These historical runs used the generator at `34b0faf` and an experimental
variant. Both could size writes using a worker's combined demand. Their
throughput describes applications able to batch that work. Use the
[independent-client model](../DESIGN.md#how-the-sender-reacts) for
separate callers.

The table separates the server change from an experimental client
change. Each cell is the median number of verified hits and misses
per second received within 2 ms. NAKs and late answers are excluded.

| Workload and sender | Single-thread server at `4159d32` | Three-thread server |
| --- | ---: | ---: |
| 32 streams, 64 live, 700k/s offered, earlier client | 489,513 | 529,974 |
| 1,024 streams, 1,024 live, 1.5M/s offered, earlier client | 14,421 | 20,697 |
| Same overload, experimental aggregate window | 445,223 | 752,325 |

At 1,024 streams the earlier client backed off on individual sockets
until it averaged 1.13 GETs per write on the new server. The experiment
let each generator adjust its total across sockets, starting with one
write. It cut the window by a quarter on sustained refusals, halved it
on timeout and grew by a write after healthy replies. It kept 16 GETs
per write. The independent-client benchmark does not pool that demand.

With that same experimental sender, splitting the server increased
timely throughput by 69% and raised server CPU time per timely answer
from 2.31 to 3.48 µs. These are short loopback runs on one machine.
They measure the tradeoff between throughput and CPU at this load.

Each comparison used five interleaved 1.4-second runs, seeds 7600–7604,
4,096 cached 4 KiB values, 5% misses, a 128-GET admission ceiling and
16 GETs maximum per write. The old server ran on CPU 4, the new server
could use CPUs 4, 6 and 2, and four generators shared CPUs 8, 10, 12
and 14. All runs used individual 13-byte NAKs.

## Earlier single-thread experiments

The remaining measurements include the former Tokio server. The early
write experiment predates routing NAKs through the query worker. The
slow-stream commands also work with the current implementation.

## Many connections, little work per connection

The slow workload opens all the streams before timing. Each slow peer
sends one 26-byte GET in pieces of 3, 14, 8 and 1 byte. It reads the
reply header and 4 KiB body in three stages. With a 1,448-byte TCP
send MSS, Linux reported four outgoing data segments and three
incoming data segments per successful slow lookup. We checked the
response ID, status and bytes for every stream.

The first comparison used four runs of four seconds per configuration.
In one workload all 4,096 clients were slow (1,024 GETs/s total).
In the other, eight of those connections continuously sent traffic
while 4,088 ran the slow workload. CPU is the share of one server core
in the slow-only interval. Timely GETs/s and p99 cover **only the eight
busy streams** in the mixed workload.

| TCP implementation | Slow-only CPU | Fast timely GETs/s | Fast answer p99 | Slow NAKs per mixed run |
| --- | ---: | ---: | ---: | ---: |
| Original `poll` loop, raised connection cap | 87.4% | 94,467 | 828 µs | 192 |
| Direct `epoll` | 6.2% | 472,991 | 176 µs | 0 |
| Async Rust with batched `epoll` | 7.9% | 469,944 | 167 µs | 0 |
| Tokio readiness future per stream | 7.6% | 455,665 | 164 µs | 0 |

All slow-only requests succeeded. The zeroes in the mixed column are
medians. The batched async server refused one slow GET across the four
runs. In this comparison, the readiness change and removal of whole-table
scans accounted for most of the gain. A future per stream offered no
consistent throughput advantage. This comparison used up to 256 ready
descriptors per turn, before the early NAK change.

At **16,384 connections**, the batched async server handled 16,384
slow GETs in each eight-second window at a median 11.9% of one core.
With eight busy streams, all 16,376 slow GETs in each run succeeded.
The fast streams delivered a median **476,016 timely GETs/s** with
184 µs p99. Three runs ranged from 451,295 to 500,962 timely GETs/s.
Setup and teardown are excluded. The 16,384 count refers to simultaneous
connections. File reads remained bounded at 32.

We repeated the 4,096-connection measurement on the selected build
with four ready descriptors per turn and early refusals. Over three
runs, slow-only CPU was 7.75% of a core. In the mixed workload the
busy clients delivered **470,362 timely GETs/s** at **183 µs p99**.
All 4,088 slow GETs succeeded in each mixed run. Repeating the
16,384-connection test on this build gave 11.6% of a core with slow
traffic alone. In the mixed case the eight busy clients delivered
**461,493 timely GETs/s** at **206 µs p99**. One of 49,128 slow GETs
received a NAK across those three runs. All the others succeeded.

Run the same traffic pattern against the current checkout with

```sh
cargo build --release --locked
python3 scripts/slow_streams.py --connections 4096
python3 scripts/slow_streams.py --connections 4096 --busy 8
python3 scripts/slow_streams.py --connections 16384 --ms 8000 --busy 8
```

The [script](../scripts/slow_streams.py) starts a temporary loopback
server and verifies both workloads. The server and generator each need
more file descriptors than the connection count. One source address
also needs enough ephemeral TCP ports. The script leaves CPU placement
to the OS.

## Isolating the cost of idle sockets

This control held the eight busy clients and their shared window of 64
GETs fixed. Extra sockets sent **no bytes**. We verified the server had
accepted them before starting the timed workload. Each cell is the
median timely GETs/s from six runs of three seconds, seeds 620–625.

| Open TCP streams | `poll` | Direct `epoll` | Async batched `epoll` |
| ---: | ---: | ---: | ---: |
| 8 | 494,747 | 493,822 | 494,958 |
| 128 | 383,727 | 493,747 | 492,215 |
| 1,024 | 243,765 | 494,156 | 488,810 |
| 4,096 | 97,435 | 491,645 | 502,115 |

At 4,096 open streams the median answer p99 was 778 µs with `poll`
and 145 µs with async `epoll`. The `poll` control changed only the
server's previous compile-time connection limit from 128 to 8,192.
In three short checks at 8, 32 and 128 total connections, the medians
were within 1.5% of the unmodified binary. Every server used the same
generator and accounting in this comparison.

## Socket reads and file reads

The network prototypes used real `IORING_OP_RECV` requests, one
1 KiB receive buffer per socket, and the same independent positional
file reads. One version used `IORING_OP_WRITEV` for replies. A second
version wrote directly to TCP with nonblocking vectored writes.
A third gave network receives their own ring, so the server could reap
file completions before handling new arrivals.

In a separate three-run comparison at 4,088 slow and eight fast clients,
the shared TCP and file ring with vectored write submissions delivered
516,541 timely fast GETs/s versus 479,574 for async `epoll` with eight
events per turn. Median server resident memory after opening the slow
connections was 8,800 versus 4,356 KiB. This is process memory and
excludes kernel socket queues. Median fast refusals were 1,580 versus
114 per four-second run.

The advantage depended on the load. With both receives and vectored
writes on one ring, four 2.2-second runs at eight busy streams gave
494,779 timely GETs/s against 485,605 on `epoll`. At 128 busy streams
with 128 shared client slots and a 32-GET admission ceiling, the same
two builds delivered **26,537 and 376,461 timely GETs/s**, respectively.
The ring prototype refused 82% of requests. The `epoll` build refused
10%. Capping the ring at eight receive completions per pass did not
resolve that drop.

In a second comparison all servers wrote directly to the socket.
The following are medians of three two-second runs, seeds 810–812.
The constrained case used 128 shared client slots and a 32-GET
admission ceiling. All three variants used early refusal writes.

| Workload | Async `epoll` timely/s | Shared ring timely/s | Separate rings timely/s |
| --- | ---: | ---: | ---: |
| 32 busy streams | 479,513 | 521,777 | 463,151 |
| 128 busy streams, constrained | 377,087 | 41,649 | 356,685 |
| 4,096 busy streams | 436,578 | 460,709 | 426,955 |

For the constrained row, the corresponding NAK p99 values were 319,
841 and 269 µs. The shared ring also used a different receive budget.
To check the scheduling explanation, we tried a shared ring that first
processed completions, then handled up to four receive tokens. That
recovered 364,383 timely GETs/s compared with 41,368 for the original
shared ring in three further runs. The evidence points to the order
and amount of work per turn. It does not establish an inherent
throughput limit of `io_uring`.

We kept batched `epoll`. It avoids a posted user-space receive buffer
on every idle stream and handles the constrained workload well.
The TCP `io_uring` variants remain experiments.

## Admission and refusal timing

Once a complete frame is in memory, its admission decision takes
place during parsing. The early write pass tried to send the NAKs
from that read together. It ran before reading the next stream or
dispatching more GETs. No reply waited for a batch to fill. A successful
write here means the local TCP stack accepted the bytes.

We measured the round trip on the client, starting at its first write.
With 128 streams, 128 shared client slots and a server ceiling of 32,
the early write moved capacity NAK p99 from 354 to 323 µs. Timely
throughput went from 396,849 to 390,663 GETs/s. At 1,024 streams,
64 shared slots and a ceiling of 16, NAK p99 went from 276 to 260 µs
while throughput went from 250,720 to 237,437. Those are medians of
three 1.8-second runs, seeds 821–823, with four events per turn.

We also probed an independent stream once per millisecond with a
zero-budget GET. That always causes a NAK, even when the server has
spare capacity. The table gives median probe p99 over four two-second
runs, sampling the middle 1.5 seconds. The probe measures the whole
path including time before the server reads the request.

| Busy streams | Shared client slots | Server ceiling | Deferred write | Early write |
| ---: | ---: | ---: | ---: | ---: |
| 8 | 64 | 128 | 154 µs | 112 µs |
| 32 | 256 | 128 | 1,011 µs | 888 µs |
| 128 | 128 | 32 | 390 µs | 485 µs |
| 1,024 | 64 | 16 | 351 µs | 330 µs |

The early write provides an earlier opportunity to send a refusal.
It cannot guarantee a faster round trip. We chose **four ready
descriptors per turn** to balance taking new arrivals with finishing
existing work. At two, a turn can take two typical writes of 16 GETs
and dispatch all 32 before reading again. This improved throughput in
some tests but rarely signaled overload at moderate load. At eight,
bursts filled the FIFO before replies could release enough credits.

### Open connections and live GETs

With 1,024 continuously active connections, we varied the shared
client window alone. These are medians of three 1.5-second runs per
setting, seeds 850–852, with the default server limits. Timeouts and
unanswered requests are counts per run. Unanswered requests are a
subset of timeouts.

| Shared live GETs | Timely GETs/s | Answer p99 | Timeouts | Unanswered |
| ---: | ---: | ---: | ---: | ---: |
| 64 | 470,108 | 162 µs | 0 | 0 |
| 256 | 365,643 | 818 µs | 0 | 0 |
| 512 | 361,964 | 1,548 µs | 0 | 0 |
| 1,024 | 21,752 | 32,185 µs | 540,248 | 193 |

These results led to an earlier default of 64 shared live GETs.
Use `--max-live-total 64` to reproduce that limit. Current clients
operate independently unless a shared limit is requested. The window
bounds unexpired requests. Client expiry releases capacity even when
the old request is still in TCP or on the server. At high load that
can delay feedback well beyond the 2 ms deadline. These measurements
do not establish the best window for a network with a different RTT.

## When the socket really stops accepting bytes

A client reading slowly does not necessarily stall the server. TCP can
accept a complete value locally while the peer is still reading it.
We used small receive windows and 64 KiB values to force the server
to encounter `WouldBlock`. Each blocked stream keeps its unfinished
frame. When writability returns it resumes at the exact offset.

In seven paired checks, four stalled streams held all four file buffers
while the admission limit was eight. A fifth stream requested a 4 KiB
value. Previously the server enqueued it, then could not even start the
lookup during the 250 ms that we deliberately withheld reads. It
succeeded after we let the four peers drain. With the new check the
fifth stream received a NAK in all seven trials, at **153 µs median**
(113–527 µs). No file read ran for the refused GET. A fresh request
after drain succeeded each time. A further five checks on the final
build all returned NAKs before drain, at a median of 138 µs.

This guard gives prompt feedback. It cannot free a buffer already in
use. If slow readers hold every admission slot, the server refuses
other work until progress resumes. A NAK on a blocked stream also
waits behind the bytes already in that stream. There is no automatic
cancellation, retry or per-request server timer.

We reproduced that limit in two checks with 40 readers requesting
one 64 KiB value each. The first 32 stalled writes occupied all 32
initial admission slots. Every GET from eight additional busy streams
received a NAK for the entire 1.2-second interval. Once the peers read
their replies, a fresh lookup succeeded. With one 4 KiB value per
reader, none of the 40 writes blocked and the busy streams delivered
roughly 20,000 timely GETs/s, the configured ceiling for these checks.

## What a larger write changes

The historical generator had four workers. Each could send its next
write to any of its streams. One version divided demand by the number
of streams, while the other used worker demand, the initial send MSS and
the live windows. These rows compare the two generators on the same
async server with a shared window of 64, four runs of 2.5 seconds,
seeds 650–653. Every stream participated in every run.

| Active streams | Earlier GETs/write | Earlier timely/s | New GETs/write | New timely/s |
| ---: | ---: | ---: | ---: | ---: |
| 8 | 16 | 506,195 | 16 | 500,288 |
| 32 | 16 | 484,446 | 16 | 482,090 |
| 128 | 1 | 103,944 | 16 | 462,548 |
| 1,024 | 1 | 95,324 | 16 | 433,383 |
| 4,096 | 1 | 84,315 | 16 | 458,596 |

This changes the generated traffic. A real application with one
independent GET per caller cannot combine unrelated TCP streams.
Use `--batch-size 1` for that workload.

### Writes and TCP segments

We used [Linux TCP_INFO counters](https://github.com/torvalds/linux/blob/master/include/uapi/linux/tcp.h)
on the test sockets. These count data segments, excluding pure ACKs.
They cannot establish the physical packet or CPU costs of a NIC.
[TCP stream boundaries](https://www.rfc-editor.org/rfc/rfc9293.html#section-3.7)
and [segmentation offloads](https://www.kernel.org/doc/html/latest/networking/segmentation-offloads.html)
both matter when interpreting a write count.

With one persistent stream, 300 exchanges per run, three repeats and
a measured MSS of 1,448 bytes, 55 GETs (1,430 bytes) fit one request
segment. A 56th took a second segment. These two boundary tests used
misses and raised the stream limit for the test. Ordinary 16-GET
writes contain just 416 bytes. For 16 full hits sent together, the
server typically issued **one write for 65,744 bytes**, delivered as
46 data segments at that MSS. Sending the GETs individually used 16
request segments and gave only 1.72 replies per server write.

To separate write size from request segment count, we varied
[`TCP_MAXSEG`](https://man7.org/linux/man-pages/man7/tcp.7.html)
before connecting. We used only misses to keep all 16 replies within
one segment. Each row is a median of six 1.8-second runs with eight
streams, 64 shared slots and a three-million GET/s ceiling.

| GETs/write | Send MSS | Request segments/write | Timely misses/s |
| ---: | ---: | ---: | ---: |
| 16 | 416 B | 1 | 1,805,383 |
| 16 | 415 B | 2 | 1,828,348 |
| 8 | 416 B | 1 | 1,097,441 |
| 8 | 415 B | 1 | 1,126,011 |

On loopback an extra request segment at fixed write size showed no
measurable penalty in this test. More GETs per call also amortize
parsing, scheduling and response writes. A physical network needs its
own measurements before assigning a cost per packet.

### Keeping requests together in the FIFO

A prototype grouped up to 16 adjacent admissions from one server read.
The protocol has no client batch delimiter. A server read may split
or combine writes. We kept per-GET accounting and sent available
replies without waiting for an entire group to finish.

Across four two-second runs at 32 streams and 64 shared slots, grouping
changed median replies per write from 15.96 to 15.95. Timely throughput
went from 477,733 to 486,206 GETs/s. At 256 slots it went from 268,783
to 253,925. The current FIFO retains one entry per GET. Reply coalescing
already captured nearly all of the available grouping in the first case.

## Measurement conditions

All tests ran as an ordinary user on Linux 7.0.0-44-generic, on a
Ryzen 9 5900HX. The server was pinned to CPU 4, four generator threads
to CPUs 8, 10, 12 and 14, and the slow workload to CPU 6. Rates are
aggregate. Unless specified otherwise, busy traffic used a ceiling
of 700,000 GETs/s, 5% misses, 4,096 warm 4 KiB values, 16 live GETs
per stream and 64 shared live GETs. The server started at 32 GETs,
allowed 128 globally, and used 32 file reads and 64 payload buffers.

Timely throughput counts verified hits and confirmed misses within
2 ms from the client's first write. Answer p99 includes late answers.
NAK latency covers complete refusals, including late ones. Each median
summarizes run-level measurements. Short runs and loopback results do
not predict remote network or cold disk performance. No server
per-request timing was added.
