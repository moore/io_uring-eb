# Generating application demand

A useful overload test answers two questions. How much independent demand
did the application have, and how much of it did the client and server
complete on time? The benchmark can now record both. See the
[loopback study](../experiments/demand/README.md) for measured examples.

## Try a trace

From the repository root, run `cargo build --release --locked`. The following
command generates a two-second schedule in memory. It needs no server,
network access, `io_uring` or wall-clock wait.

```sh
target/release/uring-kv bench --demand combined --rates 100000 \
  --connections 128 --generators 6 --phase-ms 2000 --sample-ms 1 \
  --burst-on-us 5000 --burst-off-us 15000 --burst-share 0.5 \
  --arrival-seed 60100 --demand-only > demand.jsonl
tail -n 1 demand.jsonl
```

On the test host this drew 192,388 opportunities. The source spent
462.54 ms in its high state. At the two conditional rates below that
is about 192,508 expected arrivals given those state durations.
The long-run target was 200,000 over two seconds. Normalizing each
trial to exactly 200,000 would remove real variation from the model.

Remove `--demand-only` to run the same schedule against a listening server.
Pass its address, record count and value size if they differ from the
[defaults](../README.md#run-the-server-and-client-separately).
The first JSON line has kind `demand` for a preview or `client` for
a live test. Each phase emits its samples followed by its summary.
Compare `schedule_id` and `offered_per_stream` between preview and run.

## Choose an arrival process

`--rates` has one aggregate rate R per phase, in GETs per second. Each
phase lasts `--phase-ms`. The default `--demand paced` retains the
[staggered ceiling and same-client batching](../DESIGN.md#paced-demand-and-batching).
The other modes use R as a long-run mean. A short phase can even be empty.

| Model | Low state | High state | Interpretation |
| --- | ---: | ---: | --- |
| `poisson` | R | R | Independent arrivals at a fixed intensity |
| `bursty` | 0 | R / d | A common source switches between silence and activity |
| `combined` | (1 − b) R | (1 − b) R + b R / d | Background demand plus an intermittent source |

The mean ON and OFF durations are A and B. Their defaults are 5 and 15 ms,
so the long-run fraction of time ON is d = A / (A + B) = ¼. In combined mode
`--burst-share` b is the fraction of *long-run requests* due to the burst
source. At b = ½ and R = 100k/s, the background is 50k/s. During a surge
another 200k/s arrives. The weighted mean is ¼ × 250k + ¾ × 50k = 100k/s.
Increasing both durations by the same factor stretches the surges without
changing either conditional rate.

The [builder](../src/client/demand.rs) starts in the high state with
probability d. It draws independent exponential holding times and carries
the current state across phase boundaries. Within a constant-rate segment
it draws exponential gaps with mean 1 / rate. At each change it restarts
that clock using the new rate. Exponential waiting times are memoryless.
In combined mode the conditional rate is the sum of the two Poisson rates,
which gives the same arrival process as merging independent streams.
`offered_on` counts all ON arrivals, including the background.

A single state schedule represents a common event such as a traffic surge
affecting many application instances. By default the generator assigns each
arrival uniformly to one client, giving each connection its own Poisson stream
conditional on that schedule. Independent burst clocks per client would
smooth the aggregate as connections increased. A shared state preserves
the surge when testing 8 or 4,000 clients. It does not combine their writes,
windows or congestion feedback.

These are controlled synthetic models. The example durations and share
are hypotheses, with no production trace used to fit them. They cover
short-range correlation at one time scale. They leave key popularity,
record size, reads versus writes, multi-GET dependencies, session behavior
and correlation between slow keys and arrival peaks for separate studies.

## Choose which connections receive demand

Use `--traffic-profile` with Poisson, bursty or combined demand. It
changes which virtual client receives each offer. Arrival times and
burst boundaries stay fixed for a given schedule. The first JSON line
of a preview or live test records the selected `traffic_profile`.
Connection IDs below start at zero.

| Profile | Where each offer goes | Minimum connections |
| --- | --- | ---: |
| `uniform` (default) | All connections have equal probability. | 1 |
| `rotating` | With 80% probability, choose uniformly among connections 0–11 for the first 250 ms, then 12–23 for the next 250 ms. Alternate throughout the run. | 24 |
| `hot` | With 80% probability, choose connection 0 for the entire run. | 2 |

Both skewed profiles distribute the other 20% uniformly over connections
outside the current active group. In `rotating`, the previous group still
receives this background demand. The 250 ms clock starts at the first
phase and runs continuously across phase boundaries. Each group of 12
contains two clients per generator when using six generators. Changing
the number of generators leaves the chosen clients unchanged.

For example, add `--traffic-profile rotating` to the preview command above,
then compare its `offered_per_stream` with the uniform run. The shares are
probabilities for individual offers. The observed shares vary, especially
in short runs. The client still applies its own window and backoff, so a
hot connection can send a much smaller share than it receives. The key
generator still uses per-client offer ordinals. Changing the traffic
profile can therefore change the sequence of keys.

## Replay and dispatch

- `--seed` sets fixture-key selection and backoff jitter. `--arrival-seed`
  defaults to the same number and can vary timing and client assignment
  independently. Separate pseudo-random streams drive state changes,
  gaps and routing. Bursty and combined runs with matching phase lengths,
  durations and arrival seed share the same ON intervals.
- The precomputed trace stores only nanosecond time, worker-local client
  index and per-client offer ordinal (16 bytes per event before vector
  capacity overhead). It contains no keys, GET frames, response IDs or
  send reservations. It is partitioned across workers after each draw.
  Generator count, sample width and client feedback leave the trace
  unchanged. The schedule ID is a diagnostic fingerprint of arrival
  times and virtual client indices. Keep all other benchmark parameters
  with it for reproducibility.
- The fixture key and staggered miss pattern use the opportunity ordinal
  on that client. A skipped opportunity cannot change later keys. The
  subset actually sent can have a different miss ratio. Paced mode still
  uses the send ordinal. Each stochastic send starts one GET. No future
  arrival is pulled forward to fill a packet. The existing initial window
  sizing and feedback period continue to use nominal per-client demand.
- When a second arrival is already due, the generator may handle it
  before returning to the next socket read. It checks time, expiry and
  the client's gates again for that arrival. Each turn handles at most
  two opportunities after discarding stale arrivals. The worker never
  combines writes across connections.
- Each worker consumes the trace in time order. With a common deadline
  budget, the sent attempts are also in expiry order. A cursor advances
  over them once, skipping completed requests. The paced schedule keeps
  a deadline heap because a deferred request can start after a newer
  request and still expire first.
- The benchmark validates its nominal and realized counts before connecting.
  Each can be at most 10 million per run. The same bound applies to sample
  bins and burst intervals. Split oversized runs or reduce the rate.
  A draw that exceeds the bound fails explicitly without clipping the trace.

## Accounting

A scheduled arrival has one outcome. In order of evaluation, the worker
discards stale opportunities, checks socket readiness, per-client room,
backoff, estimated round trip and the optional shared concurrency cap,
then attempts a nonblocking write. Every sample and phase satisfies

```text
offered    = generator_late + suppressed + local_rejected + sent
suppressed = socket_blocked + window_full + backoff + shared_full
sent       = hits + misses + timeouts
timeouts   = late + unanswered
```

`target` is still the nominal count derived from rate and time.
`offered` is the actual draw. `generator_late` means dispatch missed
`--max-lag-us` (50 µs by default), the phase ended, or less than 1 µs of
wire budget remained. The 50 µs limit is an experimental choice, 2.5% of
the default deadline. Tighten it for finer timing studies. A large value
can compress delayed starts together. A small value discards more starts.
The live `client` line reports `generator_late_per_generator` in the
same worker order as `sent_per_generator`. Both arrays cover all phases,
including any warmup. Compare each worker's late count with its offered
load by summing `offered_per_stream` over client IDs assigned to that
worker (client ID modulo the actual generator count).

A full window or active backoff ends that opportunity immediately.
A failed RTT estimate counts in `local_rejected`. A write that starts
no byte counts in `socket_blocked` and returns its reservation. Once
a frame starts, any unwritten suffix must finish on that connection.
Client timeouts release the window slot once. Late replies are verified.
There is no retry and no queue of waiting GETs.

| Field | Interpretation |
| --- | --- |
| `timely_offered_pct` | 100 × timely verified replies / all scheduled opportunities, including generator misses |
| `timely_sent_pct` | 100 × timely verified replies / sent GETs |
| `answer_p99_us` | Scheduled arrival to complete verified reply, including late answers |
| `wire_answer_p99_us` | Dispatch to complete verified reply, including late answers |
| `p99_us` | Scheduled arrival to complete reply among timely answers only |
| `dispatch_lag_p50_us`, `dispatch_lag_p99_us` | Scheduled arrival to dispatch among sent GETs only |
| `offered_fano`, `wire_fano` | Sample variance divided by mean of counts per sample, including zeros |
| `offered_gap_cv`, `wire_gap_cv` | Population standard deviation divided by mean of successive gaps inside a phase |

Timely means a full response observed strictly before the original deadline.
The sender deducts dispatch lag from that budget, rounding the remaining
wire budget down to whole microseconds. The first dispatch timestamp
precedes request encoding and the write. `wire_starts` bins those timestamps.
All other outcomes stay with the scheduled arrival, even when a dispatch
or reply crosses a sample boundary. No start moves into a later phase.
The wire measurements describe the client side of TCP. Packet arrival
at the server can differ. A missing reply contributes no latency.
Undefined ratios and quantiles are JSON `null`.

## How to judge the generator

Start with 1 ms samples so a typical 5 ms ON period spans several bins.
For Poisson demand, both gap variation and count dispersion should approach
one over a sufficiently long run. For bursty traffic the count dispersion
depends on the bin width. Compare offered to dispatched counts and gap
variation at the same time scales. Inspect `generator_late` alongside
latency. A run where the generator falls behind cannot establish a server
capacity limit. Compare the same schedule with different numbers of workers
to test that diagnosis. A low p99 on its own can hide missing demand.

The [distribution tests](../tests/demand.rs) also compare observed counts
to the stationary two-state model. With T the sample width in seconds,
τ = AB / (A + B) in seconds and V = d(1 − d)(high − low)², the count
variance-to-mean ratio is

```text
1 + (2 V τ / R) × [1 − (τ / T) × (1 − exp(−T / τ))]
```

This follows by integrating the rate autocovariance V exp(−u / τ)
over all pairs of times within one bin. The [client tests](../src/client/tests.rs)
separately check stale bins, worker assignment, skipped offers, short writes,
window credits and deadline release.

## Research behind the choices

- Schroeder, Wierman and Harchol-Balter show how completion-dependent
  demand can alter queueing and the apparent benefit of scheduling. We
  separate application arrivals from the sending policy. [Open Versus Closed](https://www.usenix.org/legacy/event/nsdi06/tech/full_papers/schroeder/schroeder.pdf)
- Mi and colleagues use two-state processes to introduce controlled,
  correlated surges in client-server benchmarks. Here the switching
  state controls external arrival intensity. [Injecting Realistic Burstiness to a Traditional Client-Server Benchmark](https://www.cs.wm.edu/~exsmir/docs/icac09.pdf)
- Lazarou, Xia and Frost analyze the two-state Markov-modulated Poisson
  process and dispersion across time scales. [Internet Traffic Modeling Using the Index of Variability](https://www.ittc.ku.edu/publications/documents/Lazarou_IASTEDmas2003-Geroge-traffic-modeling.pdf#page=4)
- Kogias and colleagues check whether traffic actually transmitted by
  a generator has the intended timing. Our count and gap diagnostics
  are descriptive checks. Lancet additionally tests the distribution
  statistically. [Lancet, system stability](https://www.usenix.org/system/files/atc19-kogias-lancet.pdf#page=8)
