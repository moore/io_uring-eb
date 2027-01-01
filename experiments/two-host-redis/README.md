# Two-host GET benchmark with warm mmap, fully locked mmap and Redis

[Interactive comparison](report.html) · [Medians and paired differences](summary.csv) · [All 144 trials](trials.csv)

The [connection count experiment](connections/README.md) compares warm mmap
and Redis at 8 to 4,000 connections on the same machines and binaries.

On this gigabit setup, warm mmap and Redis both delivered about 259,000
timely GETs/s at the highest demand. I would keep warm as the default.
Locking all records helped under bursts, but the benefit varied with load.

## Results

Each cell gives **timely GETs/s · p99 from scheduled arrival · deadline
misses among sends**. The deadline was 2 ms. The default workload was
Poisson with one generator port. Dual used both generator ports.
All workloads sampled existing keys uniformly.

| Scheduled demand | Warm | Fully locked | Redis 8.0.5 |
| --- | ---: | ---: | ---: |
| 128 B · 100k/s | 99.7k · 284 µs · 0.03% | 99.5k · 275 µs · 0.02% | 99.6k · 348 µs · 0.03% |
| 128 B · 200k/s | 193.9k · 421 µs · 0.15% | 193.3k · 440 µs · 0.11% | 193.3k · 616 µs · 0.03% |
| 128 B · 300k/s | 224.4k · 1,635 µs · 0.31% | 221.2k · 1,646 µs · 0.47% | 234.5k · 1,749 µs · 0.21% |
| 128 B · 700k/s | 258.6k · 1,871 µs · 0.37% | 232.1k · 1,699 µs · 0.40% | 258.8k · 1,849 µs · 0.27% |
| 128 B · 200k/s combined | 131.3k · 1,655 µs · 0.45% | 138.1k · 1,782 µs · 0.21% | 137.3k · 1,812 µs · 0.31% |
| 128 B · 300k/s dual | 204.2k · 1,479 µs · 0.12% | 202.6k · 1,500 µs · 0.05% | 198.8k · 1,558 µs · 0.07% |
| 4 KiB · 40k/s | 27.2k · 2,078 µs · 1.30% | 27.7k · 2,035 µs · 1.12% | 28.2k · 2,002 µs · 1.00% |
| 4 KiB · 40k/s dual | 28.0k · 1,994 µs · 0.99% | 28.1k · 1,992 µs · 0.95% | 28.1k · 2,001 µs · 1.00% |


## What stands out

- At 200k/s the three engines delivered about 193–194k timely GETs/s.
  Warm's p99 was 32% lower than Redis's, although Redis missed fewer
  deadlines among sends. The slowest 1% matters to that distinction.
- At 300k/s on one port, Redis delivered more timely answers in four of
  six pairs against warm. Warm had lower p99 in five of six.
- At 700k/s, warm ranged from 225k to 271k timely GETs/s and Redis from
  245k to 264k. The difference in medians was under 0.1%. The client
  gated more than half the arrivals, so the test leaves peak server
  capacity unresolved.
- With bursts at 200k/s, locking the entire file beat warm on timely
  throughput in five of six runs (median paired gain 6.5%). Warm still
  had the lowest median p99.
- With both generator ports at 300k/s, the generator skipped about
  29–32% of demand due to dispatch lag. At 4 KiB with two ports, server
  transmit counters reached about 975 Mbit/s for all three engines.
  The server's single gigabit link limits that comparison.

## Reading the numbers

A timely GET is a complete, correct answer observed less than 2 ms
after its scheduled arrival. Answer p99 includes late replies. A request
that never gets an answer has no latency sample. Deadline misses count
both late and unanswered GETs as a percentage of actual sends. Client
gating and late dispatch both prevent a send and are percentages of
scheduled demand. A higher timely share of sends can coexist with fewer
timely replies per second.

The supplied rates specify independent application demand. Each worker
skips arrivals over 50 µs late and checks its per-connection send window,
backoff and remaining budget. These controls apply to both protocols.
All writes in the measured workload carried one GET. A workload and seed
determine the same arrival times, client assignments, keys and deadlines.
The subset sent depends on the replies that each client receives.

Each cell shows separate medians across six runs. A paired comparison
first compares two engines on the same seed. Consequently the median
paired change in [summary.csv](summary.csv) can differ from the ratio
of the displayed medians. The presentation uses observed differences on
two small machines. It does not establish engine capacity or a universal
ranking.

## What we ran

- The server was a Ryzen 9 5900HX. uring-kv had a receiver on CPU 0, one
  query worker on CPU 2 and writers on CPUs 4, 6 and 8. The server mean
  admission target was 700 µs. Redis 8.0.5 used the same five physical
  cores with its main thread on CPU 2 and four I/O workers on the rest.
  Each Redis instance was empty at launch, fully loaded before timing
  and configured without snapshots or AOF.
- The Celeron J4125 ran three Rust generator workers on CPUs 1–3. The
  primary NIC handled interrupts on CPU 0. The secondary NIC used CPU 3.
  All 128 TCP connections persisted through warmup and measurement. With
  two generator ports each carried 64 connections. The server had one
  link. All negotiated 1 Gbit/s full duplex.
- Each fresh server saw one second of warmup and one second of measured
  traffic. Seeds 60600–60605 covered the six permutations of engine
  order in every case. `combined` alternated between half and 2.5 times
  the target with mean background and surge durations of 15 and 5 ms.
- All lookups used existing eight-byte numeric keys with deterministic
  values. Each reader used the same eight-run file for a given size.
  All three engines held the same key count and bytes. Bigmini's hard
  memory-lock limit was 8 MiB. To fit it we used **49,152 keys for
  128-byte values** and **1,792 for 4 KiB**. Earlier tests used 65,536
  keys, so comparisons to their absolute rates have a dataset-size
  confound.
- Warm locked the indexes, built page fences, read each new candidate
  via `io_uring` and reused mapped records. Fully locked used
  `--table-policy mlock`, pinned all pages and searched the mapping.
  Locked bytes for warm and fully locked were respectively 819,200 and
  7,901,184 on the small values, 32,768 and 7,409,664 on the large ones.
  We checked the lock coverage and all lookup and file-read counters.
- The [Redis adapter](resp.patch) changes the protocol in a temporary copy
  of the current Rust client. It tracks outstanding IDs in order per
  stream, including timed-out IDs, and verifies each value. Setup and
  authentication finished before measurement. Each GET was 26 bytes
  for uring-kv and 27 for Redis. Hit replies were 141 and 136 bytes for
  128-byte values, or 4,109 and 4,105 bytes for 4 KiB, before TCP framing.

The CSV fields starting with `run_` cover both phases. Service CPU and
interface rates come from the middle 800 ms of the measured phase,
approximately. Interface counters include other traffic and omit some
link overhead. `first_cpu_pct` is the receiver or Redis main thread,
`second_cpu_pct` is the query worker or the first Redis I/O worker.
Service CPU includes polling. `wire_p99_us` begins at the first write.

## Reproduce

Use a trusted test LAN. Redis authentication and the benchmark data
travel over ordinary TCP. The driver starts a temporary Redis instance
bound to the server address and loopback with a new random GET-only
credential per trial. The separate loader checks the process ID before
writing. No existing Redis database is used.

Follow the [two-host setup](../../README.md#generate-traffic-on-a-second-machine)
and adjust CPU and device names for the hosts. Build the comparison
clients from the repository root. The script uses Cargo's offline cache
and the existing Redis package under `target/redis-bin/extracted/usr`.
Alternatively pass `--redis /absolute/path/to/redis-server` for a compatible
Redis 8.0.5 executable with its runtime libraries.

```sh
lab=experiments/two-host-redis
bash "$lab/build.sh"
python3 -B "$lab/compare.py" --generator client-host --server-ip 192.0.2.10 \
  --interface eth0 --devices enp3s0,enp2s0 --seeds 6 \
  --out target/two-host-redis/repeat
python3 -B "$lab/results.py" target/two-host-redis/repeat target/two-host-redis/report
```

Choose a new output directory or use `--resume` with the same binaries
and settings. The raw compressed JSON stays under `target/`. The last
command verifies the matched runs and writes two CSVs and a standalone
HTML report. The client overlay never enters the server build.
