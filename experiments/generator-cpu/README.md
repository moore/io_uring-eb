# Giving the Rust generator time to dispatch arrivals

Use **three workers on CPUs 1–3** for the Celeron J4125 on this link.
At 200k Poisson arrivals/s, that placement alone raised timely throughput
from 159.1k to 181.3k GETs/s. The updated generator reached **192.6k/s**
on those CPUs. Together the changes improved throughput by 21% with
nearly unchanged p99. The share of arrivals lost to dispatch lag fell
from 19.14% to 2.46%.

At 300k/s the same change gained 21% but raised p99 from 597 µs to
1,728 µs as more work reached the server. At 700k/s the median number
of timely replies was essentially unchanged. The updated generator
skipped fewer arrivals for lateness, but the client rejected more at
its normal gates. The higher target provides no evidence of a higher
server ceiling. Measured server TX was about 381 Mbit/s there.

Placement matters. Leaving all four cores available to four workers
with the new code **reduced** the median timely rate by 15% at 700k/s
versus the original four-worker setup. The sample is small and the
four-worker results varied substantially. The best setting on this host
should be remeasured on machines with other NICs and CPUs.

[All 64 trials](trials.csv) · [CPU measurements](cpu.csv) · [Repeat the comparison](compare.sh)

## Matched trials

`old` and `new` identify the original and updated Rust clients.
`4` means four workers with default placement. `3` means three workers
restricted to CPUs 1–3 using `--generators 3 --generator-cpus 1-3`.
The OS chooses placement within the mask. In a separate three-seed
pilot with the original client at 200k/s, three workers without the CPU
mask delivered only 142.4k timely GETs/s. Simply removing a worker did
not reproduce the benefit.

Each column is a separate median over four seeds. Generator late and
client gated are fractions of **all scheduled opportunities**. Gating
includes window limits, backoff, blocked writes and local budget checks.
Answer p99 covers scheduled arrival to verified reply, including late
answers. Missed deadline includes late and unanswered GETs as a fraction
of **sent GETs**. Each row is a one-second measurement after warmup.

| Demand target/s | Client | Sent/s | Timely/s | Generator late | Client gated | Answer p99 µs | Missed deadline |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Poisson 200k | old4 | 159.4k | 159.1k | 19.14% | 0.65% | 454 | 0.13% |
| Poisson 200k | new4 | 154.5k | 154.1k | 16.73% | 4.60% | 793 | 0.23% |
| Poisson 200k | old3 | 181.7k | 181.3k | 8.67% | 0.41% | 437 | 0.19% |
| Poisson 200k | new3 | 193.0k | 192.6k | 2.46% | 1.02% | 453 | 0.19% |
| Poisson 300k | old4 | 191.6k | 191.1k | 30.73% | 5.28% | 597 | 0.31% |
| Poisson 300k | new4 | 209.7k | 209.3k | 24.20% | 5.98% | 988 | 0.20% |
| Poisson 300k | old3 | 218.5k | 218.0k | 13.10% | 14.50% | 1,579 | 0.24% |
| Poisson 300k | new3 | 232.0k | 231.1k | 2.77% | 20.12% | 1,728 | 0.39% |
| Poisson 700k | old4 | 254.1k | 253.3k | 31.53% | 32.15% | 1,816 | 0.32% |
| Poisson 700k | new4 | 217.5k | 216.2k | 30.69% | 38.08% | 1,822 | 0.50% |
| Poisson 700k | old3 | 224.9k | 224.1k | 36.73% | 31.08% | 1,826 | 0.39% |
| Poisson 700k | new3 | 253.1k | 252.0k | 4.67% | 58.78% | 1,814 | 0.41% |
| Combined 200k | old4 | 122.8k | 122.0k | 24.71% | 11.36% | 1,489 | 0.51% |
| Combined 200k | new4 | 125.0k | 124.5k | 17.92% | 17.26% | 1,608 | 0.40% |
| Combined 200k | old3 | 128.8k | 128.4k | 25.41% | 7.75% | 1,639 | 0.32% |
| Combined 200k | new3 | 133.7k | 133.4k | 6.69% | 24.51% | 1,689 | 0.27% |

The client verified 21,513,398 hit replies across both phases. Server
reply bytes were exactly 141 per verified hit. Server refusals matched
unanswered GETs in each trial. With the updated three-worker client at
200k/s, the least active worker sent 96.5% as many GETs as the busiest
worker, compared with 40.0% in the original four-worker setup.

## What runs on the client

The Rust [benchmark client](../../src/client.rs) builds the trace before
opening sockets. It schedules each arrival, manages each stream's own
window, sends the GET, reads the reply and verifies its ID and every byte.
The [Python driver](../../scripts/remote_bench.py) launches processes,
samples the server and collects counters. It never handles benchmark GETs.

The updated Rust client reuses request storage and parses whole replies
in the receive buffer. Split frames keep their per-stream buffers. All
independently scheduled arrivals have the same budget, so a worker can
expire them in order with one cursor over its attempt log. Paced clients
still use the heap. The uncapped path counts reservations with one atomic
add while preserving the shared peak measurement.

A worker can now decide a second already-due opportunity before checking
for the next reply. Each decision gets a fresh clock and its own deadline
and window checks. Stale arrivals are skipped in their original time bins.
There is no extra delay before polling, no change to the 50 µs discard
threshold, and no cross-client batching. All verified runs had one GET
per write. The changes are evaluated together.

## Why try a second interface?

The generator's wired NIC exposed one RX queue and one TX queue. Its
interrupts went to CPU 0. In a separate diagnostic, the updated client
ran on CPUs 1–3. We sampled Linux `/proc/stat` and `/proc/softirqs`
before the start barrier and after drain, outside the dispatch loop.
Each entry is a median of three runs, seeds 60200–60202, covering warmup
and measurement together. [Per-run CPU measurements](cpu.csv)

| Poisson target/s | CPU 0 busy | CPU 0 softirq | CPUs 1–3 user | CPUs 1–3 system |
| ---: | ---: | ---: | ---: | ---: |
| 100,000 | 50% | 46% | 29% | 70% |
| 200,000 | 73% | 67% | 21% | 78% |
| 300,000 | 91% | 87% | 23% | 75% |
| 700,000 | 92% | 87% | 25% | 74% |

Softirq time is part of busy time and includes all software interrupts.
System time on the other three cores includes polling and socket calls.
These are host counters, so other processes can contribute. The samples
suggest pressure on the CPU servicing the NIC. They cannot establish
which kernel functions cost the most. Busy polling also makes the
benchmark's aggregate CPU time a poor measure of useful work.

A second port on the generator could spread receive processing across
cores even with a single gigabit server port. That experiment needs
separate interrupt placement, deliberate connection routing, and a check
of packet and interrupt counters on both devices. Both generator ports
would still share the same four CPUs. Measure against this single-port
control before attributing any improvement to the hardware.

## Reproduction

We kept the server and snapshot builder at `3200883`. The original
client used that same release. The test uses the [two-host fixture](../two-host-128/README.md)
with 128 connections, 128-byte values, all hits and a 2 ms client deadline.
The server ran on a Ryzen 9 5900HX with one receiver, one query worker
and three writers on distinct physical cores. The Celeron J4125 generator
has four cores. A 1 Gbit/s switch connects the hosts.

The 64 comparison runs use four new arrival seeds, 60300–60303.
Each configuration ran once per seed and workload. The order rotates
across seeds. The Poisson rates run in alternating order, followed by
combined demand at 200k/s. The same schedule ID, offered counts and
per-stream assignments were verified across all four configurations.
Each trial runs for one second of warmup and one second of measurement.
The CSV's `run_*`, `verified_both_phases` and `client_cores` cover both.
`run_min_max_send_pct` is the least active worker's send count as a
percentage of the busiest worker's count. Linux interface rates and
server CPU cover approximately the middle 800 ms of measurement.

Build a release binary at each revision and keep the original executable
separately. Follow the [two-host setup](../../README.md#generate-traffic-on-a-second-machine).
From the project root, set the environment variables for your hosts and
run the [comparison script](compare.sh). Adjust CPU lists for your hardware.

```sh
export ORIGINAL=/path/to/original/uring-kv
export GENERATOR=client-host SERVER_IP=192.0.2.10 IFACE=eth0
cargo build --release --locked --bin uring-kv
sh experiments/generator-cpu/compare.sh
```
