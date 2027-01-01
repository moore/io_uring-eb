# Two-host GETs with 128-byte values

A 1 Gbit/s switch left room for **256,240 timely GETs/s** at the highest
Poisson rate tested. The server transmitted about **371 Mbit/s** there.
The 300k/s setting is a useful lower-latency reference. It delivered
200,040 timely GETs/s with a 586 µs p99, compared with 1,834 µs at 700k/s.

[Per-trial results](trials.csv) · [Two-host driver](../../scripts/remote_bench.py) · [Traffic model](../../docs/demand.md)

## Every reply carries a value

All requested keys exist. Each reply has 128 value bytes and a 13-byte
protocol header, or 141 bytes before TCP. Refused GETs get no reply.
Across warmup and measurement the client verified 11,513,541 hits and
zero misses in 45 trials. In every trial, server reply bytes matched
141 times the verified count. Unanswered GETs matched server refusals.

Each column is the median of five runs. Target is the configured mean.
Sent counts GETs actually dispatched. Timely counts answers verified
within 2 ms of the scheduled arrival. The p99 includes late replies.
Unanswered GETs have no latency sample. The deadline column counts late
and unanswered GETs as a percentage of sent GETs.

| Demand | Target/s | Sent/s | Timely/s | p99 µs | Missed deadline | Server TX Mbit/s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Poisson | 40,000 | 37,232 | 37,151 | 416 | 0.06% | 62 |
| Poisson | 100,000 | 91,835 | 91,778 | 337 | 0.12% | 151 |
| Poisson | 150,000 | 127,388 | 127,305 | 373 | 0.07% | 210 |
| Poisson | 200,000 | 155,563 | 155,506 | 431 | 0.14% | 258 |
| Poisson | 300,000 | 200,549 | 200,040 | 586 | 0.20% | 326 |
| Poisson | 500,000 | 227,312 | 226,412 | 1,677 | 0.40% | 359 |
| Poisson | 700,000 | 257,192 | 256,240 | 1,834 | 0.37% | 371 |
| Combined | 100,000 | 81,804 | 81,719 | 647 | 0.10% | 133 |
| Combined | 200,000 | 133,253 | 132,336 | 1,681 | 0.81% | 207 |

Combined traffic alternates between a Poisson background at half the
target rate and surges at 2.5 times the target. Mean durations are
15 ms and 5 ms respectively. At 200k/s, bursts raised p99 almost
fourfold even as fewer GETs reached the server.

## Where the load went

The client skips an arrival when dispatch is more than 50 µs late.
Gating includes the send window, pacing, local budget checks and socket
backpressure. Both percentages below use scheduled arrivals as their
denominator. Neither category reaches the server.

| Poisson target/s | Generator late | Client gated | Client cores | Receiver CPU | Query CPU | Busiest writer CPU |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 100,000 | 6.7% | 1.0% | 3.90 | 59% | 38% | 25% |
| 200,000 | 19.4% | 3.0% | 3.91 | 74% | 60% | 35% |
| 300,000 | 30.5% | 1.5% | 3.82 | 78% | 69% | 41% |
| 500,000 | 33.2% | 21.9% | 3.68 | 78% | 62% | 40% |
| 700,000 | 29.5% | 33.8% | 3.79 | 74% | 54% | 35% |

At 700k/s, timely throughput ranged from 232,884 to 276,782/s.
The four generator threads sent very different numbers of GETs. For
example, in seed 60103 the least active sent 4,398 and the most active
sent 159,844 across both phases. The receiver was the busiest server
thread, but the small generator could not sustain the requested load.
Check generator scheduling and the distribution of network processing
across CPUs before using this setup to decide whether to add a receiver.
These trials establish neither peak server capacity nor the cause of
the client imbalance.

## Control with one scheduled miss in 20

The following runs used the same arrival schedules as the first three
seeds of each corresponding all-hit test. A miss gets only the 13-byte
header. Timely counts both hits and confirmed misses here. The realized
mix can vary because the client skips arrivals.

| Demand | Target/s | Sent/s | Timely/s | p99 µs | Missed deadline | Server TX Mbit/s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Poisson | 100,000 | 91,702 | 91,580 | 443 | 0.12% | 148 |
| Poisson | 200,000 | 157,525 | 157,239 | 436 | 0.18% | 256 |
| Combined | 100,000 | 80,398 | 80,185 | 521 | 0.26% | 134 |
| Combined | 200,000 | 132,234 | 131,935 | 1,586 | 0.23% | 210 |

## Setup and reproduction

- Both hosts ran the same release binary built at `3200883` over
  1 Gbit/s full-duplex Ethernet with a 1,500-byte MTU.
- The Ryzen 9 5900HX server pinned its receiver to CPU 0, query worker
  to CPU 2 and three writers to CPUs 4, 6 and 8. The warm eight-table
  LSM had 65,536 records, locked indexes, page fences and the hybrid
  record reader. The mean server admission target was 700 µs.
- The Celeron J4125 ran four generator threads with 128 persistent
  TCP connections. The client measured latency on its own clock.
- Each trial started a fresh server, warmed up for one second and
  measured for one second. Rate order reversed with each successive
  seed, starting at 60100. The two highest rates ran in a separate sweep.
- The driver sampled server CPU time and interface counters for roughly
  the middle 800 ms of measurement. Server CPU includes polling.
  Interface TX and RX include any other traffic and omit some Ethernet
  overhead. They give approximate link utilization. At 700k/s, timely
  values alone accounted for 262 Mbit/s over the full measured second.
- In the CSV, `run_*`, `verified_both_phases` and `client_cores`
  cover the full run. `p99_us` starts at scheduled arrival and
  `wire_p99_us` starts at the first write. The detailed JSON includes
  per-generator counts and server counters.

Follow the [two-host setup](../../README.md#generate-traffic-on-a-second-machine)
and build the release binary. From the repository root set `GENERATOR`
to the SSH destination, `SERVER_IP` to the server's wired IPv4 address
and `IFACE` to its network device. Adjust the CPU IDs to fit the server.

```sh
out=$(mktemp -d target/remote-128.XXXXXXXX)
remote_trial() {
  python3 -B scripts/remote_bench.py --generator "$GENERATOR" \
    --server-ip "$SERVER_IP" --interface "$IFACE" \
    --receiver-cpu 0 --query-cpus 2 --writer-cpus 4,6,8 \
    --bytes 128 --connections 128 --generators 4 --ms 1000 "$@"
}

remote_trial --miss-every 0 --demand poisson --repeats 5 \
  --rates 40000 100000 150000 200000 300000 --out "$out/steady"
remote_trial --miss-every 0 --demand combined --repeats 5 \
  --rates 100000 200000 --out "$out/combined"
remote_trial --miss-every 20 --demand poisson --repeats 3 \
  --rates 100000 200000 --out "$out/control-steady"
remote_trial --miss-every 20 --demand combined --repeats 3 \
  --rates 100000 200000 --out "$out/control-combined"
remote_trial --miss-every 0 --demand poisson --repeats 5 \
  --rates 500000 700000 --out "$out/high"
```
