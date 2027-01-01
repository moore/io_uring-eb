# Does a second generator port help?

**For 128-byte values, use one port and three generator workers.** At
300k scheduled GETs/s, the original port delivered 224.7k timely replies/s.
Splitting the same connections over both ports with the same workers
delivered 198.8k/s. The split delivered fewer timely answers in all 12
matched comparisons with three workers across the three rates.

**For 4 KiB values the current server link is close to full.** A faster
switch could let the server send more data to the two generator ports.
We measured this baseline with a 1 Gbit/s switch. The server's Intel
I225-V advertises 2.5 Gbit/s. Both Realtek generator ports advertise
up to 1 Gbit/s each. If the server negotiates 2.5 Gbit/s, the two client
ports together have a nominal 2 Gbit/s ceiling in each direction.
That still requires traffic on both ports. The new switch has not been tested.

[128-byte trials](trials.csv) · [4 KiB trials](large.csv) · [Repeat the comparison](compare.sh)

## Did the traffic actually split?

Both generator addresses are on one subnet. Linux initially selected
the original device for both source addresses. The Rust generator now
supports `--bind-devices`. It uses `SO_BINDTODEVICE` on each TCP socket
before connecting. The OS selects the device's source address. The
connections stay on that device until the run ends. Each worker stripes
its own streams over the selected devices. The default remains normal
routing. No system routes or interrupt settings were changed.

The server saw distinct source addresses and neighbor entries. All dual
runs used 64 connections per port. Across the 36 dual 128-byte runs,
the original port received 48.6–51.6% of the bytes. Both the send
counts and the transmit counters also split within two percentage
points of 50%. The original port's interrupts stayed on CPU 0 and the
second port's on CPU 3.

| Layout | Generator devices | Workers | Allowed worker CPUs |
| --- | --- | ---: | --- |
| one3 | Original only | 3 | 1–3 |
| second3 | Second only | 3 | 0–2 |
| split2 | Both | 2 | 1, 2 |
| split3 | Both | 3 | 1–3 |
| split4 | Both | 4 | All four |

## 128-byte values

| Target/s | Layout | Timely/s | p99 µs | Deadline missed | Generator late | Client gated | Server TX Mbit/s |
| ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 200k | one3 | 193.1k | 442 | 0.12% | 2.7% | 0.3% | 319 |
| 200k | second3 | 194.5k | 453 | 0.02% | 2.4% | 0.0% | 321 |
| 200k | split2 | 172.8k | 842 | 0.09% | 12.8% | 0.1% | 287 |
| 200k | split3 | 160.2k | 1,099 | 0.29% | 16.6% | 1.7% | 267 |
| 200k | split4 | 161.4k | 652 | 0.11% | 17.9% | 1.1% | 271 |
| 300k | one3 | 224.7k | 1,482 | 0.34% | 2.9% | 22.0% | 356 |
| 300k | second3 | 216.6k | 1,662 | 0.44% | 2.9% | 24.6% | 351 |
| 300k | split2 | 185.4k | 1,191 | 0.06% | 35.4% | 2.3% | 308 |
| 300k | split3 | 198.8k | 1,239 | 0.19% | 26.8% | 6.7% | 332 |
| 300k | split4 | 195.5k | 1,062 | 0.22% | 27.9% | 7.4% | 322 |
| 700k | one3 | 231.0k | 1,732 | 0.34% | 8.7% | 57.9% | 367 |
| 700k | second3 | 238.6k | 1,778 | 0.41% | 7.6% | 57.9% | 372 |
| 700k | split2 | 185.8k | 1,271 | 0.14% | 72.6% | 0.8% | 308 |
| 700k | split3 | 214.0k | 1,538 | 0.23% | 66.3% | 3.0% | 356 |
| 700k | split4 | 225.9k | 1,447 | 0.31% | 59.4% | 8.7% | 372 |

At 300k/s, splitting the traffic with three workers reduced CPU 0's
software-interrupt time from 87% to 48%. On CPU 3 it rose from 1% to
52%. CPU 0 was then 46% idle while CPU 3 was in the worker mask. Across
both phases, the least active worker sent 41% as many GETs as the busiest
worker, down from 93%. The share of scheduled arrivals skipped because
the generator was late rose from 2.9% to 26.8%.

With two workers, both interrupt cores had room but the remaining cores
could not dispatch enough GETs. With four workers, two cores shared their
time with network processing. The lower p99 in some dual-port tests came
with much less demand reaching the server. This experiment shows a
generator-side constraint. It does not locate the remaining round-trip
delay or establish the server's peak throughput.

## 4 KiB values

| Target/s | Layout | Timely/s | p99 µs | Deadline missed | Generator late | Client gated | Server TX Mbit/s |
| ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 40k | one3 | 27.9k | 2,012 | 1.04% | 0.1% | 29.5% | 971 |
| 40k | split3 | 27.6k | 2,048 | 1.16% | 0.4% | 29.7% | 967 |

At 40k GETs/s, the values alone would require 1.31 Gbit/s if every GET
completed. Generator lateness was under 0.5% in both layouts. Server
interface TX averaged roughly 970 Mbit/s in the sampled intervals.
Repeat this case after checking negotiated speeds on the new switch.

## Measurement and reproduction

We held the server executable at `3200883` and used the same updated
Rust generator for every configuration. The [two-host baseline](../two-host-128/README.md)
describes the warm eight-table LSM, one receiver, one query worker and
three writers. All requests were hits, on 128 persistent connections
with a 2 ms deadline. The 68 reported trials verified 22,286,109 replies
including warmup. Requests, reply bytes, unanswered GETs and server
refusals reconciled in every trial.

Each column is the median of four one-second measurements following
one second of warmup. We verified matching Poisson schedules and
per-stream demand across layouts. We rotated the first four layouts
over seeds 60510–60513, reversing rate order on alternating seeds.
The second port alone ran afterward as a separate control. The 4 KiB
comparison alternated one and two ports over seeds 60520–60523.

- Timely counts full replies received before the scheduled deadline.
  The p99 includes late replies. Missed deadlines include unanswered
  and late requests as a share of sends.
- Generator late and client gated use all scheduled arrivals as the
  denominator. The generator skips dispatches more than 50 µs late.
  Gating includes full windows, backoff, blocked writes and local budget
  checks.
- Server CPU and interface rates cover approximately the middle 800 ms
  of measurement. Interface counters can include unrelated traffic and
  omit some link overhead.
- The CSV's `run_*`, `primary_*`, CPU softirq and idle percentages and
  `verified_both_phases` cover both phases. Host CPU shares use Linux
  `/proc/stat` ticks and include background activity. Device 0 is the
  first device specified for that run. `primary_*` always refers to the
  original port. The generator reads device and CPU counters outside
  the dispatch loop.

Follow the [two-host setup](../../README.md#generate-traffic-on-a-second-machine).
Use the correct interface names and adjust CPU masks to match the hosts.
Set `SERVER` to a saved baseline executable to keep the server fixed.
Otherwise the script uses the current release for both ends.

```sh
cargo build --release --locked --bin uring-kv
export GENERATOR=client-host SERVER_IP=192.0.2.10 IFACE=eth0
export PRIMARY=enp3s0 SECONDARY=enp2s0
sh experiments/two-port/compare.sh
```
