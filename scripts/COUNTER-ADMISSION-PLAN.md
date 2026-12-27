# Testing a 100 ms admission clock

## Hypothesis

We can get most of the on-time throughput improvement from sharing clocks
across queued GETs by removing per-GET server clocks entirely, even with the
original FIFO. This changes the service contract. The server regulates an
estimated mean for admitted work. Only the client tests individual deadlines.

## Primary comparison

Use the [server batching protocol](SERVER-BATCH-PLAN.md), a fresh release
build, one CPU for each server including its helper, four other physical
cores for the generators, eight persistent streams and hot 4 KiB values.
Keep the 5% misses, 128 global and 16 per-stream GET ceilings, existing
adaptive 16/16/16 client and buffered io_uring + direct writev path. Hold
the start schedule and keys fixed within repetitions. Use six server
positions in balanced order over six repetitions. Run one second of warmup
and ten measured seconds at both 300k and 450k scheduled GET/s with a 2 ms
client deadline.

| Variant | FIFO and reads | Timing |
| --- | --- | --- |
| off | Individual | Receive anchor, per-GET checks, fixed limit |
| clock | Group FIFO, individual SQ pushes | Shared checks, fixed limit |
| full | Group FIFO and SQ pushes | Shared checks, fixed limit |
| admission | Individual | One 100 ms sample, no reactor timestamps |
| admission-full | Group FIFO and SQ pushes | Same sampler |
| redis | Stock pipelined Redis | Identical client scoring |

Use the existing mean targets of 700 µs at 2 ms and 175 µs at 500 µs,
starting at 32 GETs. Compare the new FIFO against off, clock and full
within each seed. At 450k, compute the share of the gain over off as
`(admission − off) / (clock − off)` for positive denominators.
Report whether this reaches 80% and whether grouping still adds value.
At 300k look for sustained delivery and the cost of ramping up. The
primary metric counts verified hits and misses completed before the client
deadline per scheduled second. Include every scheduled start in the
success fraction. Break out client skips, expired unsent work, late replies,
rejections and transmitted requests without a reply. Report worst one-second
p99 among timely completions separately from success.

## Checks and secondary comparisons

- Before interpreting speed, verify the reactor and helper separately
  with a per-thread system call trace and a positive control. Do not use
  traced timings for performance. Replay every decision from the measured
  elapsed interval, occupancies, departures and pressure signal.
- Repeat at 100k and 300k with the 500 µs deadline. Use the established
  adaptive 8-live / 4-waiting / 4-per-write client under heavy short-budget
  load. Keep client settings identical across each comparison.
- Step from 20k to 450k for one second and back. Examine the first 100 ms,
  the remaining ramp, and the return to 20k. Include a high initial limit
  to distinguish slow growth from steady-state capacity.
- If the target rarely binds, vary it under load to exercise contraction.
  Track the cap, estimates and observed client outcomes. A pair of
  instantaneous occupancy samples can miss short-lived work, especially at
  light load. Do not interpret this as exact queue time or a tail bound.
- Check a separate CPU for the sampler and use further fresh-seed
  confirmation if conclusions depend on startup, placement or offered load.
  Keep exploratory results separate from the primary comparison.

## Follow-up on available capacity

The first two primary repetitions put the 100 ms modes close to the
450k offered ceiling. Use a separate 600k schedule with new seeds, the
same 2 ms deadline and the same 10 measured seconds. Include admission
with a grouped FIFO but individual SQ pushes. This isolates the benefit
of grouping the queue once server deadline timestamps are gone. Retain
the original FIFO, shared-clock and Redis controls.

## Reproduce

Use an ordinary user on a Linux host that permits loopback sockets and
io_uring. The release feature set matches the earlier server comparison.
Only the prototype and isolated Redis processes run here. For a local
Redis binary outside the usual paths, pass `--redis-server /path/to/redis-server`.
Choose five separate physical cores with `--cpus` if needed. The placement
test also needs a spare physical core, CPU 6 by default. Run suites
sequentially. Seeds within each block are the base plus 1 through 6.

```sh
cargo build --locked --release --features lmdb
dest=target/counter-repro
mkdir -p "$dest"
python3 scripts/admission_trace.py --out "$dest/clock-check.json"
python3 scripts/server_batch.py --suite admission-smoke --seed 5000 --out "$dest/smoke"

run_counter_suite() {
    python3 scripts/server_batch.py --suite "admission-$1" --seed "$2" --repeats 6 --out "$dest/$1" &&
    python3 scripts/server_batch_report.py "$dest/$1"
}
run_counter_suite main 5100
run_counter_suite placement 6100
run_counter_suite burst 6200
run_counter_suite tight 6300
run_counter_suite targets 6400
run_counter_suite headroom 6500
run_counter_suite light 6600
```

`admission_trace.py` uses `strace` on its own child processes. It first
checks that the receive-clock control's reads are visible on the host.
It expects no reactor calls in admission mode and exactly one helper
call per tick plus initialization. Skip the trace on a vDSO clock that
hides calls and mark the syscall count unverified there.

Use the following commands to replay the archived trials without a
database process. Replaying verifies the client control decisions,
server counter snapshots, controller decisions, per-stream and per-bin
counts, FIFO and I/O accounting, and the generated tables.

```sh
python3 scripts/server_batch_report.py --check results/counter-admission/*/
python3 -m unittest discover -s scripts -q
```
