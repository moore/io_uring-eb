# Matched Redis comparison

How many scheduled GETs does each server answer correctly before the
original deadline? Compare the current adaptive client on both servers
and separate throughput at 200k/s from throughput under excess demand.

## Design

Use the existing [batching harness](batching.py) and
[adaptive client](ADAPTIVE-CLIENT-PLAN.md). Start a fresh server on the
same single logical CPU per trial. Use eight persistent loopback TCP
connections and four generator threads on four other physical cores.
Each client runs independently at a fixed arrival rate, with identical
starts, keys, deadlines and verification for the same seed. Adaptive
decisions use observed events, so the transmitted subsets may differ.

The fixture contains 4,096 4 KiB values. Every twentieth scheduled key is
absent. The prototype uses a warm 16 MiB data file. The Redis loader
copies the same binary keys and values into a fresh private instance
using its private control socket. It disables snapshots and append-only
logging and sets one I/O thread. The client sends pipelined single-key
GETs using RESP2 for Redis and the native protocol for io_uring. Neither
client uses a multi-key command.

Both native modes use buffered io_uring reads, grouped direct writes,
one arrival timestamp per receive and a limit of 16 per connection.
**Fixed** holds a global cap of 128. **Feedback** starts at 32, with
128 as its ceiling and a nominal 4 ms control period. It targets 700 µs
of mean queued plus active time for the 2 ms deadline, or 175 µs for
the 500 µs deadline. The sampler shares the server CPU. The adaptive
client starts at eight live GETs, then allows up to 16 live, 16 queued
and 16 per write per connection. The aggregate cap of 256 cannot bind
before the per-stream caps. The same 20 ms client update period and
collection rules apply on Redis.

Run each case six times in all six orders of Redis, fixed and feedback.
Rotate the first order by case. Use seed base plus repetition number.
Each repetition has a fresh server per mode. Run one server at a time.

- **sweep** measures three 500 ms phases after 500 ms of warmup for
  each steady rate. Include 100k/s with a 500 µs deadline. Separately,
  step from 20k to 300k and back to 20k, one second at each rate.
  Recovery uses the final pre-burst 500 ms as baseline. Confirm at
  the end of two consecutive 100 ms intervals reaching 95% of baseline
  throughput with p99 at or below twice its baseline or 250 µs,
  whichever is greater.
- **sustained** measures 30 seconds at 200k/s after a one-second warmup.
  The primary comparison is the median of per-run on-time rates.
- **saturation** measures ten seconds at 300k/s after a one-second
  warmup, to give Redis room above the 200k/s offered rate.
- **deadline** repeats 100k/s with the 500 µs budget on fresh seeds
  after seeing two weak fixed-admission trials in the sweep. Measure
  ten one-second phases after a one-second warmup. Check how often
  each server meets the earlier 95k/s short-deadline goal.
- **refill** repeats the short 150k, 200k and 300k tests with the
  earlier eight-live, eight-waiting client and no collection timer.
  Use the sweep seeds to preserve the input sequence. This control
  runs in a separate block, so differences across client policies
  may also include changes in host conditions.
- **pin4** is a follow-up prompted by a sustained slowdown in one
  fixed-admission trial at 500 µs. All four generators reduced their
  live limits to one and stayed there. Repeat the deadline suite on
  the same seeds with `--full-refill`, eight live GETs per connection
  and four GETs per write. This holds the usual limits for this rate
  throughout the run with the same FIFO, 250 µs collection budget and
  flush rules. Compare seconds reaching 95k/s, worst second and median
  on-time rate. The static client starts grouped, omits the adaptive
  trace and runs in a separate block. A successful run cannot rule out
  a rare stall or identify what initiated the original slowdown.

## Reproduce

Use a normal Linux account that allows io_uring and TCP loopback,
Python 3.10 or newer and util-linux. Supply a stock Redis server via
the existing [local fixture setup](../COMPARISON.md#reproduce),
`--redis-server` or PATH. Select five available physical cores with
`--cpus` if the defaults of 4, 8, 10, 12 and 14 do not fit the host.
Start with a fresh output directory. An interrupted suite can resume
with the same arguments and `--resume` after verifying its saved prefix.

```sh
cargo build --locked --release --features lmdb
python3 scripts/redis_match.py --suite smoke --repeats 1 --out target/redis-check
for pair in sweep:2801 sustained:2901 saturation:3001 deadline:3101 refill:2801 pin4:3101
do
  key=${pair%:*}
  python3 scripts/redis_match.py --suite "$key" --seed "${pair#*:}" \
    --out "target/redis-results/$key"
done
python3 scripts/redis_match_report.py target/redis-results/*/
python3 scripts/redis_match_view.py target/redis-results
```

The release feature selection preserves the earlier binary for comparison.
Only Redis and the prototype run. A default `cargo build --locked --release`
also supports every case here. Use the same build throughout a comparison.
The reporting steps use Python's standard library and the saved data alone.
