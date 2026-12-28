# Read-only GETs with io_uring

A Linux server reads immutable values from a file over persistent TCP
connections. `serve` uses three threads. One accepts connections and
decides admission, one looks up keys and submits file reads through
`io_uring`, and one writes all replies. The network threads use
`epoll` and share each socket. Idle threads sleep.

One admission policy limits GETs across the entire pipeline. The
receiver estimates mean server time when the last outstanding GET
retires or after 10,000 retirements, whichever comes first.

Each client enforces its own deadline. A slow GET may finish on the server
after the client stops waiting. Only a complete, verified hit or confirmed
miss received on time counts toward useful throughput.

When the server refuses a GET, it sends a 13-byte **NAK** (`Rejected`)
with its ID. NAKs have their own capacity and skip lookup and file I/O.
The benchmark client reduces its send window on that
connection, then gradually increases it as timely answers arrive.
Requests already in flight keep their slots. Refused GETs are never
retried automatically.

[How a GET works](DESIGN.md) · [Reactor and slow-client tests](docs/network.md) ·
[Window pacing results](DESIGN.md#window-pacing-experiment) ·
[NAK experiment](DESIGN.md#nak-experiment) ·
[Step through two GETs](docs/get-lifecycle.html) ·
[File and wire formats](SPEC.md)

## Run it

Use stable Rust and Python 3 on Linux with permission to use `io_uring`
and loopback TCP. From the repository root, as an ordinary user, run

```sh
python3 examples/retire.py
```

The [example](examples/retire.py) builds the release binary, checks five
lookups across two batches on one connection, then uses the Rust client
for a three-second load test. It uses temporary snapshots and loopback
ports and stops the servers when done. If `io_uring_setup` fails with
`Operation not permitted`, use a Linux session that allows the syscall.

The lookup check allows 100 ms per batch. The benchmark targets
**20k → 450k → 20k GETs/s** in total across eight connections, with
4 KiB values. A generator waits for space in the send window before
creating GETs. Each GET has **2 ms from the first write to the complete
reply**. The example shows the target, actual sends, timely answers,
refusals, timeouts and the fraction of generator time blocked by the
windows. Its answer p99 includes late hits and misses.

To see how a tighter server target changes the limit, run
`python3 examples/retire.py --target-us 125`. The client still allows 2 ms.

## Run the commands separately

Build a fixture in a new directory and start the server.

```sh
cargo build --locked --release
target/release/uring-kv build target/example
target/release/uring-kv serve target/example
```

In another terminal, try a hit, a miss and the verified load test.

```sh
target/release/uring-kv get 23
target/release/uring-kv get 4096
target/release/uring-kv bench --rates 20000,450000,20000
```

Each `get` opens one connection. The benchmark reuses eight connections
across all phases. By default the server listens on `127.0.0.1:7070`
until stopped. Use `--clients 10` for the three commands above, or
`--clients 8` for just the benchmark, to print final counters and exit
after those connections drain.

`--max-connections` limits simultaneous streams (default 4,096, maximum
65,536). This is independent of the GET limit. If the process runs out
of descriptors, the server waits for a connection to close before
accepting another. Check `ulimit -n` on both ends before a large test.

The default server starts at 32 GETs, allows up to 128 globally and 16
per connection, and targets 700 µs of **estimated mean time from admission
to retirement**. Tune these with `--initial-limit`, `--max-outstanding`,
`--per-connection` and `--target-us`. Rejection replies are automatic.
Remove `--reject-overload` from older launch commands.

### Measure backpressure

`bench` uses a fixed duration and an aggregate rate ceiling. New
requests have **no client send queue**. A full window pauses generation
while the worker processes replies. When capacity returns, it resumes
at the current time. It never replays a backlog of scheduled starts.

For a 32-connection test, start `serve` with `--clients 32`. In another
terminal, run the following with the desired shared window.

```sh
target/release/uring-kv bench --connections 32 --rates 700000 \
  --phase-ms 6000 --max-live-total 64
```

The default shared window is 64, enough for four full writes. Use
`--max-live-total 256` for the previous default. Each stream allows 16
unexpired GETs and each write can start up to 16. Use `--max-live`
and `--batch-size` to change those limits. To exercise NAKs, restart
the server with `--per-connection 4`. The generator sizes writes from
demand per worker, the initial TCP send MSS and the available windows.
Use `--batch-size 1` to model single requests on independent streams.

Compare `send_rate` with `load`, the requested GETs/s across all
connections. Then compare `goodput` with `send_rate`. A high success
rate can coexist with much lower throughput than requested. The
`phase` rows report `window_wait_pct` separately. `answer_p99_us`
includes all verified answers. `p99_us` covers only timely answers.
Both measure network round trips, including server work and client
receive scheduling. `nak_p50_us` and `nak_p99_us` measure the time to
receive a refusal and include late NAKs.
[Measurement details](DESIGN.md#what-the-client-measures)

### Try slow clients

With a release build, run either of the following from the repo root.
Each run starts a private server, makes a temporary fixture and checks
the replies before shutting down.

```sh
python3 scripts/slow_streams.py --connections 4096
python3 scripts/slow_streams.py --connections 4096 --busy 8
```

Each slow stream sends one 26-byte request in four pieces and reads
the response in stages. The second run keeps eight of the streams busy
with the benchmark. The output separates slow responses, fast timely
GETs/s, fast answer p99 and server process CPU use as a percentage of
one core. This unpinned run can show more than 100% across threads.
A stalled reader can hold an admitted GET and its buffer until output
resumes or the connection closes. [Measurements and limits](docs/network.md)

## Read your own values

For application data, use unsigned 64-bit keys and byte values. Keep
the snapshot unchanged while serving and use a trusted network.

```sh
python3 - <<'PY'
from examples.retire import write_snapshot
write_snapshot("target/menu", {7: b"coffee", 42: b"tea", 53: b""})
PY
target/release/uring-kv serve target/menu --clients 1
```

In a second terminal, reuse one connection for both calls.

```sh
python3 - <<'PY'
from examples.retire import Connection
with Connection() as db:
    print(db.get_many([7, 99, 7]))
    print(db.get_many([42, 53]))
PY
```

The first batch returns coffee, a miss and coffee again. The second
returns tea and an empty hit. This synchronous example sends at most
16 GETs at once and matches replies by ID. A `Reply("rejected")`
reduces `db.window`. Later calls split into smaller writes as needed.
Each call shares a 2 ms budget after connection setup, including all
groups in the call. A timeout fails the batch and closes
the stream. The outcome is unknown. Use a fresh connection for later
work. Reserve `get` and `bench` for fixtures generated by `build` because
they check the generated byte pattern.

For larger records, see [buffer sizing](DESIGN.md#bounded-resources).

## Verify the checkout

```sh
cargo test --locked
python3 -m unittest discover -s scripts
cargo test --locked --release -- --include-ignored --test-threads=1
```

The last command includes real TCP and `io_uring` tests.

## Earlier experiments

The earlier generator at `95c56fc` scheduled starts independently of
send capacity. Its deadlines included local waiting. Remove `--backlog`
and `--batch-wait-us` from old commands.
Replace `offered` with `target` for demand and use `sent` for actual
requests. Queue, skip and pre-send delay fields have been retired.

The server uses retirement-based admission by default. Remove
`--preset retire` and the old mode switches from launch commands.
The [previous revision](https://github.com/moore/io_uring-eb/tree/347f409c7a410910c3ae7f5a06e9567b7a3e0dba8432bc265004299b473a213d)
preserves the comparison servers, other admission policies, experiment
scripts and historical data.
