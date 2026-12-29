# Read-only GETs with io_uring

A Linux server reads immutable values from a file over persistent TCP
connections. One thread accepts connections and decides admission,
one looks up keys and submits `io_uring` file reads, and the server
selects a set of writers at startup. Each connection has one writer
for its whole lifetime. Writers submit ready sockets together through
`io_uring`. A lone socket gets a direct vectored write.

`epoll` tells the receiver when to accept or read and tells a writer
when a blocked socket can make progress. The query worker can wait
on its file ring and its wakeup descriptor together in `epoll`.
Before sleeping, workers can briefly check for more work. No lock is
held across those checks.

One admission policy limits GETs across the entire pipeline. The
receiver estimates mean server time when the last outstanding GET
retires or after 10,000 retirements, whichever comes first. Set
`--retire-every N` to change the count. A full drain always ends the
measurement.

Each client enforces its own deadline. A slow GET may finish on the server
after the client stops waiting. Only a complete, verified hit or confirmed
miss received on time counts toward useful throughput.

**The server silently drops GETs it cannot admit.** A refusal adds no
query work or reply traffic. A missing reply leaves the outcome unknown.
Only a verified miss tells the caller that a key is absent.

Each benchmark connection represents one independent virtual client.
It releases a slot on a complete reply or expiry. A timeout removes
a quarter of the window, rounded up, once per group already in flight.
At one slot it doubles the nominal interval between sends. The client checks
the remaining pause plus expected round-trip time against its budget
before sending. A low average round-trip time lets the client speed
up again. There are no automatic retries.

[How a GET works](DESIGN.md) · [Automatic tuning results](docs/tuning-results.md) ·
[Reactor and slow-client tests](docs/network.md) ·
[Silent refusal benchmarks](docs/network.md#silent-refusals) ·
[Earlier window pacing results](DESIGN.md#window-pacing-experiment) ·
[Silent refusals and sender backoff](DESIGN.md#refusing-a-get) ·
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
4 KiB values. Each virtual client has **2 ms including congestion
pacing and the complete reply**. The example shows local rejections,
actual sends, timely answers, late answers and timeouts. Answer p99
includes late hits and misses.

To see how a tighter server target changes the limit, run
`python3 examples/retire.py --target-us 125`. The client still allows 2 ms.
To sample more frequently under load, use
`python3 examples/retire.py --retire-every 1000`. Both options apply
only to the server in the load test.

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

The server estimates its starting limit and tests whether extra slots
increase throughput under pressure. A busy connection can borrow
spare slots while other streams are idle. Set `--target-us` to change
the target of 700 µs of **estimated mean time from admission
to retirement**. Refusals are counted in the server's
final summary under `rejected_full` and `expired_on_arrival`.

Use `--outbound` to cap the payload pool in bytes (default 64 MiB).
It must fit two frames as large as the largest value plus 13 bytes each.
The pool grows on demand and reuses buffers. This budget excludes the
index, channels, socket memory and other process overhead.

Remove `--initial-limit`, `--max-outstanding`, `--per-connection`,
`--buffers`, `--depth`, `--writers` and `--write-batch` from old commands.
The [tuning study](docs/autotuning.md)
describes the startup probe and the fixed settings available for tests.

### Socket writers

The listen message reports the cost estimate in `tuning.writer_hint`
and the actual count in `tuning.writers`. The server compares local
TCP and lookup costs, then limits writers by available cores and
connections. Writers share the admission and buffer limits. Each
sizes its send groups from the number of ready sockets and never
waits for a batch to fill.

The final JSON contains aggregate `stats` and a `writers` array.
`output_calls` counts socket send operations and `grouped_calls` counts
those carrying multiple replies for one client. `ring_sends` counts the
operations submitted through `ring_groups` groups. `ring_enters` counts
submission and completion waits, including retries. `max_send_batch` is
the largest number of sockets served together. `max_frames_per_write`
is the largest number of replies combined on one socket.

### Measure backpressure

To model 4,000 separate callers, start the server with `--clients 4000`.
In another terminal, run the following command against the same fixture.

```sh
target/release/uring-kv bench --connections 4000 --generators 4 \
  --rates 100000,700000,100000 --phase-ms 3000
```

Each client owns its rate allowance, send window, latency estimate and
TCP connection. The four generator threads share the work of servicing
these sockets. At the peak each client gets 175 GETs/s. Check that
`largest_write_gets` is 1 and `grouped_gets` is 0. Loopback simulates
independent demand on one host. It cannot reproduce 4,000 physical
machines or their network paths. See the
[earlier recovery measurements](docs/network.md#recovery-after-a-burst).

A client with enough of its own demand can send several GETs in one
write. `--batch-size` and `--max-live` both default to 16. Use
`--batch-size 1` to force single GETs at any load. Only specify
`--max-live-total` for a coordinated experiment with a shared ceiling.
The previous default was 64. For example, use `--clients 32` on the
server and this command to exercise that ceiling.

```sh
target/release/uring-kv bench --connections 32 --rates 700000 \
  --phase-ms 6000 --max-live-total 64
```

Compare `goodput` with `send_rate` and the requested `load`.
`local_rejected` counts GETs that the generator predicted would miss
the deadline. These use no wire ID and contribute nothing to `sent`.
`rtt_rejected` is the subset that could afford the pause alone.
`timeouts` combines `late` and `unanswered`. An unanswered GET may
have been refused or may still be in flight when the client stops.
`answer_p99_us` includes pacing and all verified answers, even late
ones. `wire_answer_p99_us` measures the same answers from the first
write through the complete reply.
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
any response in stages. The second run keeps eight streams busy with the
benchmark. The output reports slow hits, unanswered GETs, fast timely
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
16 GETs at once and matches replies by ID. Each call shares a 2 ms
budget after connection setup. A single missing answer causes the
batch to time out and closes the stream. Use a fresh connection for later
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

The earlier protocol at `3eab77c` used a 13-byte negative acknowledgment
(NAK) for each refusal. Current clients accept only hits and misses.
Upgrade servers first. Consumers of benchmark JSON should use
`sent = hits + misses + timeouts`. The old `rejected` field and NAK
counters are gone. Server refusal counts and local generator rejections
are separate measurements.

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
