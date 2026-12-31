# uring-kv

`uring-kv` is an experimental read-only key-value server for Linux,
written in Rust. It serves GETs over persistent TCP connections using
`epoll` for readiness and `io_uring` for file reads and batched socket
sends. The experiment asks **how much work should the server accept
to maximize the number of correct answers that arrive on time?**

A 26-byte request can produce a 4,109-byte reply for a 4 KiB value.
The input queue can be empty while slow readers still hold up megabytes
of output. The server therefore counts each GET through the last byte
of the socket write and adjusts how many GETs it admits based on how
quickly they finish. A load generator measures what reaches each client
before its deadline.

The server reads one immutable snapshot. A directory uses a resident
hash index for 64-bit keys. A single **static LSM file** holds sorted
tables of binary keys up to 256 bytes. By default the query thread
searches those tables in Rust. The optional [`ebpf` Cargo feature](docs/lsm.md#choose-the-lsm-reader)
runs the same search inside `io_uring`. Both builds use the same snapshot,
TCP protocol, admission policy and response writers.
Use a trusted network. There are no online updates, replication,
authentication or TLS.

[Quick start](#try-it-locally) · [Request path](#follow-one-get) ·
[Run a benchmark](#measure-backpressure) · [Results](docs/tuning-results.md) ·
[Static LSM baseline](docs/lsm.md) · [Test the eBPF search](experiments/uring-bpf/README.md) ·
[Benchmark Rust and eBPF search](experiments/uring-bpf/perf/search/README.md) ·
[Compare Rust, eBPF and Redis over TCP](experiments/uring-bpf/perf/server/README.md) ·
[Use your own data](#serve-your-own-values)

## Try it locally

Use Linux with a recent stable Rust toolchain (Cargo and Rust 2024),
Python 3 and permission to use `io_uring` and loopback TCP. Run from
the repository root as an ordinary user.

```sh
python3 examples/retire.py
```

The [example](examples/retire.py) builds a release binary and runs two
checks on temporary snapshots and private loopback ports.

1. It sends five GETs over one connection. The first batch asks for keys
   `[7, 99, 7]` and gets coffee, a miss and coffee. The second asks for
   `[42, 53]` and gets tea and an empty value. An empty value is a hit.
2. It runs eight independent clients for three one-second phases. The
   aggregate rate ceiling goes from 20,000 to 450,000 GETs/s and back
   to 20,000. Compare **sent**, **timely** and **answer p99** in the
   middle row, then look at how the server's admission limit changed.

The first check allows 100 ms per batch. The load test gives each GET
2 ms. Try `python3 examples/retire.py --target-us 125` to lower the
server's mean target from 700 to 125 µs with the same client deadline.

If `io_uring_setup` returns `Operation not permitted`, check whether
your kernel or sandbox allows an ordinary process to create a ring.
The server needs a working file ring even on loopback.

## Follow one GET

The server accepts either a directory or a file. Keep the snapshot
unchanged while serving it. Both formats use the Linux page cache.

* **Directory** — At startup the server loads `index.bin` into a hash map
  of offsets and lengths. Values stay in `records.bin`.
* **LSM file** — Startup validates the table chain, ordering and record
  boundaries. The server searches newest to oldest, comparing eight-byte
  key prefixes in 4 KiB index pages. A prefix match triggers a full key
  check. A matching tombstone stops the search and returns a miss.
  By default the Rust reader saves one record boundary per index page
  and one bit per row to track which records it has already populated.

```text
TCP → receiver → admitted GETs → query worker → replies → writers → TCP
         ↑                            ↕                     │
         │                     io_uring or mmap             │
         └─────────── completion or cancellation ───────────┘
```

1. **Receive.** One [receiver](src/server/receive.rs) uses `epoll` and
   nonblocking reads. A connection can carry many GETs. Each has a
   request ID, a remaining budget in microseconds and a length-prefixed
   key. A partial frame waits on that connection without taking a slot.
2. **Admit.** For each complete GET, the receiver checks for a positive
   budget, available global and per-connection slots, and blocked
   output. Each accepted GET gets its own entry in a bounded FIFO,
   even if several arrived in one read.
3. **Look up.** One [query worker](src/server/worker.rs) checks the
   index. For an LSM, each page or candidate read determines the next
   step. The default worker handles these completions in userspace.
   The eBPF build drives up to 16 admitted searches in a kernel call.
   A miss or an empty hit needs only a 13-byte reply.
   For a nonempty hit the Rust LSM reader normally copies the value from
   a read-only mapping into a reusable response buffer. The hash and eBPF
   paths read it into that buffer through [the file ring](src/transfer.rs).
   The worker can process other lookups during a read or population.
   A later miss can finish before an earlier hit.
4. **Send.** Each connection belongs to one [writer](src/server/send.rs)
   for its lifetime. A writer can combine ready replies on one socket
   with a vectored write and submit sends for several ready sockets
   together through `io_uring`. It sends directly for a lone socket.
   It never waits to fill a batch. A blocked socket waits for
   `EPOLLOUT` while other streams continue.
5. **Retire.** When the local socket accepts the whole frame, or the
   GET is canceled, the writer sends an internal receipt. The receiver
   releases the slot when it processes that receipt. The client may
   still be waiting for bytes. It matches complete replies by ID.

The threads exchange work through bounded channels. Each can briefly
poll for more work before sleeping in `epoll_wait`. An `eventfd` wakes
a sleeping consumer when another thread has work for it.

Open the [two-GET walkthrough](docs/get-lifecycle.html) locally in a
browser to step through the hash example. The page embeds its data.
[Trace the same GETs through four tables](docs/lsm.md#two-gets-through-the-file-ring)
to see which file reads depend on earlier completions.

## What happens under load?

**The server silently refuses work it cannot admit.** It consumes the
request and continues parsing the stream. This saves the file lookup
and a socket send when output is already expensive. Only a miss reply
establishes that a key is absent. A timeout means the outcome is
unknown. An admitted GET can still finish late.

### Server admission

The [admission controller](src/admission.rs) targets **700 µs of mean
time from admission to retirement**. It samples the outstanding count
at each retirement. It reads the clock when work starts and again at
a full drain or after 10,000 retirements, whichever comes first. This
spreads the cost of a clock read across many GETs under sustained load.

```text
estimated mean residence time = mean sampled depth × busy time / retirements
```

The controller can shrink the limit when this estimate is high or try
more slots under pressure. The estimate excludes time waiting in TCP
before admission and ends without confirming remote delivery. The
server never rechecks the deadline of a running GET.

### Client backoff

Each benchmark connection has its own send window. A full window stops
GET creation. In the independent demand modes the generator counts each
opportunity missed during that time. Unsent requests never form a backlog. The client skips
a submission if its expected pacing delay plus round trip would exhaust
the **2 ms deadline**. A reply or timeout frees a slot once. Timeouts
shrink the window, then slow the send rate at one slot. Timely replies
allow recovery. There are no automatic retries.

## Run the server and client separately

In one terminal, create a fresh test snapshot and start the server.
The default fixture has keys 0 through 4,095 and 4 KiB per value.

```sh
cargo build --locked --release
work=$(mktemp -d target/demo.XXXXXXXX)
target/release/uring-kv build "$work/fixture"
target/release/uring-kv serve "$work/fixture" --clients 10
```

Wait for the JSON line with `listen` and `tuning`. In a second terminal
at the repository root, run the following commands.

```sh
target/release/uring-kv get 23
target/release/uring-kv get 4096
target/release/uring-kv bench --rates 20000,450000,20000
```

Expect `Hit key=23 bytes=4096`, `Miss key=4096 bytes=0`, then benchmark
JSON lines. Each `get` opens one connection. The benchmark reuses eight
across all phases. With `--clients 10` the server prints final counters
and exits after all ten connections close and their work drains. Omit
`--clients` to keep serving. All commands default to `127.0.0.1:7070`.
Use the same `--addr` on both ends to change the address. If you change
`--records` or `--bytes` at build time, pass the same values to `bench`.

### Compare the same keys in sorted tables

After the first server exits, use the same first terminal and run

```sh
target/release/uring-kv lsm-build "$work/menu.lsm" --tables 4
target/release/uring-kv serve "$work/menu.lsm" --clients 10
```

Repeat the two `get` commands and the `bench` command in the second
terminal. They verify the same values. The new file distributes key
`k` to table `k % 4`, starting with table zero. In the final server
report, compare `index_pages` and `file_enters`. Nonempty values count as
`mapped_values` when copied from a mapping or `file_reads` when read via
the ring. The [LSM experiment](docs/lsm.md) compares one, two, four and
eight tables with the hash index.

The Rust server can also retain page boundary keys, lock just the first
index page of each table, lock the whole index or try an unlocked cache.
For example, after the last server exits, try one of these with the same
file and clients.

```sh
target/release/uring-kv serve "$work/menu.lsm" --clients 10 --lsm-fences
target/release/uring-kv serve "$work/menu.lsm" --clients 10 --lsm-index locked
```

The first option narrows a search to at most one index page per table.
The second requires enough locked memory for the index. The default
index uses buffered reads. See [index options](docs/lsm.md#rust-index-options)
for memory requirements and [TCP and storage results](experiments/index-residency/README.md)
for how much these choices changed latency and throughput.

The Rust LSM reader defaults to **`--lsm-records reuse`** with any index.
On the first prefix match it submits one `MADV_POPULATE_READ` through
`io_uring` for the entire candidate, including the key and value. After
a successful completion, later lookups of that row check the key directly
in the mapping. See `record_populates` and `record_reuses` in the report.

Linux can reclaim the unlocked record pages. A later access can then
block the query worker, even if the index is locked. To use separate
buffered reads for the full key and matching value, run

```sh
target/release/uring-kv serve "$work/menu.lsm" --clients 10 --lsm-records read
```

Use `--lsm-records populate` to request population on every matching
prefix. Both mapped modes fall back to buffered reads if population
fails. See the [record modes](docs/lsm.md#rust-record-options)
and [matched measurements](experiments/demand/compare/records/README.md).

On the earlier paced workload with a warm 65,536-key snapshot, eight
tables and 128 TCP connections, `--lsm-index locked --lsm-fences --lsm-records read`
delivered 354k replies/s within 2 ms with 820 µs answer p99. Redis
delivered 271k/s with 1,739 µs p99 on the same host. At 20k/s Redis
had lower p99 (160 vs 403 µs). The
[offline comparison](experiments/index-residency/results/index.html)
separates those native runs from cold storage tests inside KVM.

Choose the LSM engine when compiling the server. The ordinary build
needs no BPF tools. For the experimental build, first prepare the
[Linux headers, libbpf and toolchain](docs/lsm.md#choose-the-lsm-reader).

```sh
cargo build --locked --release
cargo build --locked --release --features ebpf --target-dir target/ebpf
```

These commands leave two executables, `target/release/uring-kv` and
`target/ebpf/release/uring-kv`. The same `serve` command works with either.
The startup JSON reports `lookup` as `rust`, `ebpf` or `hash`. Loading the
kernel program requires a compatible kernel and BPF permissions. The
[full comparison](experiments/uring-bpf/perf/server/README.md) runs both
binaries and Redis inside KVM without loading a program on the host.

In the [six-second measurements](experiments/uring-bpf/perf/server/README.md#six-second-measurements)
at 128 connections with one table, Rust returned 200k timely GETs/s,
eBPF 230k and Redis 430k. Answer p99 was 647, 751 and 808 µs respectively,
including late replies. This was a warm-cache, 4 KiB loopback test on one
machine. [Controlling CPU contention](experiments/uring-bpf/perf/server/README.md#does-the-limiting-stage-change-with-writer-count)
identified the query worker as the main eBPF throughput limit with three
writers. With 4,000 connections and only one writer, sending became the
limit. The [offline comparison](experiments/uring-bpf/perf/server/results/index.html)
includes every connection count and all recorded rates.

### Server settings

Startup probes estimate local TCP and lookup costs. By default the server chooses
one to eight writers based on those costs, available cores and connection
limits. Check `tuning.writers` in the startup line. The server also sizes
the rings and adapts read concurrency, send groups and polling as it runs.

| `serve` option | Default | What it controls |
| --- | ---: | --- |
| `--target-us` | 700 | Target for estimated mean server residence time in µs. |
| `--retire-every` | 10,000 | Retirements between measurements while busy. A full drain always ends the interval. |
| `--max-connections` | 4,096 | Simultaneous streams, including those draining work. Maximum 65,536. |
| `--outbound` | 67,108,864 | Bytes for pooled replies. Allow at least `2 × (largest value in bytes + 13)`. |
| `--cpu-map` | Unpinned | Ordered Linux CPU IDs for the receiver, query worker and writers. |

The pool grows on demand. Budget separately for the hash index or
LSM search buffers, queues, socket memory and page cache. A stalled reader can hold a buffer and
a slot until the write progresses or the connection closes.

### Pin server threads

Linux normally schedules the threads within the inherited CPU set.
For a repeatable layout, check `lscpu -e=CPU,CORE,SOCKET,NODE` and
`grep Cpus_allowed_list /proc/self/status`. For example, on our test
host the following logical CPUs belong to five different physical cores.

```sh
target/release/uring-kv serve "$work/fixture" --cpu-map 0,2,4,6,8
```

This puts the receiver on CPU 0, the query worker on 2 and three
writers on 4, 6 and 8 in that order. Stop this server before the next
example. You can repeat IDs to share a CPU. Prefix the list with
`auto:` to let calibration choose how many writer slots to use.
The startup line reports the actual assignments in `tuning.cpu_map`.

The [benchmark runner](docs/autotuning.md#cpu-placement) pins threads
by default when it has enough cores. It also accepts explicit layouts.
Pinning controls where the threads run. NUMA memory policy is separate.

We also tested putting each query worker and its writer on the two
hardware threads of one physical core. That layout raised answer p99
in all 240 matched comparisons against two pairs on separate cores.
We retired the prototype and kept the [SMT study](experiments/pairs/README.md)
and [offline charts](experiments/pairs/report.html).

## Measure backpressure

After the ten-connection example, check `ulimit -n` in both terminals.
Each process needs room for 4,000 sockets plus other descriptors.
Start the server again in the first terminal using the same snapshot.

```sh
target/release/uring-kv serve "$work/fixture" --clients 4000
```

In the second terminal, run the following load test.

```sh
target/release/uring-kv bench --connections 4000 --generators 4 \
  --rates 100000,700000,100000 --phase-ms 3000
```

Four threads drive 4,000 independent TCP connections. At the peak each
client can offer 175 GETs/s, so each write carries one GET. At higher
per-client rates, a client can group its own GETs. Clients never share
a write or borrow one another's demand. `--batch-size` and `--max-live`
both default to 16 per client. Only `--max-live-total` adds a shared
limit. By default, one in 20 requests asks for a missing key.

### Generate independent demand

The default `--demand paced` treats `--rates` as a ceiling and pauses
generation when a window fills. To count what the application would
have asked for during a slowdown, choose an independent schedule.
Here `--rates` sets the long-run mean across all connections.

| `--demand` | Traffic at a mean of 100,000 GETs/s with default settings |
| --- | --- |
| `poisson` | Independent arrivals at a constant mean rate of 100,000/s. |
| `bursty` | Alternates between silence and a Poisson rate of 400,000/s. |
| `combined` | A Poisson background of 50,000/s rises to 250,000/s during surges. |

Preview an entire run without a server. Each sample covers 1 ms.

```sh
target/release/uring-kv bench --demand combined --rates 100000 \
  --connections 128 --generators 6 --phase-ms 2000 --sample-ms 1 \
  --arrival-seed 60100 --demand-only > demand.jsonl
```

Omit `--demand-only` to replay the same schedule against a running
server with room for 128 connections. Compare `schedule_id` between
runs. Each eligible arrival sends one GET. A blocked client skips that
opportunity permanently. Check `generator_late` before interpreting
the server results, then compare `timely_offered_pct` with
`timely_sent_pct`. A large gap means that many opportunities never
reached the server. See the [traffic model](docs/demand.md), the
[native loopback measurements](experiments/demand/README.md) and the
[matched KVM comparison of mmap, eBPF and Redis](experiments/demand/compare/README.md).

### Read a benchmark result

Each `phase` row summarizes one requested rate. Paced latency starts at
submission and includes congestion pacing. `window_wait_pct` measures
time blocked in that mode. Independent demand measures latency from
the scheduled arrival and reports each reason a GET was never sent.

| Field | What it counts or measures |
| --- | --- |
| `load` / `send_rate` | Configured rate and actual GETs sent per second. |
| `local_rejected` | Submissions the generator predicted would miss the budget. These never get a wire ID. |
| `goodput` | Verified hits and confirmed misses received on time per second. |
| `p99_us` | Submission or scheduled arrival to complete reply for timely answers only. |
| `answer_p50_us`, `answer_p99_us`, `answer_p999_us` | Median, p99 and p99.9 for all verified answers, including late replies. |
| `wire_answer_p99_us` | First write to complete reply for those same answers. |
| `timeouts` | Late replies plus GETs still unanswered after the final drain. |

A GET without a reply has no answer latency. Report `timeouts / sent`
alongside p99. To investigate timeouts, compare the client's total
`unanswered` count across all phases with the server's final refusal
count (`stats.rejected_full + stats.expired_on_arrival`). They can
differ if a connection closes with work still in flight.

For example, in [eight loopback runs](experiments/p99-0662300/README.md)
with 4,000 connections and five server cores, the median was 306,282
timely GETs/s. The median of the eight reply p99s was **70 µs**, yet
two exceeded 2 ms and **1.36%** of all sent GETs missed their deadline.
The [full study](docs/tuning-results.md) used six generator threads and
1.2 s measurement phases for that case. The example above uses four
generator threads, three-second phases and the caller's CPU affinity.

## Serve your own values

### Binary keys and tombstones

Write one JSON object per line. Keys and values are hex strings.
An empty string stores a zero-byte value. JSON `null` deletes the key
from view. List the newest table first.

```sh
work=$(mktemp -d target/runs.XXXXXXXX)
printf '%s\n' '{"key":"00ff","value":"6162"}' '{"key":"01","value":"cc"}' > "$work/old"
printf '%s\n' '{"key":"01","value":null}' '{"key":"02","value":""}' > "$work/new"
target/release/uring-kv lsm-build "$work/db.lsm" --run "$work/new" --run "$work/old"
target/release/uring-kv serve "$work/db.lsm" --clients 3
```

Once the server is listening, run in a second terminal

```sh
target/release/uring-kv get --key-hex 00ff
target/release/uring-kv get --key-hex 01
target/release/uring-kv get --key-hex 02
```

Expect a hit with `value_hex=6162`, a miss and a hit with `bytes=0`.
Use `--key-hex` for custom values even if the key is eight bytes.
The positional numeric `get` and `bench` verify generated payloads.

### Numeric keys in a directory

Use unsigned 64-bit keys and byte strings up to 16 MiB. For arbitrary
data, try the [Python client](examples/retire.py) with the release
binary from above.

```sh
python3 - <<'PY'
from pathlib import Path
from tempfile import TemporaryDirectory
from examples.retire import Connection, server, write_snapshot

with TemporaryDirectory() as tmp:
    snapshot = Path(tmp) / "menu"
    write_snapshot(snapshot, {7: b"coffee", 42: b"tea", 53: b""})
    with server("target/release/uring-kv", snapshot, clients=1) as (addr, stats):
        host, port = addr.split(":")
        with Connection(host, int(port)) as db:
            for reply in db.get_many([7, 99, 53], deadline_us=100_000):
                print(reply.status, reply.value)
PY
```

Expect `hit b'coffee'`, `miss None` and `hit b''`. The helper matches
replies by ID and returns them in input order. It accepts up to 16 keys
per call with one shared deadline. A timeout closes the stream and
fails the batch. To keep a snapshot, call `write_snapshot` with a fresh
directory path and pass it to `uring-kv serve`.

## Verify the checkout

```sh
cargo test --locked
python3 -m unittest discover -s scripts
cargo test --locked --release -- --include-ignored --test-threads=1
```

The last command includes real TCP and `io_uring` tests. To exercise
fragmented requests and slow readers alongside eight busy clients,
run this separate test with the release binary.

```sh
python3 scripts/slow_streams.py --connections 4096 --busy 8 --independent
```

## Further reading

* [How a GET moves through the server](DESIGN.md) covers bounded
  channels, wakeups, the admission estimate and client backoff.
* [Snapshot and TCP specification](SPEC.md) defines every field and
  the handling of partial frames, late replies and disconnects.
* [Automatic tuning](docs/autotuning.md) explains how to reproduce
  comparisons and interpret per-thread counters. The [individual
  trials](docs/tuning-trials.md) explain the decisions behind the defaults.
* [Network experiments](docs/network.md) cover slow clients, reactor
  choices and the tradeoff between explicit and silent refusals.
* [LSM read path decisions](docs/storage-research.md) connect the TCP
  measurements, page-cache experiments and remaining questions.

<details>
<summary>Updating commands from earlier experiments</summary>

* Remove `--preset retire`, `--initial-limit`, `--max-outstanding`,
  `--per-connection`, `--buffers`, `--depth`, `--writers` and
  `--write-batch` from normal server launches. The
  [tuning guide](docs/autotuning.md#repeating-an-isolated-measurement)
  covers fixed settings for laboratory comparisons.
* Upgrade the server first when migrating from explicit negative
  acknowledgments. Clients accept only hits and misses. Use
  `sent = hits + misses + timeouts` in benchmark reports.
* Remove `--backlog` and `--batch-wait-us` from older benchmark commands.
  Use `target` for demand and `sent` for actual requests. The
  [historical checkout](https://github.com/moore/io_uring-eb/tree/347f409c7a410910c3ae7f5a06e9567b7a3e0dba8432bc265004299b473a213d)
  preserves the earlier comparison servers and scripts.

</details>

[GNU Affero General Public License v3](LICENSE)
