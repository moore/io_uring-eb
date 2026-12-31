# Testing automatic server decisions

Read the [integrated results](tuning-results.md) and
[individual experiments](tuning-trials.md) for the measurements
behind these choices.

A successful GET is a verified hit or miss at the caller before its deadline.
The server only observes local delivery and the return of each receipt. A
small server residence estimate does not guarantee a timely answer. Always
check client goodput, accepted p99 (including pacing and late answers),
late and unanswered fractions and CPU together. A stream that cannot send
has its own rate allowance. Keep client code, deadline, generator layout
and offered demand fixed within a pair.

## Reproduce a comparison

On Linux with regular-user io_uring and TCP access, build a release and
keep the executable you will use as the fixed client. For the initial
study it was the release from `74e4656`. Run from the repository root.

```sh
cargo build --release --locked
mkdir -p target/tuning/bin
cp target/release/uring-kv target/tuning/bin/reference
python3 scripts/tune.py --client target/tuning/bin/reference \
  --out target/tuning/noise --cases bulk fan busy light --warm \
  --variant a=target/tuning/bin/reference --variant b=target/tuning/bin/reference
python3 scripts/tune_report.py target/tuning/noise a
```

First measure the same executable twice under different labels. Then
change one server choice at a time and use a **new output directory**.
Each variant is a name, an equals sign and a path to a server executable.
Append comma-separated numeric options such as `,retire-every=1000`.
Every comparison uses one client executable. Each trial starts a new
server, uses separate persistent loopback connections, sends the same
workload and reconciles server credits with the verified client responses.
The script resumes completed observations only if configuration and
both binary hashes still match. When the server reports `writer_hint`,
the runner recomputes it from the recorded costs. It checks the
resulting writer count against the core and connection limits or
the requested experimental override.

The default is eight matched repetitions. Shuffle a block and reverse its
order in the following block. Rotate physical server cores per seed.
Give clients their own cores, using siblings for extra generators as
needed. The `smt`, `neighbors` and `shared` cases place clients on
siblings of server CPUs, even on a larger host. On smaller machines
use `--server-cores N` to change the affinity budget for every variant.
Leave a core for generators or use `--share-cpus` to put them on
server cores, preferring siblings. Sharing can move the bottleneck to
the generator. Each trial records both CPU lists. When cores permit,
the runner normally pins service roles to separate cores. With
`--no-server-pinning`, Linux schedules all service threads within
the same server mask. A standalone server defaults to free placement.
To test placement itself, use two labels for the same binary and
options, and add `--unpin-variant NAME` for just the unpinned label.
Use an [explicit map](#cpu-placement) to assign roles to shared CPUs.

To isolate interference with a local generator on an eight-core host,
use `--cases apart smt --server-cores 4 --no-server-pinning`. Both
cases run 1,024 clients against four server cores. In `apart`, the
four generators have separate physical cores. In `smt` each runs
on a sibling of a server CPU. Check the recorded CPU groups when
comparing against a host with different topology.

For a normal launch of both processes, use `--inherit-affinity`.
The client and server inherit the caller's full CPU set. The runner
skips taskset and per-thread pinning and records the allowed mask
and actual physical core count. The case supplies the traffic mix
and generator count. This measures the co-located application and
load generator, including any scheduling interference between them.

Use `--warm` for an identical warmup
phase before a single steady phase, and omit it to measure startup and
convergence. For a spike the comparison uses the middle phase, retaining
the other phases for recovery analysis.

The case table in [the runner](../scripts/tune.py) defines the load and
the reserved validation scenarios. We reserved the last five cases
after the first tests exposed sensitivity to small replies and CPU sharing.
The storage cases ask Linux to evict
only the generated disposable data file before each run. The `storage`
and `cold` files are 256 MiB each. The `disk` case repeats `storage`
with a 1 GiB file. Run these without `--warm`. Check observed disk read
bytes before interpreting results as storage-bound. `disk_bytes`
includes startup and ends 100 ms before the end of the measured phase.
`sample_read_bytes` covers only the middle interval used for CPU. No machine-wide
cache clearing or privileged CPU configuration is needed.

The runner writes compressed per-trial JSON, including 100 ms client bins,
and a compact CSV. From the short-drain check onward, `client_ready_ms`
estimates client launch, TCP setup and generator startup for multi-thread
clients. It ends when the runner identifies and places the generator
threads. Server startup ends when the server reports its listen address.
The CPU column estimates scheduled server cores from
per-thread schedstat over the middle of the measured phase, excluding
100 ms at each edge. CPU includes speculative polling. The single-stream
case approximates startup with the client launch. Server counters cover
the entire process including warmup. The report checks pairing and prints
medians of within-seed changes. A timeout change is in percentage points.

To measure noise in the same blocks as the candidate, run three
variants with the same control binary and flags under two labels,
for example `baseline`, `repeat` and `auto`. Use
`python3 scripts/tune_report.py DIRECTORY baseline --repeat repeat`.
This verifies both controls and reports the median absolute within-seed
change for the two controls in rate and p99. It also counts the seeds
where the candidate beat both controls or lost to both on timely rate.
Ties and results between the two controls count toward neither.

Keep the full distribution and rerun unstable comparisons. Compare each
candidate with the previous decision and the best fixed result that also
satisfies latency and resource limits. Treat small differences within
repeat noise as inconclusive. Check for a throughput plateau during
overload, recovery, idle CPU cost and starvation. Keep the simpler
decision when more elaborate adaptation has no reproducible benefit.

## CPU placement

Use one option for each role you want to pin. Pick Linux logical CPU
IDs within the inherited affinity. A role with no explicit CPU keeps
that affinity. Repeated IDs let threads share a CPU.

```sh
target/release/uring-kv serve snapshot.lsm --table-policy warm \
  --receiver-cpu 0 --query-cpus 2,10 --writer-cpus 4,6,8
```

| Options | Receiver | Query workers | Writers |
| --- | --- | --- | --- |
| None | Unpinned | One unpinned | Automatic, unpinned |
| `--queries 2` | Unpinned | Two unpinned | Automatic, unpinned |
| `--query-cpus 2,10` | Unpinned | 2, 10 | Automatic, unpinned |
| `--writer-cpus 4,6` | Unpinned | One unpinned | 4, 6 |
| `--receiver-cpu 0 --query-cpus 2,8 --writer-cpus 4,6` | 0 | 2, 8 | 4, 6 |
| `--receiver-cpu 0 --query-cpus 2 --writer-cpus auto:4,6,8` | 0 | 2 | Up to three, in list order |

Query and writer lists each take one to eight entries. Use
`--queries` only when omitting `--query-cpus`. An exact writer list
cannot exceed `--max-connections`. An `auto:` prefix lets calibration
choose the first N writer CPUs in the order given. The laboratory
`--writers` override must match an exact list or fit the candidate list.

Inspect `lscpu -e=CPU,CORE,SOCKET,NODE` and the current
`Cpus_allowed_list` in `/proc/self/status` before choosing IDs.
SMT siblings have distinct CPU IDs. A map can cross NUMA nodes. It
sets [thread affinity](https://man7.org/linux/man-pages/man2/sched_setaffinity.2.html)
only. It provides no exclusive reservation, memory binding, page cache
placement or IRQ routing. Keep those factors in mind in NUMA experiments.

The startup JSON reports counts in `tuning.queries` and `tuning.writers`.
The `tuning.cpu_map` field is null if no CPUs are specified. Otherwise
`receiver` and `query` give the receiver and first query CPU, or null
for unpinned roles. `queries` lists the query CPUs and is omitted when
exactly one is pinned. `writers` lists only selected writer CPUs.
Unpinned groups have empty CPU lists. `automatic_writers` indicates
automatic sizing. When all roles are pinned, the startup probe runs on
the union of the requested CPUs including all candidate writer CPUs.
Partial pinning leaves the probe on the inherited CPU set.

Older commands can still use `--cpu-map` with the receiver first, then
the number of query CPUs specified by `--queries` (default one), then
the writers. It cannot be combined with any of the three role options.

### Placement experiments

By default `scripts/tune.py` rotates placement and passes an automatic
writer list to capable servers. For older binaries it applies the same order externally.
When a case assigns fewer CPUs than service threads the runner leaves
the threads free within that set. To fix the server CPU set across
seeds, provide all three role options to the runner. This requires a
server with native map support. The runner excludes the mapped physical
cores and their siblings from generator placement unless sharing was
requested or the case specifically tests SMT. The standalone demo and
`scripts/slow_streams.py` accept the role options for their private servers,
leaving the client processes on their inherited CPUs.

For a paired placement test on our eight-core host, use the same
binary for both labels. The `linux` variant can schedule freely within
the five selected CPUs. The other variant uses the exact mapping.
Both run six generator threads on the remaining three physical cores.

```sh
cargo build --release --locked
kv=target/release/uring-kv
out=$(mktemp -d target/placement.XXXXXXXX)
python3 scripts/tune.py --client "$kv" --out "$out" \
  --cases placement busy --receiver-cpu 0 --query-cpus 2 --writer-cpus 4,6,8 \
  --unpin-variant linux \
  --warm --ms 1200 --pairs 8 --seed 73601 \
  --variant linux="$kv" --variant pinned="$kv"
python3 scripts/tune_report.py "$out" linux
```

The `placement` case offers 300,000 GETs/s across 1,024 connections.
`busy` offers 700,000 across 4,000. Each uses 4 KiB values, 5% misses
and a 2 ms client deadline. Before traffic starts the runner reads
every service thread's kernel affinity in role order. It saves those
masks as `server_affinity` in the compressed record and checks them
against the request and startup report on replay. The paired report
rejects a change in writer count in a placement comparison. To hold
that count fixed when calibration varies, use the same `tuning-lab`
binary and `,writers=3` on both labels.

### Checking CPU placement on loopback

We tested five workloads on the Ryzen 9 5900HX with the same client
executable from `74e4656`. Each row compares free scheduling within
the selected CPU set with an explicit assignment on that same set.
We checked every thread's affinity and verified that the writer count
matched in each pair. The first three rows used `--cases bulk light fan`,
`--cpu-map 0,2,4,6` and `--seed 73701` with four generator threads.
The last two used the layout and seeds in the example above.

| Clients | Offer/s | Timely GETs/s, free → pinned | Reply p99, µs | Missed deadline |
| ---: | ---: | ---: | ---: | ---: |
| 8 | 700k | 698,839 → 695,855 | 155 → 151 | 0.005% → 0.015% |
| 128 | 20k | 19,966 → 19,262 | 59 → 1,292 | 0.149% → 0.392% |
| 128 | 700k | 306,218 → 305,000 | 494 → 481 | 0.092% → 0.119% |
| 1,024 | 300k | 269,886 → 299,998 | 1,606 → 53 | 1.077% → 0.138% |
| 4,000 | 700k | 310,390 → 310,340 | 78 → 81 | 0.749% → 0.141% |

Rates and p99 are medians across eight 1.2 s measurements after
1.2 s of warmup each. The last column pools late and unanswered GETs
over all sends. Reply p99 includes late answers and excludes unanswered
GETs.

At 1,024 streams, pinning lowered p99 in seven pairs. The writers'
combined time runnable but waiting for a CPU fell from a median of
92.5 ms per second to 0.12 ms. At 128 streams and 20k/s, the same
measure rose from 1.1 to 22.7 ms per second. A fixed layout can leave
a writer waiting even when a different CPU could run it.

At 4,000 streams, pinning lowered p99 in four pairs. A single
free-placement run reached 2,498 µs at p99 and missed 6.32% of its
deadlines. Keep the per-run measurements when comparing layouts. This
single-node test cannot establish how a mapping will behave across
NUMA nodes.

## Automatic startup

`serve` makes a disposable TCP connection on IPv4 loopback, measures
small groups of sends and peer reads with the monotonic clock and closes
both ends. It uses synthetic frames up to 8 KiB, touches no record data
and consumes no service connection slots. A blocked exchange, probe
error or exhausted 250 ms calibration budget discards the hint. The
startup JSON reports the selected initial limit and the calibration
cost. Probe time is separate from the serving clock counters.

Start with a target interval's worth of work at the estimated aggregate
send rate, rounded up to a power of two and clipped to both the
global bound and one dispatch turn that fits the response pool. This leaves no initial backlog
behind the buffers before the first real observations. If the send measurement is
unavailable use the square root of the ring capacity, subject to the same
bounds. The first live observations can
correct this estimate. A local socket cannot predict a remote TCP path.

For controlled comparisons build a separate executable. The
`tuning-lab` feature enables exact overrides for retired server flags.
Do not install this binary as the service.

```sh
cargo build --release --locked --features tuning-lab --target-dir target/lab
python3 scripts/tune.py --client target/tuning/bin/reference \
  --out target/tuning/start-example --cases bulk fan tight \
  --variant auto=target/lab/release/uring-kv \
  --variant fixed=target/lab/release/uring-kv,initial-limit=32
python3 scripts/tune_report.py target/tuning/start-example fixed
```

## Repeating an isolated measurement

The normal release exposes resource, feedback and placement settings. Give
`--outbound` in bytes. The target is a mean and applies to the time
between admission and retirement. A budget of zero on a GET still
means refusal. The service never samples the clock to time an
individual stage after startup.

| Production setting | Default | Interpretation |
| --- | ---: | --- |
| `--target-us` | 700 | Target mean server residence, in µs |
| `--retire-every` | 10,000 | Sample at this many retirements or a full drain, whichever comes first |
| `--outbound` | 67,108,864 | Maximum pooled response storage |
| `--max-connections` | 4,096 | Maximum simultaneous streams, including disconnects that still own work |
| `--queries` | 1 | Query workers sharing the snapshot and admission limit, from 1 to 8 |
| `--receiver-cpu` | Unpinned | Receiver CPU ID |
| `--query-cpus` | Unpinned | One query worker per ID, mutually exclusive with `--queries` |
| `--writer-cpus` | Automatic | One writer per ID, or automatic sizing with the `auto:` prefix |

Start with the default measurement interval. A lower count gives
the controller more opportunities to react during sustained load,
but a single retirement gives a very noisy estimate. In the
[clock and feedback experiment](tuning-results.md#what-costs-so-much-at-one-retirement)
at 125 µs, measuring and adjusting on every retirement cut the
working limit to three or four credits. A full drain always triggers
a measurement even when the count interval is long.

The **experiment build only** accepts the following controls. All other
decisions remain automatic. Pin other settings as needed to isolate a
comparison. The experiment build still checks the physical bounds.

| Exact override | What stays fixed |
| --- | --- |
| `--initial-limit` | First window only. Feedback can change it. |
| `--max-outstanding` | Absolute ceiling and channel capacity, at most 4,096 GETs |
| `--fixed-limit` | Entire admission window. Measures and accounts for retirement normally. Mutually exclusive with the initial limit. |
| `--buffers` | Number of preallocated, reusable payload frames |
| `--depth` | Read ring and working depth |
| `--per-connection` | Stream allowance, still at most half the pool |
| `--writers` | Writers, from 1 to 8 |
| `--write-batch` | Maximum sockets per submission, from 1 to 64 |
| `--frames-per-write` | Maximum replies per socket send, from 1 to 32 |
| `--receive-polls`, `--query-spins`, `--writer-spins` | Post-work checks, from 0 to 65,535. Zero parks immediately. |
| `--event-burst`, `--read-bytes` | At most 64 events per receive turn and 4,096 bytes per read |
| `--accept-burst`, `--query-burst`, `--collect-burst`, `--output-burst` | Accepts, jobs, replies or sockets per turn, each from 1 to 64 |
| `--receipt-burst` | Receipts per retirement turn, from 1 to 512 |

An exact batch limit still processes partial groups immediately. A
producer never waits for a full group. To measure old service behavior,
use the release at the baseline commit. Reapplying its old limits to
the new server would still use the new feedback code and accounting.

## Learning useful concurrency

The per-worker job, per-writer reply and shared receipt queues each reserve one slot per
possible admitted GET, with an absolute cap of 4,096. This is a memory
and correctness bound. The live limit is usually much lower. On a
pressured interval the receiver calculates retirements per second and
converts the mean latency target to a population at that rate. Rounding
up to a power of two leaves room for bursts. A trial increase has to
improve the next pressured interval's rate. Otherwise it rolls back
and the receiver waits before trying again. Loss of pressure or a
cancellation invalidates the pending comparison.

Read `admission.capacity` in the final JSON for the latest measured
rate and growth bound, the number of trial increases and the number
rolled back. These are local decisions. Only the client can report how
many of the replies were useful. Any fall in the limit applies to new
arrivals and leaves admitted work in place.

The feedback margin is learned from the change between interval means.
Inspect `feedback.variation_us` for the last variation estimate and
`recent` for the last 32 changes with retirement number and mean in µs.
The estimator ignores sparse intervals for control when there was no
pressure and mean depth was below half the limit. Canceled GETs still
contribute residence time but invalidate the interval for control.

## Payload storage

The startup report gives the frame size, hard buffer count and initial
allocation. Each worker has its own pool. Divide the global counts
evenly with any remainder assigned to the lowest worker IDs. Each
worker needs at least two frames. The per-stream cap cannot exceed
half the smallest pool. The final counters `max_buffers` and
`allocated_buffers` describe the highest peak on any individual worker
and the total retained allocation in frames. `buffer_stalls` counts newly deferred jobs when there were no
buffer credits. `depth_stalls` counts those deferred with spare buffers
when the read limit was reached. Empty spins do not repeat a stall.
The harness also samples the process's resident high-water mark from
Linux near the end of the measured phase. It includes memory outside
the pool.

`tuning.ring_depth` is the maximum simultaneous reads the server allows.
`tuning.depth` is the initial working limit. Both totals are divided
over the query workers with at least one slot each. Each controller
then adapts independently within its share. The final
`queries[].resources` describes the allocation. `queries[].read_depth`
shows the adjustments and last limit. The original `read_depth`,
`query_turn` and `query_idle` fields describe the first worker. A full file ring does not
stall an inline miss unless a prior GET is already waiting for a slot.
The depth controller counts only turns starting at least one read.
If runnable demand exceeds the current width, grow by at most a factor
of two for the next turn. Otherwise, after one sample per physical slot, round
peak demand up to a power of two and reduce by at most half. Cap both
adjustments by the latest admission limit. A drop below the current
read depth can cut the limit immediately, even by more than half.
`stats.read_contractions` counts these contractions. The hint carries
no ownership information and never cancels an issued read.

## When a ring allocation fails

Allocate service rings before announcing the listener. On a kernel
resource error (`ENOMEM`, `ENOSPC` or `EAGAIN`), halve the requested
capacity and retry. A smaller read ring immediately constrains the
working read depth. Retry all file rings together, with a floor of one slot per worker.
Retry the socket rings as a set. If necessary every writer can do
single-socket sends directly. No live socket changes owner.

The startup report shows the effective capacities and the reasons in
`tuning.fallbacks`. A denied operation such as `EPERM` still fails.
The same applies to an exact ring size requested in the experiment
build. These retries apply only to resource allocation at startup.

## Stream sharing

Use the runner's `--max-live 64` to let each client individually test
larger windows. Each variant still uses the same client settings.
`stats.max_active_streams` counts the peak number of streams holding
credits, and `stats.max_stream_outstanding` the most GETs held by one.
The startup `per_connection` figure is the hard bound. The working
allowance varies with active streams and free global credits.
If a stream above its equal share sends a burst, let it borrow spare
credits while more than one remains. Keep the last for peers at or
below their share. A burst refused by this rule contributes to
`rejected_stream`. When an eligible peer finds the whole server
full, the refusal contributes to `rejected_global` and signals
pressure to the admission controller.

## Choosing writers

At startup count distinct physical cores in the allowed CPU list,
accounting for SMT siblings and capping the count at Rust's process
parallelism estimate. This respects a smaller CPU affinity set or
CPU-time quota where visible. The following rules apply to automatic
writer selection. An exact writer CPU list sets the writer count directly.
Reserve a receiver and all requested query workers. At least one writer runs even
when that means sharing a core. Use at most eight, the width of the
notification mask, and at most one per permitted connection.

Compare the local send and drain cost `S` with the time `U` for the
slower of two upstream stages. The first stage checks epoll
readiness and receives one 26-byte request. The second looks up a key,
writes a response header and copies up to 8 KiB from an anonymous
memory file with a positional read. This estimates warm lookup and
copy cost without asking a kernel worker to service an isolated read.
Skip it when all values are empty. With M query workers the estimate
is `U = max(receive_ns, query_ns / M)`. It assumes even distribution
and perfect scaling of lookup work. It does not model cache misses,
handoff costs or a busy socket tied to one writer.

If `S <= U`, use one writer. With evenly distributed work, adding
writer `n` saves about `S / (n − 1) − S / n` per GET. Stop at the
first `n` where the saving is at most `U`. Include that writer to
allow for uneven traffic across sockets. For instance, when `S` is
nine times `U`, the third writer saves 1.5 upstream intervals and
the fourth saves 0.75, so the estimate is four.

The startup report gives the estimate in `writer_hint`, capped at
eight. The actual `writers` count also respects the CPU and connection
limits. Missing topology or socket timing falls back to one writer.
These probes do not measure external RTT or remote network bandwidth.
A connection's writer never changes while the server runs.

## Sends across sockets

Time submission and completion of groups of 1, 2, 4, 8, 16, 32 and
64 no-ops on a disposable ring. Divide each median cost by its group
size. Choose the width with the smallest sum of two fractions, the
remaining cost above the best as a fraction of all measured savings
and the fraction of the width range used. Break ties toward smaller
groups. Flat costs select direct writes. The probe measures the cost
of entering and draining the ring, excluding TCP.

Limit that choice by the estimated sends in a target interval, the
possible socket count per writer and the 64 result slots. If the
probe fails, use the square root of the bounded send estimate.
The runtime width follows the writer's own ready counts. With one ready
socket, bypass the ring. The final `send_widths` are per writer. Look at
`ring_sends / ring_groups` for the actual mean multi-socket group, which
can be much smaller than the cap.

## Replies on one socket

Use the disposable TCP socket's send buffer size, capped by the payload
budget, as a byte allowance for one writer round. If the socket probe
fails, use the payload budget. Divide by the number of ready sockets
at the start of the round. This is a fairness heuristic. Linux may
accept only a prefix of a write, and each connection has its own socket
buffer. Give a partial frame a turn by itself. Always attempt at least
one frame and never combine more than the 32 available vector entries.
Both the direct and ring paths use the same rule.

Check `stats.completed / stats.output_calls` for replies per attempted
send and `max_frames_per_write` for the largest vector. A single clock
sample or a single send can cover many GETs. Admission and retirement
still count each GET.

## How long to poll

On an empty reactor, measure a zero-timeout epoll wait. The writer
checks the reply count. The query worker also tries to receive a
recycled buffer. Measure each empty path separately, including the
spin hint. Time 1,024 checks together at startup to amortize the cost
of the clock. This sample size places no limit on a live idle wait.
Time a one-byte exchange
over a private Unix socket pair with a temporary helper thread. Half
a round trip estimates one wake, including socket overhead. The helper
exits before service. These measurements share the same startup
deadline as the other probes.

Budget for a full exchange, covering a handoff and the return of a
receipt. When threads share physical cores, scale the time by the
ratio of usable cores to service threads. Cap the time at the latency
target and divide by the cost of one check to obtain a ceiling in
polls. Without measurements or a second core, park immediately.

The receiver uses the epoll cost. The query worker and each writer
use their corresponding channel costs. All have separate local state. After doing work,
try a bounded number of checks. Count a hit if work returns before the
thread parks. Continuous channel work never enters a gap. Take the
integer square root of the ceiling as the number of gaps per sample,
with a minimum of two. At the end of each sample, compare
the number of checks spent with the number of hits times the calibrated
exchange allowance in checks. Double a profitable budget up to the ceiling, otherwise
halve it. Use a full trial once per sample so a short budget can still
discover a longer gap. The poll count of an individual gap needs no
timestamps.

The final `receiver_idle`, `query_idle` and `writer_idle` reports give the
ceiling, last budget, number of checks, hits and decisions. A park is
an attempt to sleep.
The race check after arming the eventfd may find more work and return
immediately.

## Receive work per turn

The receiver starts with an event limit based on the integer square
root of the initial GET limit, rounded up to a power of two. This
bounds work between retirement turns. It sizes the next wait using
recent ready counts plus one spare event. The spare prevents a single
busy socket from constantly filling a one-event wait. Each wait uses
a reusable vector of the chosen capacity. The receiver always handles
every event that the kernel returns.

Start the byte limit at one ordinary 26-byte request per initial
credit, clamped to 274 through 4,096 bytes. The receiver measures the
number of bytes returned by each successful read. A full read signals
possible remaining input. Both limits use the same doubling and
high-water rule as file depth. The event limit can grow back up to
its starting value. The byte limit can grow to 4 KiB.

A read in a group of ready events can use at most its equal share of
4 KiB, subject to a minimum allowance of 274 bytes for a maximum-size
GET. The receiver reuses the same scratch space for each read. A
fragment stays on its connection until the parser has the whole GET.
The final report includes `event_turn`, `read_bytes`,
`stats.max_ready_events` and `stats.max_read_bytes`. Use `socket_reads`
for nonempty reads and `ready_groups` for waits returning socket or
listener events. The reporter computes GETs per nonempty read across
the entire run. Experiment overrides can force smaller reads to
exercise fragmentation. For a larger client write, give the runner
`--max-live 64 --batch-size 64`. Both options apply to all variants.
Each stream still batches only its own GETs.

## Work between waits

Five decisions have independent local histories. Receipts release
credits, acceptance creates streams, job dispatch begins lookups,
reply collection groups frames by stream and output rounds give each
ready stream a send. The last two histories are private to each
writer. File read depth, sockets per ring submission and frames per
socket can independently restrict work during those turns.

Start with at most 64 accepts, jobs or replies per turn. For output
use at most one calibrated group's worth of sockets per turn. This
lets a writer collect several replies per socket and release receipts
before doing another group. One receipt queue serves every writer and
has a turn bound of 512. On a productive turn, a full set
of accepts or receipts signals that more might be waiting. Other
stages can see queue lengths directly. Grow by at most a factor of two
when demand exceeds the limit. After a full bound's worth of productive
turns, reduce toward the recent peak by at most half. Empty checks have
no influence. Level-triggered readiness and queue checks before sleep
ensure work left by a short turn gets another chance.

The final report gives `accept_turn`, `receipt_turn`, `query_turn`,
`collect_turns` and `output_turns`, each with the last limit, bound
and change counts. The peaks `max_receipts_per_turn`,
`max_queued_replies` and `max_ready_streams` distinguish processing
from waiting.

## Reading a trial record

Run `python3 scripts/tune_report.py DIRECTORY REFERENCE --trials-csv metrics.csv --medians-csv medians.csv`
to recheck the original observations. The median table retains the
number of trials that reached a convergence or recovery threshold. Keep
`machine.json` with the compressed records. It records the CPU model,
allowed core groups, page size and kernel. New runs include the clock
source and frequency driver and governor of the first allowed CPU
when visible. The runner rejects a changed
machine description on resume. All raw records include the selected
CPU lists, workload, kernel, seed, client and server hashes and overrides.

- Report `p99_us` is the client's `answer_p99_us`. It includes verified
  late responses and measured pacing. `wire_p99_us` covers the same
  responses after subtracting each request's pacing delay. It still
  includes both network directions. A missing response contributes a
  timeout and has no answer time. `timeout_pct` uses sent GETs as its
  denominator. `payload_s` counts useful bytes per second.
- `direct_sends` and `ring_sends` count socket operations. Their sum is
  the total output call count. `ring_send_pct` gives the percentage
  using io_uring. `ring_enters` counts entries into the socket rings.
  Either path can gather multiple replies for one peer. Use
  `replies_per_send` to see how often that helped. None of these
  fields counts TCP packets.
- `min_sent` and `median_sent` compare stream activity over the whole
  run. `sent_fairness` is Jain's index for the counts sent by each
  client. Divide the squared total by the stream count times the sum
  of squared counts. Equal positive counts score 1. Half the streams
  sending equal counts and the rest silent score 0.5. All silent
  leaves the field blank. Sent GETs include unanswered and late work.
  There is no per-stream measure of timely completions in this client.
- `cpu_us` divides sampled application-thread CPU time by timely goodput.
  `cpu_us_per_completion` also includes late verified replies in the
  denominator. These estimates combine mid-phase CPU with phase rates.
  Runs after the first send-group sweep also report `process_cores`
  and `process_us_per_completion` from Linux process ticks. Those
  coarser measurements include kernel helpers charged to the process.
  The harness identifies the receiver, query worker and writers by
  role so a kernel helper cannot take a writer's place in the CPU sample.
- From the longer polling checks onward, `rx`, `query`, `tx` and
  `client` each have `runq_ms_s`, `slices_s` and `runq_us_slice`
  measurements. These give aggregate runnable wait in milliseconds per
  second, scheduled timeslices per second and mean wait per timeslice.
  Writer and generator groups sum their counters before division. The
  wait excludes time blocked asleep in epoll. Averages cannot identify
  the source of an individual late response.
  [Linux scheduler counter definitions](https://docs.kernel.org/scheduler/sched-stats.html#proc-pid-schedstat).
- `convergence_ms` is the start of the first two consecutive 100 ms bins
  reaching 95% of the median rate over the measured phase's latter half.
  It starts at the first phase for a repeated load or at the up-step
  for a spike. `recovery_ms` applies the same two-bin rule to 95% of
  the offered load after a down-step. Missing values indicate no such
  interval or no recovery phase. A value of zero means the first two
  bins qualified. This is a throughput measure, independent of the
  receiver's bounded decision history.
- Refusals, peak queued GETs, allocated frames and the admission trace
  cover the entire server run. `buffer_pct` is peak simultaneous use
  divided by the hard capacity. A blank diagnostic means that build did
  not report the counter. `rss_kib` and the machine file were added
  during the study and are absent on the earliest records.

## Idle and fragmented streams

Use the normal release on a host whose file descriptor limit allows
the sockets. For a quiet interval, the driver first connects all slow
peers and sends three bytes of each request. No GET can be admitted yet.
It measures process CPU over that pause, then completes the requests in
fragments and reads the replies in parts. CPU ticks can be coarse. A
reading of zero means less than one measured tick of CPU.

```sh
python3 scripts/slow_streams.py --connections 4096 --idle-ms 2000
python3 scripts/slow_streams.py --connections 4096 --busy 8 --independent
```

The second command combines 4,088 slow senders with 8 independent busy
streams. Omitting `--independent` keeps the historical combined limit of
64 live GETs for the busy clients. The driver checks all received bytes
and reconciles unanswered GETs with refusals. This is a correctness
and responsiveness check, separate from the paired benchmarks.
