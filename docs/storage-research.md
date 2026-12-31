# LSM read path decisions and open questions

**2026-12-31** · [Server design](../DESIGN.md) · [LSM format and readers](lsm.md) ·
[Seven earlier experiments](../experiments/read-path/README.md) ·
[Index residency and flash results](../experiments/index-residency/README.md)

**Decision.** Choose one [table policy](lsm.md#choose-the-lsm-reader)
explicitly when opening the snapshot. `mlock` requires the full file
to fit in locked memory and uses direct mmap. `warm` uses one buffered
read per new record and mapped access on repeats. It now locks the
indexes and builds a page directory by default. Both [settings](lsm.md#rust-index-options)
can be changed independently. `cold` uses the io_uring eBPF search. There is
no automatic policy change. The file format is identical for all three.

The [native experiment](../experiments/demand/compare/records/native/README.md)
supports the warm path for mixed residency. With 32 connections and
four new cold records per 1,024 requests, the hot replies had a p99
of 115 µs with hybrid and 2,423 µs with unlocked direct mmap in the
confirmation run. We archived `reuse` and `MADV_RANDOM` with the other
experimental controls. These measurements do not establish a crossover
point for a different workload or a cold-data advantage for eBPF.

**Benchmark environment.** Use native Linux for storage and server
comparisons. Reserve KVM for eBPF or explicit CPU counters that need
guest privileges. The [native record study](../experiments/demand/compare/records/native/README.md)
replays the saved arrival schedules on the host. Earlier KVM timings
remain separate.

## Does a busy receiver need another core?

In the [independent worker experiment](../experiments/query-workers/README.md#is-the-receiver-out-of-cpu)
with one query worker and three writers, turning off just the
receiver's idle polling dropped its CPU from 99% to 75% at roughly
331k timely replies/s. Client generator lag limited the test. There
is still a reason to measure more receivers, especially during
bursts, but average CPU with polling enabled overstates the amount
of work that must run on that thread.

## How does a warm table compare with Redis?

**Result, 2026-12-31.** In the [native mixed-demand study](../experiments/demand/compare/warm-redis/README.md),
`--table-policy warm --lsm-index locked --lsm-fences` delivered more
timely GETs and lower reply p99 in every matched pair from 200k to
1M scheduled GETs/s. At 700k/s, it returned 329k/s within 2 ms
with 136 µs p99. Redis returned 268k/s with 1,835 µs p99. The
previous default (`--lsm-index buffered --no-lsm-fences`) returned
53k/s with 1,583 µs p99 on the same data.
The locked index and directory removed the dependent index reads.
At that load the generator missed over half its dispatch opportunities
against the locked index. Use these numbers for the end-to-end
comparison on this host. The isolated server ceiling remains open.

**Why enable the directory?** In [24 follow-up pairs](../experiments/demand/compare/warm-redis/README.md#what-does-the-page-directory-change)
with all index pages locked in both cases, the directory cut index-page visits from
24.05 to 4.27 per GET. It used 6,976 bytes of heap for this 256 MiB
value set. The median paired throughput change was below 0.3% in
magnitude at all three loads. The reason to keep it is the bound of
one candidate index page per run. The large gain over buffered reads
comes from a comparison that changed both locking and routing.

## Can a second query worker raise timely throughput?

**Result, 2026-12-31.** The [paired-worker study](../experiments/pairs/README.md)
compares one query worker and three writers, two query/writer pairs
on separate cores and four pairs on SMT siblings. All use five physical
server cores including the receiver. With separate record reads, two
pairs improved timely throughput and answer p99 in all 96 matched
comparisons from 200k to 1M offered GETs/s. With the locked index and
record reuse, the single-query server had the lowest median p99 in nine
of ten settings. We retired the paired scheduler. The two-query
result is worth revisiting if separate reads become a priority. Slow
storage, slow clients and an independent generator remain open tests.

### What the recent workload actually measured

The [native release suite](../experiments/index-residency/README.md#final-release-comparison)
used six generator threads, 128 persistent loopback TCP connections and
one process with one receiver, one query worker and three writers.
Two seconds of warmup preceded two seconds of measurement. The file
was warm. Its 4,096 or 65,536 numeric keys had 4 KiB values and were
distributed by key modulo eight, so table ranges almost fully overlap.
No writes, compactions or background storage load were generated.

The [pacer](../src/client/pacing.rs) staggers regular slots. At 700k/s
each client has a nominal slot every 183 µs and sends one GET per write.
Each window caps unexpired requests at 16. Backoff, window waits and
generator delays change the realized stream. A stall creates no backlog.
The [key generator](../src/client.rs) draws approximately
uniform hits by stream and send ordinal. Every twentieth send, staggered
per client, requests the same key just past the end. Adjacent seeds shift
the input to the mixer by one, so they reuse much of each stream's key
sequence. Treat them as repeated timings on similar demand.

For the median high-load 65,536-key locked + directory run (seed 59101),
the [archive](../experiments/index-residency/results/measurements.zip)
contains `release/trial-0048.json.gz`. The second phase reconciles as follows.

| Two-second measurement | Count |
| --- | ---: |
| Nominal schedule | 1,400,000 |
| Unused slots, computed by subtraction | 630,496 |
| Declined locally | 59,585 |
| Sent | 709,919 |
| Of those sent, timely / late / unanswered | 707,642 / 301 / 1,976 |

The [answer p99](../DESIGN.md#what-the-client-measures) of 820 µs
includes late replies and pacing after submission. It excludes waiting
for a window slot, local refusals and unanswered requests. The server
[rejects a zero budget](../src/server/receive.rs#L273-L304) and controls
admissions toward a shared mean of 700 µs for positive budgets.

Three of the five matched hash runs (seeds 59100, 59102 and 59104)
sent only 363,057–363,274 GETs/s with zero measured window wait and
zero local refusals. Seed 59102 had no timeouts in that phase either.
The [paced generator loop](../src/client.rs) drains replies and
verifies payloads between writes. Its idle poll also consumes CPU.
These observations warrant a generator capacity check before inferring
a server limit from a throughput plateau.

### How to separate server capacity from client feedback

1. **Implemented.** Retain the paced test as a control. The
   [independent schedules](demand.md) use Poisson arrivals, shared
   bursts or both. Check [generator fidelity](../experiments/demand/README.md)
   before comparing workers. Replay identical schedules, keys and table
   overlap with the same cache state. Count suppressed opportunities
   and generator lateness separately from protocol timeouts.
2. Start with the buffered page directory. In the [no-polling diagnostic](../experiments/index-residency/README.md#which-server-thread-is-busiest)
   the query worker used 99.8% of a core, the receiver 57.6% and each
   writer 36–50%. This gives more room to detect scaling than the faster
   locked reader. Repeat on locked + directory and use hash as a control.
3. **Tested at fixed core count.** The [archived study](../experiments/pairs/README.md)
   changed the worker split while keeping the receiver and generator
   placement fixed. Holding the writer count constant while adding
   query workers would be a separate experiment.
4. Sweep demand through saturation. Report scheduled, suppressed,
   locally refused, sent, admitted and timely rates alongside late and
   missing replies, per-client service and answer p99. Show generator
   headroom before interpreting a flat result. Repeat the cold/hot pair
   with both clients on the same worker and on different workers.

### Would a query and its writer benefit from sharing a core?

**Decision.** At 700k under uniform demand with record reuse, placing
the writer on its query worker's sibling changed median matched goodput
by +0.03% over rotating the writers. All three placement controls used
SMT. Moving from two pairs on separate cores to four pairs on siblings
also changed the number of threads. Four pairs had higher answer p99
in every one of the 240 matched trials. The [report](../experiments/pairs/README.md#does-sharing-the-producers-core-help)
explains why we kept the original server and removed the prototype.

**Original hypothesis.** Keep the receiver on its own physical core. On each
of the other four server cores, put a query thread on one hardware
thread and a writer on its sibling. Assign both sides of a connection
to the same pair. Share the immutable snapshot and keep one total
admission limit and buffer budget. Give each query thread its own
ring and scratch space.

There are three possible benefits to distinguish.

* **Load balance.** In the [native polling-disabled test](../experiments/index-residency/README.md#which-server-thread-is-busiest)
  at 350k timely GETs/s, the locked index with a directory used 99.6%
  of a CPU for search and 83.7%, 84.0% and 83.0% for sending. At that
  rate, dividing the work evenly gives each pair about 25% of a
  standalone core's query work and 63% of a core's send work. At 400k
  each pair would have to handle 100k GETs/s. That is about 28% query
  work and 72% send work in the same units. This is a sizing estimate
  assuming unchanged work per GET. Contention, polling, wakeups and
  changes in batch size can all change the cost.
* **Overlap.** The [earlier two-query experiment](../experiments/uring-bpf/perf/cores/README.md#was-the-original-worker-saturated)
  delivered 112,677 timely Rust GETs/s on one thread, 175,597 on two
  siblings, and 227,057 on two physical cores. It paired two buffered
  searches. A writer may compete for different resources. In another
  [eBPF control](../experiments/uring-bpf/perf/server/README.md#put-pressure-on-one-physical-core-at-a-time),
  unrelated computation on the query sibling lowered timely throughput
  by 18.8% at 128 connections and eight tables.
* **Locality.** The query produces a 4 KiB response that its writer
  consumes soon afterwards. The siblings share a 512 KiB L2 on this
  machine. A short handoff could keep the frame there. The search,
  network stack and queued replies compete for that same space.

The [earlier Rust search counters](../experiments/uring-bpf/perf/search/results/summary.csv)
stop at the payload location. With eight tables and width 16 they
counted 11.1 data and 21.7 instruction L2 misses per lookup. At width
one, total misses were similar (32.0 versus 32.8) while cycles per
lookup rose from 26,724 to 46,894. Misses can hit L3 and independent
loads can overlap. To estimate stalls, distinguish load source and
latency as described in [AMD's sampling guide](https://docs.amd.com/r/en-US/68658-uProf-getting-started-guide/Analyzing-Performance-Using-IBS-Data).
The [record controls](../experiments/demand/compare/records/dispatch/summary.csv)
track CPU time and page faults, which cannot answer that question.

The [experiment](../experiments/pairs/README.md#what-changes-between-layouts)
rotates the four writers one core over with the same routing rule,
thread counts and scheduled arrivals. The assignment of a particular
stream can still vary with completion timing. Another layout pairs
like roles. Counter collection runs in a separate boot.

## What runs today

A [receiver](../src/server/receive.rs) decides which complete GETs to
admit. One [query thread](../src/server/worker.rs) drives the searches
and value reads. Writers send replies. The server adjusts admission
toward a mean of 700 µs at drain or every 10,000 retirements by default.
A late answer is possible. Refusal is silent and the client uses its
own deadline. Paced clients wait for a free slot. Independent demand
counts the lost opportunity immediately. Neither creates a waiting GET.
See [network decisions](network.md) and [tuning results](tuning-results.md).

The resident hash index resolves the location of a value directly. In
the static LSM, each immutable table has a sorted index of eight-byte
prefixes and offsets. A matching prefix requires checking the full key.
A matching tombstone ends the search. The [shared Rust traversal](../lsm-reader/src/lib.rs)
requests one dependent read at a time. The default [Rust driver](../src/server/worker/runs.rs)
interleaves searches. The optional [eBPF driver](../src/server/worker/ebpf.rs)
runs the traversal inside `io_uring`. The Rust server now offers
[multiple index policies](lsm.md#rust-index-options) and
[record access modes](lsm.md#rust-record-options). A hash cache in
front of the LSM remains a proposal.

## Which results guide the decision?

### Does one asynchronous population beat two reads?

The [whole-record experiment](../experiments/demand/compare/records/README.md)
keeps the locked index and the directory. Each matching prefix supplies
an offset and a length, so one `MADV_POPULATE_READ` can cover the key
and value. After completion the query thread checks the full key and
copies the value directly from that mapping into a reply buffer.

**Linux execution context matters.** In the warm KVM trace, all
835,605 ring population requests became `io-wq` jobs. None of the
2,265,230 ordinary reads took that path. Forcing only the key read
onto a worker reduced timely replies by a median 30.4% across ten
paired schedules at 700k/s. A lower number of submitted operations
does not guarantee less work. Count worker CPU, query CPU, submissions
and actual kernel entries separately.

**Separate the operation from its dispatch.** In the
[fixed-work check](../experiments/demand/compare/records/README.md#deliver-the-same-65536-records-without-tcp)
with one warm hit in flight, a direct mapped load plus copy took
0.29 µs. Adding synchronous population raised that to 1.18 µs.
Submitting the population on the ring took 5.96 µs. A single ordinary
buffered read of the entire record plus a copy took 1.64 µs. With
32 hits in flight the respective costs were 0.29, 1.12, 1.54 and
1.01 µs. The batch spread dispatch costs over more hits.

The [archived `reuse` reader](../experiments/demand/compare/records/README.md) avoided most repeated
advice by remembering which records were populated. Each bit records
a past success. It cannot identify later eviction. Before relying
on this path under memory pressure, measure how a cold record affects
an unrelated hot client on the same query worker.

In the [TCP control](../experiments/demand/compare/records/README.md#can-an-ordinary-read-fetch-the-whole-candidate),
one ordinary read covered an entire 4,112-byte record. At 200k/s,
it improved timely throughput by a paired median 6.3% over split
reads and 22.3% over ring population. At 700k/s it still improved
throughput, but its p99 exceeded that of split reads in 11 of 12
pairs. The control assumes fixed-size values and unique prefixes.
A general implementation would need to account for speculative
value reads, bound scratch memory and preserve collisions and deletes.

### Can a first read prepare later mapped loads?

The [hybrid experiment](../experiments/demand/compare/records/hybrid/README.md)
uses one ordinary buffered read on the first visit, serves that reply
from the buffer and remembers the row for later mapped access. With
eight hits in flight on a warm file it took 1.06 µs per first visit
and 0.52 µs per second visit, compared with 2.27 and 0.30 µs for
`reuse`. The first buffered read filled no page table entries in
the record mapping. The first mapped access incurred the minor faults.
By the third pass both took about 0.29 µs per hit.

On a [cold guest file](../experiments/demand/compare/records/hybrid/README.md#what-happens-when-the-record-pages-start-cold)
with 128 KiB read-ahead and 32 connections, the hybrid reduced first-pass
p99 from 3.02 to 1.67 ms. A [repeat](../experiments/demand/compare/records/hybrid/README.md#does-the-cold-result-repeat)
gave 3.20 and 3.06 ms. The fraction of replies over 2 ms fell in both
boots, from 9.29% to 0.60% and from 9.69% to 2.14%. The same two
pages took about one guest disk read with the hybrid and two with
`MADV_RANDOM` plus population.
The [earlier buffered index](../experiments/demand/compare/records/hybrid/README.md#warm-tcp-traffic-with-the-default-index)
showed a trade-off on warm traffic. At 200k/s offered, the hybrid
completed 9.4% more requests on time in the later window while answer
p99 rose 158 µs. The experiment used fixed-size numeric records.
The `warm` implementation now handles binary keys and variable-size
values. It still relies on page-cache residency after the first access.

### Earlier warm throughput

The [integrated KVM comparison](../experiments/uring-bpf/perf/server/README.md#six-second-measurements)
used 128 connections, 4,096 keys, 4 KiB values, a 700,000 GET/s ceiling
and a 2 ms deadline. These are medians across six runs with six seconds
of measurement each. Answer p99 includes late verified replies.

| Server | Timely GET/s | Answer p99 |
| --- | ---: | ---: |
| Rust, eight tables | 114,628 | 1,464 µs |
| eBPF, eight tables | 130,770 | 867 µs |
| Redis | 430,317 | 808 µs |
| Resident hash, same server | 455,591 | 124 µs |

The **130,770** figure includes TCP, admission, search, value I/O and
replies on a warm snapshot. A hash cache would change which keys reach
the LSM. These runs give no estimate of cold fallback capacity.
With three writers the [query stage](../experiments/uring-bpf/perf/server/README.md#what-fills-the-query-cpu)
limited the LSM builds. An earlier [native TCP prototype](../experiments/mmap-7cddb366/RESULTS.md#warm-throughput-at-128-connections)
went from 103,428 to 357,556 timely GET/s by mapping only the eight
indexes on the small warm fixture. Its writers approached saturation.
Treat those numbers as a separate comparison on an earlier build.

### A cold lookup can delay a hot one

The [native record test](../experiments/demand/compare/records/native/README.md)
isolated record access with a locked index. When a second client
requested a hot record about 22 µs after a cold GET, its reply came
back first 5.0% of the time with direct mmap, 99.8% with a buffered
first read and 99.9% with `reuse`. Hot p99 was 703, 165 and 260 µs
respectively. At 32 connections with four new cold records per 1,024
GETs, direct mmap had 508 late hot replies. Of these, 503 followed
an outstanding cold GET in the same burst. The buffered first read
had no late hot replies in that test. Previously visited pages
remained resident. Reclamation could still stall either reuse policy.

In the [two-client test](../experiments/mmap-7cddb366/RESULTS.md#one-cold-lookup-can-hold-up-another-client),
a miss searched all eight tables just before another connection asked
for a hot key in the first table. Seven later indexes were deliberately
cold. The miss took about 3.35 ms at the median either way. Both readers
fetched the same number of bytes. The hot GET had very different outcomes.

| Earlier reader | Hot p50 | Hot p99 | Hot GETs over 2 ms |
| --- | ---: | ---: | ---: |
| Buffered `io_uring` | 63 µs | 528 µs | 1/100 |
| Unconditional `mmap` | 3,133 µs | 6,507 µs | 100/100 |

A mapping can make a hot lookup cheap by letting the CPU load file
bytes directly. An asynchronous read lets the worker advance other
lookups while storage is busy. Grouping submissions or running eBPF
can reduce kernel crossings. These address different costs. In one
[matched warm profile](../experiments/read-path/README.md#search-experiments)
eBPF reduced crossings by a factor of 23.3 with exactly the same read
count. The directory experiment below tests removing reads.

## Which pages are worth retaining?

The new [native TCP experiment](../experiments/index-residency/README.md)
uses eight equal tables. The first page contains the header and up to
254 entries. The normal traversal always visits it. Retaining the
last **full** key on every page lets the server choose the only
possible page before it touches the index. Prefix collisions still
require full-key comparisons within that page. See the [implementation](../src/server/worker/fences.rs)
and [validation tests](../tests/lsm.rs).

| Rust strategy | Index memory for 4,096 keys | For 65,536 keys | What stays asynchronous |
| --- | ---: | ---: | --- |
| Buffered | No locks | No locks | All reads |
| First page per table | 32 KiB locked | 32 KiB locked | Other index pages, keys and values |
| All index pages | 96 KiB locked | 1,056 KiB locked | Keys and values |
| Buffered + directory | 1,216 B heap | 6,976 B heap | At most one index page per table, keys and values |

The directory sizes assume eight-byte keys and this 64-bit build.
These counts exclude allocator overhead, scratch buffers, file cache
outside the locked ranges and other process memory. The retained keys
are ordinary process data. A future flush or compaction could produce
the directory with its immutable table.

The [prior replay](../experiments/read-path/README.md#search-experiments)
predicted a larger effect from locking the first pages on the smaller
fixture. The first implementation verified it. At a ceiling of 700k/s,
locking 32 KiB raised timely throughput from **114k to 186k/s** with
4,096 records and **51k to 62k/s** with 65,536. The comparable fully
locked numbers were **365k and 357k/s**. P99 did not consistently
improve with the smaller lock. A directory offers a different way to
remove work. It cut the large uniform workload from about 24 to 4.3
logical index page visits per GET.

In the [final build](../experiments/index-residency/README.md#final-release-comparison)
the large snapshot reached 169k timely GET/s with the directory alone.
Locking the full index reached 332k/s, or 354k/s with the directory.
The latter beat Redis in five of five high-load throughput pairs, and
four of five for p99. Redis had lower median p99 at a ceiling of 20k/s.
The largest lock was only 1,056 KiB. A larger database needs a separate
memory budget and a new working-set measurement.

In the [native two-client experiment](../experiments/index-residency/results/cold.csv),
the host kept the first page of each table warm and evicted 224 other
index pages from tables two through eight. The hot GET finished within
2 ms in all 100 pairs for both buffered and first-page readers. The
cold miss itself took 11–12 ms at the median. The important property
here is that the query worker can keep advancing other searches.

## When the index is bigger than the memory budget

The [unlocked policy](../src/server/worker/cache.rs) keeps its own
eligibility bits and a count per page. One query worker handles hits,
fills, shared waiters, withdrawals and failures. There is no per-page
lock or unlock and no second application thread. The [operating rules](lsm.md#rust-index-options)
explain how a borrowed page survives a suspended key comparison.

**What changed after testing.** Random replacement on reuse worked
well with stable popular keys. With uniform traffic it issued about
14 memory-advice requests per GET at a 96-page budget. Client backoff
amplified the cost. Four of five runs fell below 25 timely GETs/s
during measurement. Forgetting without discard reduced the damage
but still trailed buffered reads. The new policy considers one random
victim and requires the incoming page to have at least twice the
recent references. Counts decay by half every 16,384 page visits.
These are experimental parameters. See the [paired comparison](../experiments/index-residency/README.md#cache-replacement).

**Why the bit is advisory.** Linux can reclaim a mapped page without
changing the bit. A subsequent direct load may block the only query
thread. The KVM fixture deliberately reclaimed exactly 231 index pages
after priming. The hot client missed 2 ms in **120/120** stale trials
and **0/120** with a known cold page. Device volume was identical.
This measures the consequence of a stale hint. Its production
frequency remains unknown.

## What changed with real storage reads?

The [storage-backed guest](../experiments/index-residency/README.md#cold-storage)
used a private read-only image, direct host I/O and checked guest
residency. With cold records, a burst of 16 hits had 7.13 ms p99 for
buffered Rust and 11.21 ms for the current eBPF driver. The directory
brought Rust to 3.24 ms. Locked indexes brought it to 1.66 ms. At
64 concurrent hits the locked reader rose to 2.08 ms p99.

The existing eBPF driver waits for a complete search group before
handing resolved jobs back to the server. Even without a major fault
on the query thread, a later hot client can wait behind a slow read.
In the [arrival-gap test](../experiments/index-residency/README.md#does-sharing-a-batch-explain-the-delay),
delaying the hot request by 500 µs put it in a separate eBPF call
116 times. All 116 were still late. Buffered Rust met all 120 hot
deadlines on the same device work. Try returning control to the
worker as soon as all active searches are waiting on I/O, admitting
new work and releasing results individually. Repeat the same test
and check the cost on warm batches. Another useful test is to measure
the resident directory on real key distributions and under natural
memory pressure before changing any defaults.

## What can we borrow from LevelDB?

**2026-12-31** · [Routing experiment and measurements](../experiments/leveldb-routing/README.md)

**Limit overlapping ranges.** Our generator gives every eighth key to
each table. Even distinct sets of keys then cover almost identical
ranges. In LevelDB, [overlapping level-zero files are searched newest first](https://github.com/google/leveldb/blob/main/db/version_set.cc#L281-L320).
At each deeper level a point lookup can select at most one file.
We can test this inside a single snapshot. Keep the eight-run limit
for the verifier, but compare one recent run over seven disjoint base
ranges with the existing eight interleaved runs. The directory already
knows each range. This fixture needs no new storage format.

**Eliminate unsuccessful probes on hits.** At ten bits per key, one
LevelDB Bloom filter per table reduced the interleaved fixture from
4.275 to 0.960 index page visits per GET in an offline enumeration.
With just one recent run over the base, a filter on that run alone
needed 10,241 bytes and yielded 0.953 visits. Filtering all eight also
gave 0.953, but cut in-range misses from 1.004 pages to 0.007. Our
current timed misses are all outside the file's range. Include both
kinds next time. A filter must include every **user key**, including
deletes, or a GET could return an older value. A positive still needs
an exact check. LevelDB [strips version tags](https://github.com/google/leveldb/blob/main/db/dbformat.cc#L99-L115)
and [includes each entry](https://github.com/google/leveldb/blob/main/table/table_builder.cc#L93-L119).
Absent or unusable filter metadata must fall back to normal lookup.

**Reduce dependent reads on the winning table.** LevelDB's
[block handle](https://github.com/google/leveldb/blob/main/doc/table_format.md)
gives both position and length. Its data block contains the key and
value together. Our locked index still needs one read to confirm a
matching prefix and another to fetch the value. A small experiment
could collect a flag and length during validation for pages where
every row is a put with an eight-byte key and the same value length.
On those pages the prefix is the complete key. A matching eight-byte
query could go straight to the payload. Other pages retain the general
path. This is a best-case control for the cost of one dependent read.
Measure long keys, variable values, tombstones and empty values too.

**Keep long-key comparisons local.** A common eight-byte prefix can
force our cursor to read several records just to decide which way to
search. LevelDB [searches restart points](https://github.com/google/leveldb/blob/main/table/block.cc#L165-L221)
within a block of prefix-compressed keys. A variant for our server
would store full keys in compressed form with their value handles on
the index page. Test a bounded number of keys between restarts so an
eBPF decoder has a clear work limit. Count extra index pages from
larger entries against the record reads saved. Our numeric fixture
cannot show the benefit of avoiding long-prefix collisions.

**Persist routing metadata.** Our [startup check](../src/lsm.rs)
visits every record header and key. With 4 KiB values those reads
touch most of the file's pages, complicating cold-start experiments.
LevelDB [opens a sorted table](https://github.com/google/leveldb/blob/main/table/table.cc#L38-L85)
from a footer, index and optional metadata. For a future format, emit
the directory and filters during construction and protect them with
checksums tied to the immutable snapshot. Retain full validation for
new or untrusted inputs. Test opening a previously validated snapshot
from metadata alone, verifying [block integrity](https://github.com/google/leveldb/blob/main/table/format.cc#L74-L100)
as blocks are read. This would change when corruption is detected.

**Make compaction responsive to reads.** When a GET has to try a
second file, LevelDB [charges the first one](https://github.com/google/leveldb/blob/main/db/version_set.cc#L339-L352).
A [depleted seek allowance](https://github.com/google/leveldb/blob/main/db/version_set.cc#L402-L413)
can nominate it for compaction. We could accumulate unnecessary page
visits per run on the query thread, separating pages skipped by filters,
mapped accesses and submitted reads. Compare saved work with bytes
rewritten. LevelDB can also [move a file without rewriting it](https://github.com/google/leveldb/blob/main/db/version_set.cc#L1499-L1507)
when the next level has no overlap and the following overlap is small.
That is useful for an allocator that can preserve immutable extents.

**Separate visibility from lifetime.** LevelDB [selects a sequence
number and holds references to a readable version](https://github.com/google/leveldb/blob/main/db/db_impl.cc#L1121-L1165).
A future writable server could publish a new immutable directory and
hold the old one through every in-flight lookup and completion that
still needs it. Reclaiming an old extent and discarding a tombstone are
different decisions. The [deletion rule](https://github.com/google/leveldb/blob/main/db/db_impl.cc#L966-L981)
also protects older snapshots and checks whether a deeper level might
still expose the deleted value.

When returning to layout, compare the two layouts over TCP with
filters on and off. Include both locked and buffered
indexes, equal accounting for resident metadata, and the previous
cold/hot client test with an **in-range** cold miss. Count page visits,
full-key reads, CPU, device reads, timely GETs/s and answer p99. Logical
page savings alone cannot tell us whether hashing saves CPU on a locked
index or how many storage operations disappear.

## Ideas to revisit

| Idea | What would make it worthwhile |
| --- | --- |
| Smaller directory | Retain the reliable full-key behavior while compressing shared prefixes and reducing allocations. Test long binary keys and in-range misses separately. |
| Other index layouts | Measure an index without prefixes, page-oriented tree layouts and fractional cascading across overlapping runs, one change at a time. Compare retained bytes, page visits and candidate reads. |
| Hash cache over durable sorted tables | Decide whether to cache offsets or values. Measure the actual device work conditional on a cache miss and account for growth, invalidation and the combined RAM budget. Offset hits can still require a value read. |
| Direct I/O or a kernel change | Revisit a user-owned page cache if reclaim stalls dominate. Reconsider asynchronous lock and unlock operations if measured lock management remains the limiting cost. Keep both outside the first server test. |
| Recommending a table policy | Use current hardware prices to compare the cost of RAM retained with the physical I/O avoided. [Gray and Putzolu’s five-minute rule](https://pages.cs.wisc.edu/~yxy/cs764-f20/papers/5-minute-rule.pdf) gives the economic model. Estimate reuse separately for indexes and values. Check dependent-read latency against the deadline independently. |
| Writes and MVCC | The file is an immutable read fixture. A future Borromean-backed design needs publication, version retirement and compaction rules that preserve old readers. |

When adding a result, give the date, exact reader and workload, evidence
path, what changed in the decision, and what the test left unresolved.
