# LSM read path decisions and open questions

**2026-12-30** · [Server design](../DESIGN.md) · [LSM format and readers](lsm.md) ·
[Seven experiments and offline checks](../experiments/read-path/README.md)

**Next decision.** How much of the benefit of a memory-resident index
can we get with a small, fixed set of pages while protecting unrelated
GETs from stalls? Try locking the first page of each table at startup.
Compare it with the current buffered reader and with locking the entire
index. Keep candidate keys and values on `io_uring` in all three cases.
This is a proposed experiment. The server still uses buffered reads.

## What runs today

A [receiver](../src/server/receive.rs) decides which complete GETs to
admit. One [query thread](../src/server/worker.rs) drives the searches
and value reads. Writers send replies. The server adjusts admission
toward a mean of 700 µs at drain or every 10,000 retirements by default.
A late answer is possible. Refusal is silent and the client uses its
own deadline. The client waits for a free window slot before generating
a request. See [network decisions](network.md) and [tuning results](tuning-results.md).

The resident hash index resolves the location of a value directly. In
the static LSM, each immutable table has a sorted index of eight-byte
prefixes and offsets. A matching prefix requires checking the full key.
A matching tombstone ends the search. The [shared Rust traversal](../lsm-reader/src/lib.rs)
requests one dependent read at a time. The default [Rust driver](../src/server/worker/runs.rs)
interleaves searches. The optional [eBPF driver](../src/server/worker/ebpf.rs)
runs the traversal inside `io_uring`. The mapped index and a hash cache
in front of the LSM remain proposals.

## Which results guide the decision?

### Warm throughput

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
count. Removing unnecessary reads is still worth testing.

## Next experiment in the TCP server

The first page holds the table header and up to 254 entries. Every time
the [search](../lsm-reader/src/lib.rs) enters a table it requests this
page once. It already marks that request with `first: true`. The worker
can serve those requests directly from a locked mapping. This needs no
bitmap, eviction policy or extra thread.

| Rust variant | Locked index bytes for 4,096 keys | For 65,536 keys | What stays asynchronous |
| --- | ---: | ---: | --- |
| Current reader | 0 | 0 | All file reads during lookup |
| First page per table | 32 KiB | 32 KiB | Other index pages, keys and values |
| All index pages | 96 KiB | 1,056 KiB | Keys and values |

These sizes assume eight equally sized tables, 4 KiB pages and the
[current layout](../lsm-reader/src/format.rs). They exclude the file
header, data pages and all other process memory.

* The [offline replay](../experiments/read-path/replay.py) counts 2,451,220
  first pages in 4,914,062 index visits over 524,288 searches. Directly
  serving those 32 KiB would avoid **49.9%** of index read requests, leaving
  4.697 per search. This projects work saved. Throughput remains unmeasured.
* On the larger fixture, [earlier TCP counters](../experiments/mmap-7cddb366/warm.csv)
  for the main 128-stream Ring 8 runs show 4.67 tables and 24.06 index
  pages per GET, about **19.4%** first pages. Test both sizes to expose
  how the benefit changes as individual tables grow.

### How to decide

1. Keep the existing reader as the default. Use the same traversal and
   validated offsets in each variant. Populate and lock the chosen ranges
   before listening. Record actual locked bytes and fail a diagnostic
   run if its requested lock fails. Preserve the selected page across
   asynchronous full-key reads. Check binary keys, prefix collisions,
   tombstones and empty values against the buffered reader.
2. Repeat the warm 128-connection TCP test with paired seeds, rotated
   order, identical CPU placement, writer count, client settings and
   value sizes. Include a matched rate below saturation. Record timely
   GET/s, submitted and unanswered requests, late answers, query and
   writer CPU, file reads per GET, device bytes and query-thread faults.
   Use [`answer_p99_us`](../DESIGN.md#what-the-client-measures) for all
   replies including late ones. Verify the count against admissions and
   account separately for cancellations or missing replies.
3. Repeat the hot/cold pair on disposable copies after startup validation
   has warmed them. Keep key 0 hot. Evict only **unlocked** index
   pages of tables two through eight, verify residency outside the timer,
   then send key 65,536 followed by key 0 on a different connection.
   Report the actual initial cold-page count and bytes fetched per reader.
   Fully locked indexes provide a warm control. They cannot undergo the
   same index eviction. Measure the second client's p99 and deadline misses.
4. Favor the smallest fixed set that improves timely throughput across
   paired runs without a repeatable regression in hot-client p99 or
   deadline misses. If the writers saturate, distinguish that limit from
   a smaller search cost. If the whole index fits and wins, stop there
   for that workload. If partial residency leaves substantial cost, try
   the advisory cache below under the same comparisons.

## When the index is bigger than the memory budget

**Proposed high-hit policy.** Keep cache state on the query thread.
No extra application thread for locking, no lock changes for each
replacement, and no promise that a page marked ready is still resident.
The [page experiments](../experiments/read-path/README.md#managing-mapped-pages)
found substantial lock churn and a loss to buffered reads on uniform
traffic. Treat index, candidate and payload residency separately.

* On first reference use the buffered read. On reuse, try a batched
  `MADV_POPULATE_READ` through `io_uring`. Share an outstanding fill by
  snapshot and page. Publish a hint only on success for the current
  snapshot. Keep a buffered path for failed or unsupported operations.
* On a hit read the mapping directly. Linux can reclaim the page,
  so this can block the query thread. A stale hint cannot establish
  that a key is absent. Keep the file immutable and alive through every
  borrow and completion. Truncation or an I/O error can cause `SIGBUS`.
* Start with random victims. Clear the hint, finish outstanding uses
  and order any `MADV_DONTNEED` before a new fill of that page. Compare
  discard with simply clearing the hint. Eligibility bounds the number
  of pages we choose to try. Measure memory separately. A 3 MiB eligible
  set coincided with 25.5 MiB of mapping RSS in the guest.
* Test stable and shifting hot sets, uniform access, and controlled
  reclaim. Repeat the two-client test with both a known cold page and
  an intentionally stale bit. Sample major faults off the per-GET path.
  If stalls repeatedly harm unrelated clients, use buffered reads for
  uncertain pages. Avoid inferring a production fault rate from forced
  reclaim on a RAM-backed guest device.

**Mostly cold reads.** Compare the Rust and eBPF readers on real flash
with equal memory budgets, cold states checked after validation, and
varying concurrency. Count dependent reads, device operations and hot
and cold client tails separately. A warm eBPF win leaves this open.

## Ideas to revisit

| Idea | What would make it worthwhile |
| --- | --- |
| Page boundary keys | During validation, keep each table's range and the last full key on each index page. Select the first boundary at or above the query. Eight-byte prefixes alone can collide. The `mapped-search` replay projects 9.373 → 4.269 page visits per lookup. Test in-range misses and binary keys before drawing a speed conclusion. A future flush or merge can emit the directory with its immutable snapshot. |
| Other index layouts | Measure an index without prefixes, page-oriented tree layouts and fractional cascading across overlapping runs, one change at a time. Compare retained bytes, page visits and candidate reads. |
| Hash cache over durable sorted tables | Decide whether to cache offsets or values. Measure the actual device work conditional on a cache miss and account for growth, invalidation and the combined RAM budget. Offset hits can still require a value read. |
| Direct I/O or a kernel change | Revisit a user-owned page cache if reclaim stalls dominate. Reconsider asynchronous lock and unlock operations if measured lock management remains the limiting cost. Keep both outside the first server test. |
| Choosing a policy per table | Use current hardware prices to compare the cost of RAM retained with the physical I/O avoided. [Gray and Putzolu’s five-minute rule](https://pages.cs.wisc.edu/~yxy/cs764-f20/papers/5-minute-rule.pdf) gives the economic model. Estimate reuse separately for indexes and values. Check dependent-read latency against the deadline independently. |
| Writes and MVCC | The file is an immutable read fixture. A future Borromean-backed design needs publication, version retirement and compaction rules that preserve old readers. |

When adding a result, give the date, exact reader and workload, evidence
path, what changed in the decision, and what the test left unresolved.
