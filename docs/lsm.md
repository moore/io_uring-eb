# Static LSM lookup in Rust and eBPF

[Run it locally](../README.md#compare-the-same-keys-in-sorted-tables) ·
[Choose the LSM reader](#choose-the-lsm-reader) ·
[Read path decisions and open questions](storage-research.md) ·
[Compare the servers with Redis](../experiments/uring-bpf/perf/server/README.md) ·
[File format](../SPEC.md#static-lsm-file) ·
[Explore the measurements](../experiments/lsm-be04efcc/results.html) ·
[Summary CSV](../experiments/lsm-be04efcc/summary.csv)

Each static snapshot contains sorted tables in a log-structured merge
tree (LSM). Both server builds use one query thread and the same Rust
reader. A compile-time option chooses where to run the traversal.
The TCP framing, admission controller, response buffers and socket
writers stay the same.

The [earlier server comparison](../experiments/uring-bpf/perf/server/README.md)
measures both builds, Redis and our resident hash index over TCP.
The [whole-record benchmark](../experiments/demand/compare/records/README.md)
measures how the Rust server retrieves a matching key and value.
The [search microbenchmark](../experiments/uring-bpf/perf/search/README.md)
isolates index and candidate reads without the network or payload.
The [Linux guest fixture](../experiments/uring-bpf/README.md)
checks the search decisions and read sequence, including overlapping I/O.

A tombstone and the order of the tables encode the visible version
of each key at build time. Online writes, compaction, snapshot isolation
and the Borromean allocator are outside this experiment.

## Choose the LSM reader

A build contains one LSM execution path. From the repository root,
build the default Rust reader with ordinary Cargo and Linux tooling.

```sh
cargo build --release --locked
```

For the experimental eBPF build use an x86-64 Linux development host.
Prepare the [fixture toolchain and build cache](../experiments/uring-bpf/README.md#run-it)
once with `./experiments/uring-bpf/run.sh`. It builds the matching UAPI
headers and libbpf under `target/bpf-lab`. The optional Cargo build
reuses that cache and the Rust sources for the active compiler. It
requires LLVM 22 including the BPF target, GCC, static ELF and zstd
libraries and zlib. It does no package installation or kernel setup.

```sh
cargo build --locked --release --features ebpf --target-dir target/ebpf
```

[Cargo's build script](../build.rs) calls [server.sh](../experiments/uring-bpf/server.sh).
It links the Rust traversal into the io_uring callback and embeds
the object in `target/ebpf/release/uring-kv`. Serving an LSM needs a
kernel with `CONFIG_IO_URING_BPF_OPS`, JIT and BTF, plus permission to
load and attach the program. The [KVM runner](../experiments/uring-bpf/perf/server/README.md)
tests this inside a diskless guest. Building the binary, creating a
snapshot and running the client do not attach anything. Startup fails
if the selected LSM engine cannot initialize. No runtime flag, environment
variable or client request can switch engines in these builds.

In both builds, the file ring holds a registered reference to the
snapshot. The eBPF search ring registers the same file independently.
We kept ordinary read buffers and ring descriptors based on the
[registration measurements](../experiments/uring-bpf/perf/search/README.md#which-registrations-help).
The eBPF state and scratch region is shared with the program. This is
separate from registering fixed I/O buffers.

| Server output | Interpretation |
| --- | --- |
| `lookup`, `fixed_file` | Startup engine and snapshot registration |
| `index` | Rust LSM mode, mapped bytes, requested locked bytes, page eligibility limit and directory bytes. Null for the hash index. |
| `searches`, `index_pages`, `key_reads` | Traversals and logical search reads on either engine |
| `file_reads` | Nonempty payloads read through the file ring |
| `mapped_values` | Nonempty payloads copied from the record mapping |
| `record_populates`, `record_pages` | Candidate population submissions and sum of pages covered, counting repeats |
| `record_reuses`, `record_population_errors` | Candidate probes using a set bit, and failed record advice completions |
| `advice_sqes`, `advice_cqes` | All index and record memory advice submissions and completions |
| `file_sqes`, `file_enters`, `file_cqes` | File read submissions and completions exclude advice. Ring entries include both kinds of work. |
| `bpf_jit_bytes` | JIT program size reported by the guest kernel |
| `bpf_enters`, `bpf_submits` | eBPF search batches and in-kernel submission groups |
| `bpf_callbacks`, `bpf_idle_callbacks` | Kernel callback invocations and the subset finding no ready work |

Compare total read-ring entries per completed GET using
`(file_enters + bpf_enters) / completed`, taking the absent eBPF
counter as zero in the Rust build. A submission helper call inside
the kernel does not require another userspace entry. These counters
cover the server's lifetime, including warmup. See the
[request path](../DESIGN.md) for how results reach the same writers.

## Rust index options

Use these with `serve FILE` in the ordinary Rust build. None requires a
change to the snapshot or to clients. The default Rust build reads index
pages through the file ring and [reuses mapped records](#rust-record-options)
after a successful population. The eBPF build uses buffered traversal.
The hash backend rejects these options when they request an LSM feature.

| Option | Per-table behavior | Locked bytes for 65,536 keys in eight equal tables |
| --- | --- | ---: |
| `--lsm-index buffered` (default) | Read index pages into scratch buffers with `io_uring`. | 0 |
| `--lsm-index first` | Map and lock the first 4 KiB. Read other pages through the ring. | 32 KiB |
| `--lsm-index locked` | Map and lock the complete index at startup. | 1,056 KiB |
| `--lsm-index advisory --index-pages 96` | Map every index. Allow direct accesses to up to 96 pages in the whole snapshot. | 0 |

The [mapping code](../src/server/worker/mapped.rs) requires a 4 KiB
system page size and a trusted immutable file. Never modify its contents
while serving it. Truncation or a backing I/O failure can cause
[`SIGBUS`](https://man7.org/linux/man-pages/man2/mmap.2.html).
Both locked modes must successfully [lock](https://man7.org/linux/man-pages/man2/mlock.2.html)
every selected range before listening. Check `ulimit -l` and the
process's `VmLck`. This says nothing about residency of records, socket
buffers or other allocations.

**Page directory.** Add `--lsm-fences` to any Rust mode. During validation
the [directory](../src/server/worker/fences.rs) saves the table header,
minimum key and last full key on each page. A binary search on those
keys picks at most one page, even when many keys share the same prefix.
A gap between pages can still require a probe. A key outside the table
range skips it entirely. This also means `first` may lock a header page
that a lookup never needs. `fence_bytes` is the requested heap space for
the vectors and keys, excluding allocator overhead. The directory is
rebuilt on startup and uses no additional on-disk format.

**Unlocked cache.** The [policy](../src/server/worker/cache.rs) counts
logical page visits, halving the per-page counters every 16,384 visits.
The first visit uses a buffered read. A second can request
`MADV_POPULATE_READ` through
[`io_uring`](https://man7.org/linux/man-pages/man3/io_uring_prep_madvise.3.html).
The query worker shares that
request among concurrent lookups of the page and sets its ready bit
only after success. Once full, it considers one random resident. If
that page is in use or the candidate has fewer than twice as many
recent visits, the worker reads the candidate into scratch instead.
Otherwise it clears the victim bit, requests `MADV_DONTNEED` and waits
for that completion before issuing the replacement fill. Other
lookups can advance in the meantime. There is no application thread
for lock management and no clock read in the policy.

`--index-pages` must be positive and is capped at the number of index
pages. It limits eligibility. Physical memory use can differ in either
direction. For example, with 384 KiB eligible, the ten samples on our
larger fixture showed 720–936 KiB of resident index mappings. Linux
can also reclaim a ready page, causing a later direct load to stall
the query worker.
Conversely, [discarding a mapping](https://man7.org/linux/man-pages/man2/madvise.2.html)
can leave data in the page cache. Even a successful population is only
a hint. Failed populations use buffered reads. A failed discard leaves
the victim ineligible. The experiment-only `tuning-lab` build also
offers `forget` to clear eligibility without the discard request.

The policy also allocates two bitmaps, two 16-bit counters per index
page, a list of selected pages and storage for pending fills. The
periodic decay scans all reference counts on the query thread. Measure
that cost before applying these settings to a much larger snapshot.

[Measured throughput, tail latency and reclaim tests](../experiments/index-residency/README.md)
cover these options separately from the older baseline below.

## Rust record options

The record mode is independent of the index mode. For example, use
`--lsm-index locked --lsm-fences --lsm-records populate` to keep
the index locked while preparing each candidate asynchronously.

| Option | Work after an eight-byte prefix matches |
| --- | --- |
| `--lsm-records reuse` (default) | Populate a candidate on first access. After a successful completion, remember that row and inspect its mapping directly on later probes. |
| `--lsm-records populate` | Submit one `MADV_POPULATE_READ` for all pages covering the packed candidate. After completion, check its full key and use the mapped value. |
| `--lsm-records read` | Read up to 264 bytes for the header and key. If the key matches a nonempty value, read that value into the reply frame. |

The [reader](../lsm-reader/src/lib.rs) derives the candidate's end from
the next entry in the same index page. For the last entry on each page
it uses one absolute end offset saved by validation. This includes the
last record of the table and avoids a second index page visit.
A 4 KiB value and its eight-byte key and eight-byte header occupy
4,112 bytes. A single advice request covers both pages in the numeric
fixture. Other record sizes and alignments can span more pages.
Colliding prefixes can require several candidates per GET, including
values that ultimately go unused.

The [mapping](../src/server/worker/mapped.rs) uses a separate read-only
view of the validated descriptor. Only record bytes are accessed in this
view. Its virtual size is `record_mapping_bytes`. It does not lock the
file or hold a second copy of the file data. The 65,536-key fixture
uses 2,112 bytes of page-end offsets. `reuse` adds 8,192 bytes of bits
(one bit per row rounded to whole words in each table). These figures
exclude allocator and vector metadata and kernel page tables.

On a successful completion the [query thread](../src/server/worker/runs.rs)
checks the full key, kind, length and exact record boundary.
A tombstone stops the search and a different key resumes the same binary
search. A nonempty hit waits for a response credit if necessary, then
copies its value into the existing frame. The socket writer owns that
frame as before. If advice fails, the server retries with the ordinary
bounded key read and reads a matching payload separately. A disconnected
peer receives no retry. The in-flight operation keeps its mapping alive.

A successful [population](https://man7.org/linux/man-pages/man2/madvise.2.html)
establishes readable page table entries once. Linux may reclaim pages
before the query worker accesses them. Either mapped path can fault, and
`reuse` has a longer window in which that can happen. It has no eviction
policy. Its bit means a previous population succeeded. Concurrent first
probes may each submit advice before that bit is set. The `--index-pages`
budget applies only to index pages. Keep the snapshot immutable through
shutdown.

The [record benchmark](../experiments/demand/compare/records/README.md)
compares all three modes and measures worker dispatch
separately on a warm snapshot.

## Results

The original userspace baseline below predates file registration and
the integrated eBPF build. It uses the hash index as its control.

On a warm 4,096-record fixture at 128 connections, a single sorted
table delivered **194,460 timely GETs/s** with 619 µs answer p99.
The resident hash index delivered **364,535/s** with 283.5 µs p99.
Eight tables delivered **108,927/s** with 1,146 µs p99. The paired
median throughput changes relative to hash were −46.1% for one table
and −70.5% for eight.

Every cell below is a median of five runs on one Linux host. The
[offline report](../experiments/lsm-be04efcc/results.html) embeds the measurements
for every workload, including per-thread CPU and the range of the
five timely rates. Its controls work without a server.

### Warm throughput with 4,096 records

Values are 4 KiB. The columns after the ceiling show timely GETs/s,
including verified misses. The 1,024-stream case keeps the 300,000/s
ceiling from the earlier placement test. A result near that ceiling
does not measure peak capacity.

| Connections | Ceiling/s | Hash | 1 table | 2 tables | 4 tables | 8 tables |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 8 | 700,000 | 689,551 | 203,570 | 171,595 | 144,166 | 102,340 |
| 128 | 700,000 | 364,535 | 194,460 | 165,163 | 144,271 | 108,927 |
| 1,024 | 300,000 | 299,998 | 187,557 | 170,056 | 138,048 | 103,439 |
| 4,000 | 700,000 | 297,732 | 186,785 | 161,078 | 135,409 | 102,085 |

Similar throughput can hide very different tails. With a single
table, moving from 128 to 4,000 connections took p99 from 619 µs to
2,003 µs. The timeout share rose from 0.34% to 6.86%. Both cases
averaged 4.17 index pages per completed GET.

### Where the extra work goes

With **65,536 records and eight connections**, every warm trial
reported zero storage-read bytes during the observation window. The
client asked for up to 700,000 GETs/s. Percentiles include late
verified replies. Unanswered GETs contribute to the timeout column.

| Index | Timely GET/s | p50 µs | p99 µs | p99.9 µs | Timeouts |
| --- | ---: | ---: | ---: | ---: | ---: |
| Hash | 687,633 | 100 | 182 | 894 | 0.048% |
| 1 table | 125,995 | 384 | 779 | 2,582 | 0.325% |
| 2 tables | 98,848 | 520 | 940 | 2,472 | 0.322% |
| 4 tables | 70,645 | 527 | 931 | 2,484 | 0.445% |
| 8 tables | 48,409 | 547 | 1,206 | 2,710 | 0.377% |

The next table uses the same trials. File counts are per completed
GET. Submissions count calls to submit file work to the kernel.
Query CPU includes polling and is expressed as a share of one core.

| Index | Tables | Pages | Key probes | Payloads | Read SQEs | Submissions | Query CPU |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Hash | 0.00 | 0.00 | 0.00 | 0.95 | 0.95 | 0.04 | 90.0% |
| 1 table | 1.00 | 8.06 | 0.95 | 0.95 | 9.96 | 0.28 | 99.2% |
| 2 tables | 1.53 | 10.81 | 0.95 | 0.95 | 12.71 | 0.36 | 97.4% |
| 4 tables | 2.58 | 15.75 | 0.95 | 0.95 | 17.65 | 0.75 | 99.2% |
| 8 tables | 4.68 | 24.14 | 0.95 | 0.95 | 26.04 | 1.58 | 98.2% |

The worker overlaps I/O across GETs. With one table, almost ten file
reads per GET required only 0.28 submission calls per GET. Each read
still needs a completion and the next offset can depend on its bytes.
Eight tables require more page copies and more of these dependent
decisions, even when the file is cached. The ring returned about
3.8 KiB per completed GET for hash, 36.3 KiB for one table and
100.6 KiB for eight tables.

The one-table process reached a median peak resident size of
5.6 MiB, versus 8.6 MiB for hash. These process figures exclude the
buffered file pages held in the Linux page cache. Startup took 66.8 ms
for one table and 16.7 ms for hash with both fixtures preloaded.
The LSM validates all keys, while the hash loader reads a compact
index without inspecting the data file's contents.

A useful cross-check is to **remove all payload reads**. At 128
connections with a ceiling of one million GETs/s, every query used
the same absent key just above the largest key. Every reply was 13
bytes. The page count for each configuration is exact.

| Index | 4,096 keys, pages | Timely/s | 65,536 keys, pages | Timely/s |
| --- | ---: | ---: | ---: | ---: |
| Hash | 0 | 433,523 | 0 | 433,864 |
| 1 table | 5 | 278,294 | 9 | 159,771 |
| 2 tables | 8 | 174,259 | 16 | 79,060 |
| 4 tables | 12 | 113,135 | 28 | 45,660 |
| 8 tables | 16 | 88,141 | 48 | 23,707 |

This is evidence that traversing the index costs substantial work
independently of sending large replies. The timings combine page
copies, ring operations, search logic, queueing and client backoff.
They cannot predict how much a kernel traversal would recover. For
that comparison, keep the file bytes, requested keys, CPU placement
and admission policy fixed, then compare completed lookups, user-visible
latencies and kernel entries again.

### The first second after eviction

This sample used 65,536 records. Every eviction trial incurred
storage reads. Their volume depended on how many GETs made it through
the client windows during the second. The packed LSM records also
place most 4 KiB payloads across a page boundary. The generated hash
fixture aligns those payloads to pages.

| Connections | Index | Sent/s | Timely/s | p99 µs | Late | Unanswered | Storage MiB |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 8 | Hash | 361,151 | 360,280 | 438 | 406 | 465 | 256.0 |
| 8 | 1 table | 74,385 | 73,902 | 958 | 239 | 334 | 255.4 |
| 128 | Hash | 182,519 | 181,622 | 1,894 | 504 | 403 | 253.9 |
| 128 | 1 table | 3,003 | 1,988 | 25,941 | 656 | 379 | 39.7 |
| 1,024 | Hash | 245,602 | 241,337 | 1,767 | 756 | 3,509 | 255.7 |
| 1,024 | 1 table | 66,379 | 59,098 | 2,355 | 1,411 | 4,961 | 251.8 |
| 4,000 | Hash | 270,233 | 257,997 | 1,765 | 760 | 12,271 | 255.9 |
| 4,000 | 1 table | 95,414 | 75,544 | 2,415 | 2,014 | 17,952 | 255.6 |

The 128-connection single-table case stands out. Across five runs it
delivered 1,792–2,615 timely GETs/s. The median wire p99 was 25.0 ms,
so long delays persisted even after excluding pacing. The query thread
used about 14% of one core. These runs never reached the warm rate.

The [100 ms samples](../experiments/lsm-be04efcc/eviction.csv) show what the
generator did. Each column is a separate median, so the counts in
one row may come from different runs.

| Interval | Sent | Timely | Late | Unanswered | Local skips |
| --- | ---: | ---: | ---: | ---: | ---: |
| 0–100 ms | 658 | 89 | 189 | 379 | 62,527 |
| 100–200 ms | 337 | 300 | 46 | 0 | 66,786 |
| 500–600 ms | 272 | 219 | 50 | 0 | 67,188 |
| 900–1000 ms | 146 | 104 | 42 | 0 | 68,459 |

In the second 100 ms interval, median unanswered requests fell
to zero while late replies continued. Clients kept skipping
submissions and the number sent declined. This is consistent with
latency and backoff keeping the request rate low as pages warm.
The measurements do not isolate the source of the long wire delays.

### What happens at equal rate ceilings?

The main sweep uses different ceilings at 128 and 1,024 connections.
A second experiment crossed both connection counts with both ceilings.
It used fresh seeds, the same CPU map, 65,536 records and an evicted
start. These are the one-table medians over five trials per row.

| Connections | Ceiling/s | Sent/s | Timely/s | Wire p99 µs | Timeouts | Query CPU | Storage MiB |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 128 | 300,000 | 36,155 | 35,287 | 540 | 2.40% | 76.9% | 226.7 |
| 128 | 700,000 | 3,297 | 2,290 | 22,934 | 30.57% | 15.3% | 42.2 |
| 1,024 | 300,000 | 86,451 | 79,427 | 1,180 | 8.42% | 99.9% | 255.8 |
| 1,024 | 700,000 | 83,727 | 74,875 | 1,238 | 10.36% | 99.6% | 255.1 |

Lowering the ceiling increased timely throughput more than fifteenfold
at 128 connections. At 1,024 connections the difference was only about
6%. Enough independent streams remained active there to read almost
the whole file at either ceiling. Comparisons of kernel and userspace
lookup should include the warm case and this transition separately.

### Cost to the existing hash path

We also served the original 4,096-record directory with the previous
release and the new server. Each seed ran the previous server twice
and the new server once, always with the same new client. The table
reports paired median changes against the first previous-server run.
The repeat column is the median absolute difference between the two
previous-server runs.

| Connections | Change in timely rate | Repeat variation | Change in answer p99 |
| ---: | ---: | ---: | ---: |
| 8 | −1.69% | 2.96% | −4.6 µs |
| 128 | −0.19% | 0.29% | 0.0 µs |
| 1,024 | −0.04% | 0.00% | +11.0 µs |
| 4,000 | +0.29% | 0.25% | +1.0 µs |

The 1,024-stream p99 increase was larger than the variation between
the two previous-server runs. We repeated just that case with **ten
fresh seeds**. Both versions delivered a median 299,999 timely GETs/s.
The median paired p99 change was −0.6 µs versus the first control
and −0.3 µs versus the repeat. The 11 µs increase did not repeat.
Individual p99s still ranged from 47.3 to 81.7 µs on the new binary.
These checks cover this machine and these loads only.

The [raw archive](../experiments/lsm-be04efcc/measurements.zip) contains 450 primary
trials, 60 hash compatibility trials, 40 rate controls and 30
additional hash trials. Across the primary trials, including warmup,
the client verified **110,272,305 replies**. Of these, 58,219,603 used
the Rust LSM reader. Peak concurrent traversal count was 139. All
admissions reconciled with replies. There were no file or framing
errors, canceled GETs or resubmissions in the primary trials.

## Two GETs through the file ring

This example uses the Rust defaults of `--lsm-index buffered` and
`--lsm-records reuse` on a fresh server.
The [hash example](../DESIGN.md#one-connection-two-gets) sends GETs
for keys 783 and 4096 on one socket. Use the same 4,096 keys with
4 KiB values and build four sorted tables. Each has 1,024 records.
Table zero holds keys 0, 4, 8 and so on. Table three holds 3, 7, 11
and so on. The table header leaves room for 254 entries on page zero.
The last two entries land on page four.

| GET | Index pages read per table, in order | Record populations | Reply |
| --- | --- | ---: | --- |
| 783 | Page 0 in each of the four tables | 1 | 4,096-byte value |
| 4096 | Pages 0, 3, 4 in each of the four tables | 0 | Miss |

For key 783 the first page of every table covers the target. The
worker searches within each page without further index I/O. In the
fourth table it finds a matching prefix and populates the entire
record. It then checks the full key and copies the mapped value.
Key 4096 falls above the range of every page it
visits. The worker rules out all four tables before replying.

That makes **16 index reads and one record population for two GETs**
when population succeeds. A later GET for 783 still reads four index
pages but can skip the population. With `--lsm-records read` or eBPF,
the same two GETs take 18 reads, including one key and one payload.
Both searches can have their first read
outstanding together. A completion identifies a search slot and the
worker chooses its next read. Several independent reads can enter
the kernel in one submission. The [live test](../src/server/live/lsm_lookup.rs)
checks these counts and the return of both admission slots.

## Why the work is bounded

The [reader](../lsm-reader/src/lib.rs) is a small `no_std` crate.
It neither allocates memory nor opens files. The caller supplies
the same key and scratch buffers on each resumption. The result is
a page or record read request, a value location, a miss, a tombstone
or a corruption error. The [worker](../src/server/worker/runs.rs)
keeps a scratch page of 4 KiB and a key buffer of up to 264 bytes per
active traversal. The default mode reuses these buffers across lookups
without retaining cached index entries. Linux can cache file pages across requests.

* A table holds at most 1,048,575 records. After page zero there are
  at most 4,096 pages to binary search. This requires at most 13 more
  pages, for a total of 14.
* A discarded page costs at most two edge comparisons. The one page
  that can contain a match takes at most two edge comparisons and
  eight interior comparisons. Even if every prefix collides, that
  gives at most `13 × 2 + 10 = 36` full-key probes per table.
* Eight tables therefore bound a lookup to 400 logical search reads
  and at most one separate payload read. With mapped records, every
  prefix collision can populate a complete candidate, even if the full
  key will disqualify it. Failed advice, short reads and interrupts
  can add submissions. The bound concerns search steps. It places no
  limit on device service time or end-to-end latency.

The [format tests](../lsm-reader/src/tests.rs) exercise a virtual
maximum-size chain where every prefix collides. Separate [reference
map tests](../src/lsm/tests.rs) cover overlapping tables. The
[TCP test](../tests/lsm.rs) sends a fragmented binary request and
coalesced GETs spanning multiple pages of identical prefixes, including
an empty hit, a deletion and a reinsertion. An independent Python
encoder also reproduced a Rust-built eight-table file byte for byte.
Its four TCP streams verified 3,913 binary queries, including 859
tombstone matches and a 16 MiB value. The archive includes the test
and its counters.

## How to read the measurements

The [driver](../scripts/lsm_baseline.py) compares five backends in
the same optimized binary. It builds fresh, private fixtures with
identical keys and generated payloads. Keys are eight-byte unsigned
big-endian numbers. With `N` tables, key `k` appears only in table
`k % N`. A hit can occur in any table. The benchmark's miss uses the
key just above the largest stored key. Every twentieth GET per
connection is scheduled to miss in mixed runs. The all-miss workload
uses that same absent key on every GET. Binary prefix collisions and
tombstones are exercised separately in the correctness tests.

* The host is a Ryzen 9 5900HX with eight physical cores and two
  hardware threads per core, running x86-64 Linux 7.0.0-44-generic.
  Both client and server use loopback. The receiver runs on CPU 0,
  the query worker on 2, and three writers on 4, 6 and 8. Six
  generators use 10, 12, 14, 11, 13 and 15. The harness verifies each
  server thread's affinity through the kernel.
* Each variant gets the same seeds, client, CPU assignment, rate
  ceiling and snapshot dimensions. The randomized order reverses on
  alternate passes. Five seeds cover two key counts, four connection
  counts, two cache preparations and a separate all-miss case at
  128 connections for each key count. That is 450 trials.
* The client has an independent window per connection, with at most
  16 live GETs and 16 requests per write. Its submission budget is
  2 ms. The server targets a 700 µs mean residence time. Clients
  pause when their window is full and can reject a submission locally
  based on expected latency. The ceiling is a limit on total requests
  per second. Different backends can receive different actual loads.
* We read each fixture before launching the server. Warm runs have
  a one-second warmup at the requested rate, followed by one second
  of measurement. For an evicted start, the harness waits for startup
  validation and calls `POSIX_FADV_DONTNEED` on only the private
  data file before clients connect. It then measures one second with
  no warmup. The page cache can refill during this second.
* Latencies cover all verified replies, including late ones, measured
  from submission with pacing. Timeouts include late and unanswered
  GETs, divided by actual sends. Timely throughput includes correct
  hits and misses within budget. The client checks request IDs, status and
  every payload. Server admissions, retirements and verified replies
  must agree. The harness rejects runs with unexplained losses,
  canceled work, framing errors or I/O errors.
* CPU fractions come from `/proc` scheduler samples around the middle
  800 ms of the measured phase. They include polling. The five
  service threads exclude the client and kernel helpers. Storage MiB
  uses the process `read_bytes` delta from readiness until the second
  CPU sample, about 100 ms before the end. It excludes validation.
  It is a partial observation of storage traffic.
* Server counters cover the whole run, including warmup. Per-GET
  file counts divide by **completed** GETs including late replies.
  Pinned thread counts are constant. The existing automatic admission,
  read depth, send batching and idle controllers remain enabled.
  The startup cost probe still estimates a hash lookup and a small
  memory-backed read. It has no LSM-specific calibration.

### File counters in the final server report

| Counter | Meaning |
| --- | --- |
| `searches`, `max_searches` | LSM searches started and peak simultaneous traversals before payload dispatch |
| `tables_visited`, `index_pages` | Tables considered, then logical page visits including mapped accesses |
| `range_skips`, `mapped_pages` | Tables excluded by the directory, then page visits served directly including successful fills |
| `advice_sqes`, `advice_cqes` | Memory advice requests and completions counted separately from reads |
| `promotions`, `replacements`, `shared_fills` | Successful populations, withdrawn victims and additional waiters on existing fills |
| `busy_fallbacks`, `frequency_fallbacks` | Buffered accesses due to reservations or popularity checks |
| `population_errors`, `discard_errors`, `peak_eligible` | Failed advice operations and peak number of ready pages |
| `key_reads`, `tombstones` | Full-key probes and exact deletion matches |
| `file_reads`, `mapped_values` | Nonempty payloads read into a buffer or copied from a record mapping, respectively |
| `file_sqes`, `file_cqes` | File read operations queued and completions reaped, including retries |
| `file_enters` | Calls to submit work on the file ring, including retries and memory advice |
| `file_bytes` | Bytes returned in successful file read completions, including page-cache hits |

One file-ring submission can cover multiple reads. A single read can
also need a retry. Socket sends and the writer's `ring_enters` are
counted separately. With `--lsm-records read` a full-key probe reads up to
264 bytes clipped at the table end. It can include part of a short
value or the following record. A nonempty hit still reads the payload
into its reply buffer. [Mapped record options](#rust-record-options)
use memory advice and copy from the mapped range on success. Those
bytes do not contribute to `file_bytes`.

### Reproduce

The [experiment archive](../experiments/lsm-be04efcc/README.md) includes exact commands,
raw measurements, paired changes within each seed and a replay script.
The baseline script selects `--lsm-records read` on builds with record
options to preserve the original comparison.
For a fresh run on the same CPU layout, allow about 1.4 GiB of disk
space for temporary fixtures.

```sh
cargo build --release --locked
python3 scripts/lsm_baseline.py --binary target/release/uring-kv \
    --cpu-map 0,2,4,6,8 --out target/lsm-results
python3 scripts/tune_report.py target/lsm-results hash \
    --medians-csv target/lsm-results/medians.csv \
    --csv target/lsm-results/paired.csv
```

Choose a CPU map within your process's allowed set. Leave enough
physical cores for the generators. Use `--generators` to change
their count. For a short check, add `--connections 128 --records 4096
--pairs 1` to the driver and use a separate output directory.
Completed trials are verified and reused when the same command resumes.
