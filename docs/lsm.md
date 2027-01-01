# Static LSM lookup in Rust and eBPF

[Run it locally](../README.md#compare-the-same-keys-in-sorted-tables) ·
[Choose the LSM reader](#choose-the-lsm-reader) ·
[Read path decisions and open questions](storage-research.md) ·
[Compare the servers with Redis](../experiments/uring-bpf/perf/server/README.md) ·
[File layout and capacity](snapshot-format.md) ·
[Format specification](../SPEC.md#static-lsm-file) ·
[Explore the measurements](../experiments/lsm-be04efcc/results.html) ·
[Summary CSV](../experiments/lsm-be04efcc/summary.csv)

Each logical table is a single snapshot file containing one to eight
sorted runs in a log-structured merge tree (LSM). Both execution engines
use the same Rust search and one query thread. The TCP framing, admission
controller, response buffers and socket writers stay the same.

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

Supply exactly one `--table-policy` to `serve FILE`. The choice covers
every run in this file and lasts until the server closes it. The same
file can be reopened with a different policy. `lsm-build` and the wire
format have no policy field. Hash directories reject this option.

| Table policy | Index access | Candidate and value access |
| --- | --- | --- |
| `mlock` | Full-key page directory and locked mmap | Direct mapped loads from the same locked file |
| `warm` | [Locked indexes and a full-key page directory by default](#rust-index-options) | Whole buffered candidate on first use, mapped loads on repeats |
| `cold` | eBPF traversal in io_uring | Bounded key read, then a separate payload read for a nonempty hit |

Build the two userspace policies with ordinary Cargo and Linux tooling.
The commands below open the same small snapshot. Stop each server
before starting the next on the same port.

```sh
cargo build --release --locked
work=$(mktemp -d)
target/release/uring-kv lsm-build "$work/db.lsm" --tables 4 --records 1024
target/release/uring-kv serve "$work/db.lsm" --table-policy warm
target/release/uring-kv serve "$work/db.lsm" --table-policy warm --lsm-index buffered
target/release/uring-kv serve "$work/db.lsm" --table-policy mlock
```

`mlock` uses a single read-only mapping of the complete file, including
header, padding, indexes and record data. The lock covers the file size
rounded up to 4 KiB. The directory and response buffers are separate
allocations. If the lock fails the server reports the error before
listening. Check `ulimit -l` in KiB. For example, 65,536 4 KiB values
across eight equal runs need 264,228 KiB for the snapshot. With `warm`
and locked indexes they need only 1,056 KiB of locks.

For the experimental eBPF build use an x86-64 Linux development host.
Prepare the [fixture toolchain and build cache](../experiments/uring-bpf/README.md#run-it)
once with `./experiments/uring-bpf/run.sh`. It builds the matching UAPI
headers and libbpf under `target/bpf-lab`. The optional Cargo build
reuses that cache and the Rust sources for the active compiler. It
requires LLVM 22 including the BPF target, GCC, static ELF and zstd
libraries and zlib. It does no package installation or kernel setup.

```sh
cargo build --locked --release --features ebpf --target-dir target/ebpf
target/ebpf/release/uring-kv serve "$work/db.lsm" --table-policy cold
```

[Cargo's build script](../build.rs) calls [server.sh](../experiments/uring-bpf/server.sh).
It links the Rust traversal into the io_uring callback and embeds
the object in `target/ebpf/release/uring-kv`. Only `cold` needs a
kernel with `CONFIG_IO_URING_BPF_OPS`, JIT and BTF, plus permission to
load and attach the program. The [cold policy tests](../experiments/uring-bpf/perf/server/REPRODUCE.md#check-the-current-cold-policy)
verify successful attachment and permission failure in a diskless KVM guest.
Building the binary, creating a snapshot and running the client do not
attach anything. The feature
adds `cold` alongside both userspace policies. Each cold query worker attaches its own program. A missing feature or failed attachment stops
startup. The server never silently selects another policy.

In both builds, each file ring holds a registered reference to the
snapshot. The eBPF search ring registers the same file independently.
We kept ordinary read buffers and ring descriptors based on the
[registration measurements](../experiments/uring-bpf/perf/search/README.md#which-registrations-help).
The eBPF state and scratch region is shared with the program. This is
separate from registering fixed I/O buffers.

| Server output | Interpretation |
| --- | --- |
| `table_policy`, `lookup`, `fixed_file` | Explicit policy (null for hash), execution engine and snapshot registration |
| `index` | Rust LSM mode, mapped bytes, requested locked bytes, page eligibility limit and directory bytes. Null for the hash index. |
| `searches`, `index_pages`, `key_reads` | Traversals and logical search reads on either engine |
| `file_reads` | Nonempty payloads read through the file ring |
| `mapped_values` | Nonempty payloads copied from the record mapping |
| `record_reads`, `record_reuses` | Warm whole-candidate reads issued and direct probes of previously read rows |
| `direct_candidates` | Direct record probes under `mlock` |
| `whole_values` | Nonempty first-read payloads copied from the completion buffer into a response frame |
| `advice_sqes`, `advice_cqes` | Advisory **index** operations only |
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

In either build, `serve FILE --table-policy warm` is equivalent to
adding `--lsm-index locked --lsm-fences`. Choose the index mode and
the page directory independently. All warm modes leave the record
pages unlocked and use the same hybrid reader. Other table policies
and hash fixtures reject explicit index options.

| Option | Per-table behavior | Locked bytes for 65,536 keys in eight equal tables |
| --- | --- | ---: |
| `--lsm-index locked` (default) | Map and lock the complete index at startup. | 1,056 KiB |
| `--lsm-index buffered` | Read index pages into scratch buffers with `io_uring`. | 0 |
| `--lsm-index first` | Map and lock the first 4 KiB. Read other pages through the ring. | 32 KiB |
| `--lsm-index advisory --index-pages 96` | Map every index. Allow direct accesses to up to 96 pages in the whole snapshot. | 0 |

The [mapping code](../src/server/worker/mapped.rs) requires a 4 KiB
system page size and a trusted immutable file. Never modify its contents
while serving it. Truncation or a backing I/O failure can cause
[`SIGBUS`](https://man7.org/linux/man-pages/man2/mmap.2.html).
Both locked modes must successfully [lock](https://man7.org/linux/man-pages/man2/mlock.2.html)
every selected range before listening. Check `ulimit -l` and the
process's `VmLck`. This says nothing about residency of records, socket
buffers or other allocations.

**Page directory.** `--lsm-fences` is on by default for every warm
index mode. During validation the [directory](../src/server/worker/fences.rs)
saves each run's header and minimum key, plus the last full key on
each index page. A binary search on those
keys picks at most one page, even when many keys share the same prefix.
A gap between pages can still require a probe. A key outside the table
range skips it entirely. This also means `first` may lock a header page
that a lookup never needs. `fence_bytes` is the requested heap space for
the vectors and keys, excluding allocator overhead. The directory is
rebuilt on startup and uses no additional on-disk format.

Use `--no-lsm-fences` to disable the directory while keeping the
chosen index mode. For the earlier buffered baseline, pass both
`--lsm-index buffered --no-lsm-fences`. The server reports zero
`index.fence_bytes` and zero `index.locked_bytes` for that combination.

**Multiple workers.** All query workers share the same immutable
snapshot, page directory, record boundaries, locked mappings and
record mapping. The warm row bitmap uses atomic bits. Two workers can
race to read the same new record, but a successful read by either
makes later lookups eligible for mapped access. Each worker owns its
file ring, lookup state and scratch buffers.

For advisory mode, first cap the page budget at the snapshot's index
size. Divide that total across independent worker mappings, giving
any remainder to the lowest worker IDs. A zero share uses buffered
reads. Each worker decides which pages to populate and discard.
The same hot page can consume a slot in several workers. Each mapping
has its own page tables, while the file data still uses the Linux
page cache. The startup `index` describes the entire snapshot.
The final `queries[].index` reports each worker's effective policy.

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

**Warm.** On an eight-byte prefix match, the worker obtains the packed
record extent from the next index entry. For the last slot on a page
it uses the end offset saved during validation. It submits a single
logical buffered `io_uring` read for the complete header, key and
value. A short read continues into the same allocation. The worker
uses those bytes to validate and compare the full key. It copies a
matching nonempty value into a pooled reply frame when a credit is
available. It never needs a second value read or a mapped load for that
first reply.

Each valid candidate sets a bit for its own run and row, including a
valid prefix collision that led to a different candidate. A malformed
record or failed read closes the affected connection. An observed
disconnect before validation leaves the bit unset. Two concurrent first
visits may issue independent reads. On a repeat, the worker uses the
mapped bytes for comparison and any resulting value. The bitmap records
past reads. Linux can evict these unlocked pages and a later mapped
access can then stall the query worker.

For 65,536 keys in eight equal runs, 264 index pages need 2,112 bytes
of end offsets. Row history needs 8,192 bytes. `--index-pages` limits
only the advisory index. The worker can read a whole candidate even
when its key fails the full comparison. With large values and frequent
prefix collisions this can be significant.

**Mlock.** All probes use the locked mapping. There is no row bitmap
or record read buffer. The directory keeps the minimum and full page
maxima and allows at most one index page per run. `index.locked_bytes`
reports the complete lock, including the indexes. `index.index_locked_bytes`
reports just the indexes. The index and record counts overlap for
this policy and must not be added together.

**History.** The [native comparison](../experiments/demand/compare/records/native/README.md)
explains why we chose hybrid first reads. The old `--lsm-records`
selector, `reuse`, unguarded direct access and the `MADV_RANDOM`
controls are in the [experiment archive](../experiments/demand/compare/REPRODUCE.md#native-record-comparison).
The measurements used unlocked record mappings. They do not measure
the new fully locked policy.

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

The [hash example](../DESIGN.md#one-connection-two-gets) sends GETs
for keys 783 and 4096 on one socket. Use the same 4,096 keys with
4 KiB values and build four sorted tables. Each has 1,024 records.
Table zero holds keys 0, 4, 8 and so on. Table three holds 3, 7, 11
and so on. The table header leaves room for 254 entries on page zero.
The last two entries land on page four.

With `--table-policy warm`, the directory routes key 783 to page zero
of each run. Those four pages are locked. Key 4096 exceeds every run's
maximum, so it visits no pages. On a fresh server the two GETs together
require **one file read**, the 4,112-byte record for 783. A repeat
can use the mapped record.

To see dependent index reads on the same fixture, start with
`--table-policy warm --lsm-index buffered --no-lsm-fences`.

| GET | Index pages read per table, in order | Whole record reads | Reply |
| --- | --- | ---: | --- |
| 783 | Page 0 in each of the four tables | 1 | 4,096-byte value |
| 4096 | Pages 0, 3, 4 in each of the four tables | 0 | Miss |

For key 783 the first page of every table covers the target. The
worker searches within each page without further index I/O. In the
fourth table it finds a matching prefix and reads the entire 4,112-byte
record. It checks the full key and copies the value from that buffer.
Key 4096 falls above the range of every page it
visits. The worker rules out all four tables before replying.

That makes **16 index reads and one whole-record read for two GETs**.
A later GET for 783 still reads four index pages but can use mapped
record bytes. With `cold`, these same two GETs take 18 reads including
one key and one payload. With `mlock` neither GET submits a file read.
With buffered indexes and no directory both searches can have their
first read outstanding together. A completion identifies a search slot and the
worker chooses its next read. Several independent reads can enter
the kernel in one submission. The [live test](../src/server/live/lsm_lookup.rs)
checks these counts and the return of both admission slots.

## Why the work is bounded

The [reader](../lsm-reader/src/lib.rs) is a small `no_std` crate.
It neither allocates memory nor opens files. The caller supplies
the same key and scratch buffers on each resumption. The result is
a page or record read request, a value location, a miss, a tombstone
or a corruption error. The [worker](../src/server/worker/runs.rs)
holds a reusable index page per active traversal. Each warm lookup can
also hold one whole record, including while waiting for a reply buffer.
The number of simultaneous candidate buffers cannot exceed the file
ring depth. Each needs at most `264 + max_value` bytes. These buffers
grow on demand and are separate from the `--outbound` response budget.

* A table holds at most 1,048,575 records. After page zero there are
  at most 4,096 pages to binary search. This requires at most 13 more
  pages, for a total of 14.
* A discarded page costs at most two edge comparisons. The one page
  that can contain a match takes at most two edge comparisons and
  eight interior comparisons. Even if every prefix collides, that
  gives at most `13 × 2 + 10 = 36` full-key probes per table.
* Eight tables therefore bound a lookup to 400 logical search reads
  and at most one separate payload read. With warm records, every
  new prefix collision can read a complete candidate, even if the
  full key will disqualify it. Failed advice, short reads and interrupts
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
counted separately. Under `warm` a successful whole read contributes
the complete record length to `file_bytes` even when a prefix collision
rejects the candidate. Mapped bytes are excluded. Under `cold` the
search ring counts index and key reads separately from payload I/O.

### Reproduce

The [experiment archive](../experiments/lsm-be04efcc/README.md) includes exact commands,
raw measurements, paired changes within each seed and a replay script.
For the historical split reads build the [archived baseline](../experiments/demand/compare/REPRODUCE.md#native-record-comparison)
and omit `--table-policy` when passing that older executable to the
script. For current code choose a policy. The driver applies it only
to LSM files. Use `--cache warm` with `mlock` and size the fixture for
the available lock budget. With `--table-policy warm`, the locked indexes
remain resident even when `--cache evicted` requests eviction of the data.
For a fresh run on the same CPU layout, allow about 1.4 GiB of disk
space for temporary fixtures.

```sh
cargo build --release --locked
python3 scripts/lsm_baseline.py --binary target/release/uring-kv \
    --table-policy warm --receiver-cpu 0 --query-cpus 2 --writer-cpus 4,6,8 \
    --out target/lsm-results
python3 scripts/tune_report.py target/lsm-results hash \
    --medians-csv target/lsm-results/medians.csv \
    --csv target/lsm-results/paired.csv
```

Give the runner all three CPU options within the allowed set. Leave
enough physical cores for the generators. Use `--generators` to change
their count. For a short check, add `--connections 128 --records 4096
--pairs 1` to the driver and use a separate output directory.
Completed trials are verified and reused when the same command resumes.
