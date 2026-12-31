# Direct mmap on the native Rust server

**Direct mmap was competitive when the file was warm. A cold record
could hold up unrelated hot requests.** At 32 connections with every
target cold, direct mmap missed the 2 ms deadline on 92.35% of GETs.
Hybrid missed it on 5.05% and the former `reuse` policy on 6.86%.
The main difference on this host was whether the query thread waited
for storage.

[Explore the offline report](report.html) · [Warm traffic](warm/summary.csv) ·
[Storage trials](storage/summary.csv) · [Rare cold reads](rare/summary.csv) ·
[Reproduce](../../REPRODUCE.md#native-record-comparison)

| Reader | How the first GET accesses a record | Subsequent GETs |
| --- | --- | --- |
| Direct mmap | Load the key and copy the value through the mapping | Same |
| Direct + random | Direct mmap with `MADV_RANDOM` set on the record mapping at startup | Same |
| Hybrid | One buffered `io_uring` read of all 4,112 bytes. Serve the first reply from that buffer | Use mmap |
| Reuse (archived default) | One `MADV_POPULATE_READ` operation through `io_uring`. Use the mapping on completion | Use mmap |

Direct mmap uses the normal file page cache. The word “direct” here
refers to touching the mapping without first requesting population.
No arm uses `O_DIRECT`. All read and validate the full key, then
copy the value into a response frame. The hybrid is limited to this
fixed-size, unique-prefix fixture.

## Does a cold lookup delay another client?

**Yes.** Client A sends one GET for a new record. Client B requests
a previously mapped record on its own TCP connection a median 22 µs
later. We vary whether A's pages start cached or cold. B's pages are
always resident. The table shows B's response latency, measured from
B's own TCP write, across 12,288 pairs per condition per reader.

| Reader | B p99 with warm A | B p50 with cold A | B p99 with cold A | B finished first with cold A |
| --- | ---: | ---: | ---: | ---: |
| Direct mmap | 80 µs | 223 µs | 703 µs | 5.01% |
| Direct + random | 97 µs | 220 µs | 653 µs | 4.67% |
| Hybrid | 82 µs | 48 µs | 165 µs | 99.79% |
| Reuse | 108 µs | 55 µs | 260 µs | 99.94% |

The direct worker incurred 23,294 major faults with A cold. The query
worker had zero in the hybrid and reuse runs. Reuse still recorded
23,294 major faults across the whole server process. Its population
work can wait on other threads while the query worker serves B.
The client measures reply order. It cannot identify the exact order
in which the server dequeued the two GETs.

## What happens as more connections hit storage?

The [first-pass data](storage/summary.csv) include 12,288 first
visits per reader and connection count across 12 key orders.
Each row shows **median / p99 in
milliseconds**, followed by the share over 2 ms. One GET per connection
is issued in each burst. The connection count caps simultaneous work.
Requests take time to issue and replies can arrive during the send loop.

| Connections | Direct mmap | Hybrid | Reuse |
| ---: | ---: | ---: | ---: |
| 1 | 0.243 / 0.700 · 0.20% | 0.162 / 0.536 · 0.13% | 0.280 / 0.893 · 0.24% |
| 8 | 1.406 / 3.518 · 9.07% | 0.220 / 0.898 · 0.40% | 0.354 / 1.789 · 0.92% |
| 32 | 5.430 / 25.433 · 92.35% | 0.317 / 5.495 · 5.05% | 0.885 / 14.874 · 6.86% |

**Matching read volume.** At 32 connections direct mmap averaged
20.23 KiB of server reads per GET. `MADV_RANDOM` brought it down
to 8 KiB, equal to hybrid. Direct + random still took a median
5.468 ms and missed 92.50% of deadlines. Its query worker took 24,576
major faults, exactly two per cold record. This control supports
blocking and lost concurrency as explanations beyond excess read-ahead.

**Early stalls.** The first half of each 32-connection sweep contained
all 621 late hybrid replies and all 843 late `reuse` replies. In the
second half their p99s fell to 0.765 and 1.327 ms. Direct mmap still
had a 6.342 ms p99 and missed 92.61% of deadlines in the second half.
Every record in both halves was cold at issue. We have not isolated
why the first bursts were slower. All headline numbers include them.

## How often can we afford a cold record?

With only four cold records per 1,024 GETs, **508 of 32,640 hot requests**
missed the 2 ms deadline on direct mmap. The client issued 503 of
those 508 while an earlier cold GET in that burst was still outstanding.
Hybrid had zero late hot requests. Direct mmap had 29 late cold requests
and hybrid had 22. Most of the extra late replies came from other
clients waiting for hot records.

The [confirmation run](rare/summary.csv) used 32 fresh key orders and
32 connections. Each row covers 32,768 timed replies per reader.
Both pages of each hot record were already mapped. Hot p99 excludes
the cold requests themselves. Late percentages count **all** replies.
The [last column](rare/pairs.csv) counts key orders where hybrid's
p99 over all replies was lower than direct mmap's.

| Cold per 1,024 | Cold share | Direct hot p99 | Hybrid hot p99 | Direct late | Hybrid late | Hybrid lower p99 |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 0 | 0% | 146 µs | 253 µs | 0% | 0.098% | 16 / 32 |
| 1 | 0.10% | 844 µs | 241 µs | 0.363% | 0.003% | 26 / 32 |
| 2 | 0.20% | 1,290 µs | 148 µs | 0.742% | 0.034% | 31 / 32 |
| 4 | 0.39% | 2,423 µs | 115 µs | 1.639% | 0.067% | 32 / 32 |
| 8 | 0.78% | 3,479 µs | 406 µs | 2.069% | 0.226% | 32 / 32 |
| 16 | 1.56% | 3,357 µs | 213 µs | 2.551% | 0.165% | 32 / 32 |

When all records were hot, the median response took about 27 µs
for either reader. The 16–16 split on p99 shows why a single
pooled percentile can overstate the advantage of one reader.

The [first 12 key orders](storage/summary.csv) included the default
reader and a read-ahead control. With the same four cold records per
1,024 and repeated hot keys, hot p99 was 3,198 µs for direct mmap,
296 µs for hybrid and 258 µs for `reuse`. When the hot records were
cached but had never been requested, those numbers were 1,386, 311
and 547 µs. The fraction at which p99 exceeds 2 ms depends on access
history, request ordering and the time the device takes to respond.
These measurements do not establish a universal cache hit threshold.

**Adoption.** The [current policies](../../../../../docs/lsm.md#choose-the-lsm-reader)
use hybrid for `warm` tables. Direct mapped reads on first use require
`mlock` of the entire snapshot. These experiments measured unlocked
direct reads, so their cold results cannot be applied to the fully
locked policy. `reuse` and random advice remain reproducible in the
[archived binary](../../REPRODUCE.md#native-record-comparison). The
current implementation handles variable record sizes and collisions.
Reclaim of previously visited rows remains a risk with `warm`.

## What did direct mmap buy us on warm traffic?

[144 native TCP trials](warm/trials.csv) replayed 48 schedules and
verified 77,968,745 replies. The file started resident in the Linux
page cache. The client deadline was 2 ms.

Cells give **timely GETs/s · answer p99 in µs** for the second
two-second window. These are [separate reader medians](warm/summary.csv)
over 12 runs. The last column is the direct reader's median share of
scheduled demand served on time.

| Index | Mean offered/s | Direct mmap | Hybrid | Reuse | Direct coverage |
| --- | ---: | ---: | ---: | ---: | ---: |
| Buffered | 20k | 17,958 · 640 | 18,116 · 727 | 17,536 · 989 | 92.1% |
| Buffered | 200k | 48,169 · 1,798 | 48,546 · 1,765 | 43,866 · 1,661 | 24.4% |
| Locked + directory | 200k | 165,796 · 138 | 165,424 · 139 | 166,876 · 142 | 84.8% |
| Locked + directory | 700k | 330,355 · 129 | 330,064 · 132 | 330,329 · 132 | 48.0% |

At 700k offered with the locked index, direct mmap beat `reuse` on
both startup measures in all 12 matched schedules. The median
[within-schedule change](warm/pairs.csv) was **+6.62%** timely replies
and **−292 µs** p99. Against hybrid it was +0.63% and −5 µs. Later,
the throughput changes were +0.01% and +0.02% respectively. The
generator skipped 51.4% of offers for direct mmap in that later
window because it was over 50 µs behind. These are system-level
results under backpressure. They do not establish server capacity.

With the then-default buffered index at 200k offered, direct mmap served
10.0% more on time than `reuse` in the later window, with p99 higher
by 147 µs. Against hybrid, direct mmap served 1.0% fewer on time
with p99 higher by 29 µs. At the lighter 20k load, direct mmap reduced
p99 relative to both readers. Median paired differences can differ
from differences between the table's separate medians.

The earlier [record-only microbenchmark](../hybrid/README.md#where-the-second-lookup-pays)
measured the cost of a known record on a warm file. The native TCP
experiment includes search, scheduling, admission and networking.
The workload generator and client window also limit the rates. A
saving on the first mapped load can have little effect on end-to-end
throughput once repeated hits dominate.

## How to read these measurements

The host ran the native Rust server and a native TCP client on Linux
7.3.0-27, one benchmark at a time. Both used a Ryzen 9 5900HX with
eight cores and SMT, a local ext4 file on NVMe, 4 KiB pages and
128 KiB of block-device read-ahead. None of these tests use KVM, eBPF or
hardware performance counters. The file holds 65,536 numeric keys
in eight interleaved sorted tables. Every hit has an eight-byte
record header, an eight-byte key and 4 KiB of value bytes. Each
4,112-byte record spans two pages.

[One experimental server build](../../direct.patch) handles all
readers. The locked configuration has a full-key directory and
264 locked index pages. Record mappings remain unlocked. The experiment used a temporary build. The receiver runs on CPU 0, the
query worker on CPU 2 and the three writers on CPUs 4, 6 and 8.

### Warm demand

The [warm trials](warm/trials.csv) use 128 persistent TCP connections
and six generator threads. About 5% of keys are deliberately absent
from the database. This is a logical miss. The storage trials below
use only existing keys and vary whether their pages are in RAM.
The warm server uses a 700 µs admission target.
Each of 12 arrival schedules runs once per
reader and index/load combination, with balanced order. We verify
each 1 ms arrival bin against the earlier combined Poisson and burst
schedules. All 66,057 file pages start in cache. Each server starts
with a fresh record mapping and empty row history.

A timely reply is a correct hit or miss within 2 ms of scheduled
arrival. Answer p99 includes verified late replies. Skips, client
backpressure and server drops lower coverage. They have no reply
latency. The first and second two-second windows have different mixes
of new and repeated hits. Neither isolates a single access type.

### Controlled storage misses

Each [storage trial](storage/trials.csv) uses a fresh server, a
locked index and a private immutable test file. Each schedule picks
one target from the middle of every 64-row region, then shuffles the
1,024 targets. Each seed uses the same order for all readers and cold
fractions. To raise the cold fraction we add records from one fixed
random ordering of the targets. This spacing isolates the selected
records from each other's read-ahead. The results apply to scattered
requests. Sequential scans and sustained memory pressure were outside
this test.

The [controller](../../native_storage.py) warms the file and sends
full-size replies on every connection using a sacrificial key. It
evicts a separate 40-page region around each cold record using
`POSIX_FADV_DONTNEED` on the private file only. It checks present
entries in the server's record mapping via `/proc/PID/pagemap`.
The [client](../native_bursts.rs) uses `mincore` on a separate view
before every burst. Both pages of every designated cold target
must be absent. Both pages of every hot target must be resident.
The device's own caches may still hold those bytes.

For first visits all test records start unmapped. In the repeat
case, the client has already requested every hot target twice.
Both of its pages must be mapped before timing. The rare cold targets
are still first visits. There is no forced reclamation of previously
seen rows. After a successful first visit both reuse policies can
block on a later access if the OS reclaims a page.

The sender on CPU 10 writes one GET per TCP connection. A separate
reader on CPU 12 polls for ready replies, then checks the
ID, status, length and all value bytes. Each request is timed from
the start of its write through the last reply byte. When several
sockets are ready in one poll, the reader checks them in connection
order. This can favor the first request in a close finish. The next burst
starts after every reply. The 50 ms server admission target allows
us to observe stalls beyond 2 ms. The client counts replies above
2 ms as late. This closed-loop test isolates latency at the selected
concurrency. It cannot predict throughput at a fixed arrival rate.

Pooled p99 uses the nearest rank of all recorded replies in that
condition. [Paired results](storage/pairs.csv) give the median
within-seed change from each reference to direct mmap. Active
microseconds per GET sum each burst from the first write through the
last reply and divide by request count. Verification and between-burst
gaps are excluded. The server's `/proc/PID/io` read bytes and query
thread's major faults are sampled around each sweep. Read bytes
include any file read-ahead charged to the server.
