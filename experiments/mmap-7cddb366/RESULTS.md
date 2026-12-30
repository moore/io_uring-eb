# What happens if we map just the LSM index?

**Keep the asynchronous reader in the server. Use mmap as a warm-index reference for a future kernel traversal.** At 128 streams with 4,096 keys, mapping raised one-table throughput from 187k to 343k on-time GET/s and eight-table throughput from 103k to 358k. Redis delivered 306k. The prototype runs the search in Rust in user space. The production reader and the database format are unchanged.

The cost appears when a mapped page is missing. The query thread can stop inside a memory access. The receiver and socket writers have their own threads, but a new lookup on another connection still needs that single query thread. We measured the effect directly.

[Explore the warm rates and individual fault probes offline](results.html) · [Get the standalone experiment patch](mapped.patch) · [Audit the measurements](REPLAY.md)

## One cold lookup can hold up another client

A client sent a miss that searches every table. Immediately afterwards a second connection asked for a hot key in the first table. We varied only which later index pages were resident. The following latencies belong to the **hot GET on the second connection**. Each row covers 100 repetitions on the same 65,536-key file layout.

| State before the pair | Reader | Hot p50 µs | Hot p99 µs | Hot over 2 ms | Cold or control miss p50 µs | Query major faults, median |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| Search path already touched | Ring | 64 | 919 | 0/100 | 148 | 0 |
| Search path already touched | Mapped | 45 | 284 | 1/100 | 65 | 0 |
| Resident, first touch | Ring | 61 | 172 | 0/100 | 148 | 0 |
| Resident, first touch | Mapped | 100 | 1,724 | 0/100 | 119 | 0 |
| One index page missing | Ring | 62 | 1,679 | 0/100 | 802 | 0 |
| One index page missing | Mapped | 245 | 949 | 0/100 | 298 | 1 |
| Seven indexes cold | **Ring** | **63** | **528** | **1/100** | **3,348** | **0** |
| Seven indexes cold | **Mapped** | **3,133** | **6,507** | **100/100** | **3,374** | **14** |

The cold miss took about 3.35 ms either way. Both servers fetched exactly 946,176 bytes from storage in every seven-index probe. The difference was **what else could run during the wait**. With io_uring the hot client got its answer first in all 100 pairs. With mapping, even the fastest hot reply took 2.83 ms. The two sends started a median 19.5 µs apart in both modes.

The control with both requests pipelined in the same TCP write reproduced the effect. The hot GET took 81.5 µs at the median with io_uring and 3,443 µs with mapping. Again the hot GET missed its deadline in 1 of 100 ring trials and 100 of 100 mapped trials.

A **single** missing page had a smaller effect. The mapped query thread took one major fault and the server fetched exactly 4 KiB. In this case even the cold miss itself was faster at the median with mapping. The hot client paid for that wait but usually still met its budget. With all pages already resident, first touch of the later mappings caused a median of 22 minor faults across the two-connection pair, compared with zero on the primed path. Both resident controls recorded zero storage reads. Occasional slow samples also occurred without storage traffic. The seven-index case showed the clearest separation across the whole distribution.

### How we caused a fault without making the hot lookup cold

The server validates the file before listening, which warms the page cache. For each pair we started a fresh process on a disposable, byte-identical copy of the 65,536-key eight-table fixture. We issued 24 sequential successful GETs for key 0. This key is the first entry in table one. We checked that its entire index and both pages containing its record stayed resident.

We then sent a lookup for missing key 65,536, immediately followed by a GET for key 0. The miss has to search all eight tables. It touches six of each table's 33 pages, so seven cold indexes imply **42 initially cold page visits** out of 48 total. Readahead can bring in several pages per fault. The number of major faults can therefore be lower than the number of pages fetched.

Each of the two readers ran 100 randomized blocks for each residency state and each socket arrangement, for 1,600 pairs in total. Only the primed control had already exercised the missing key. First touch left the later indexes resident without having searched them in that process. The cold cases started from the same first-touch state and evicted either the first page of table two or all index pages in tables two through eight. The probe never flushed the system cache. Linux can ignore the eviction advice. We checked all 264 index pages with a separate observation mapping, then checked them again immediately before sending. Residency is a snapshot. [Linux file advice](https://man7.org/linux/man-pages/man2/posix_fadvise.2.html) [Linux mincore](https://man7.org/linux/man-pages/man2/mincore.2.html)

With two TCP streams the client issued two consecutive writes. Different connections used different socket writers. Their arrivals are free to interleave, so the one-stream control sent both frames in a single write with the miss first. The probe measured each complete response from its own send, checked the ID, status and bytes, and waited for both replies even after the 2 ms budget. Coalesced frames share a receive timestamp. When both sockets first showed readiness together we recorded a tie. The measurements include client timing, wake-ups and loopback overhead. Probe percentiles use 100 samples per row, with the median of the middle pair and nearest-rank p95 and p99. These counts describe a forced sequence. Production miss probabilities would require a representative workload.

## What the proxy measures

Both paths run the existing [Rust search](../../lsm-reader/src/lib.rs) in the server's single query thread. They use the same immutable database, table order, 8-byte prefix, offset checks, full-key comparisons and tombstone handling. Only the delivery of index pages changes.

- **Ring** asks io_uring for a 4 KiB page, yields the search, then resumes it on completion. Other searches can run in the meantime. This is the control in the same experimental executable.
- **Mapped** opens one private, read-only mapping for each table's page-aligned index. The search borrows the requested page directly and keeps going until it resolves the lookup or needs a full key. It retains a page offset across key reads. It never maps record data in the server. There is no prefaulting, pinning or replacement algorithm.
- **Mapped + copy** runs the same loop but copies each requested page to the ordinary 4 KiB scratch buffer.
- **One NOP + mapped** submits one no-op per search through the file ring. The worker begins that search when its completion arrives. This charges one asynchronous round trip per search, which can be batched with other work. The NOP itself performs no search. [Linux io_uring NOP](https://man7.org/linux/man-pages/man3/io_uring_prep_nop.3.html)

A hit still normally takes one 264-byte candidate read and one 4 KiB value read through io_uring. With 95% hits, that is 1.90 reads per completed GET. A real kernel implementation might move candidate comparisons too. It would also have to provide legal access to file pages, handle waits and failures, and satisfy the verifier. This experiment measures what removing a handoff per page is worth in the current server. It cannot predict helper, verification, scheduling or execution costs for a particular kernel design. [Linux BPF verifier](https://docs.kernel.org/bpf/verifier.html)

## Warm throughput at 128 connections

Each cell gives **on-time GET/s and answer p99 in µs**. Both numbers are medians across five runs. The offered ceiling was 700,000 GET/s with 5% nominal misses and a 2 ms client deadline. The value size was always 4 KiB.

| Reader | 4,096 keys | 65,536 keys |
| --- | ---: | ---: |
| Redis 8.0.5 | 305,698 / 1,719 | 270,042 / 1,704 |
| Stock hash | 359,308 / 268 | 360,984 / 282 |
| Stock, 1 table | 190,840 / 851 | 104,674 / 944 |
| Ring, 1 table | 187,104 / 950 | 113,604 / 882 |
| **Mapped, 1 table** | **342,544 / 308** | **354,072 / 717** |
| One NOP + mapped, 1 table | 360,346 / 362 | 341,184 / 783 |
| Stock, 8 tables | 102,678 / 1,233 | 38,332 / 1,501 |
| Ring, 8 tables | 103,428 / 806 | 36,816 / 1,518 |
| **Mapped, 8 tables** | **357,556 / 586** | **296,544 / 880** |
| One NOP + mapped, 8 tables | 357,431 / 721 | 295,426 / 917 |

At this offered ceiling the mapped reader beat Redis on timely throughput in all five paired seeds for each of the four layouts. The smallest win was about 1% for eight large tables. This is a result for these warm, read-only fixtures, loopback and this client. Different table counts also change the number of rows in each table. The two small mapped layouts both put the writers near full CPU, so the eight-table result alone does not imply extra tables help.

## Where the gain comes from

The stock and experimental ring controls already read from the Linux page cache. Across all 319 warm runs we observed zero server storage bytes during the monitored interval and zero major faults in the Rust query thread during the CPU sample. A cached read still has a submission, a buffer, a copy into that buffer, a completion and a resumed search.

| Keys | Tables | Index pages per GET | File reads, ring → mapped | Ring submit calls, ring → mapped | Average writer CPU, ring → mapped |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 4,096 | 1 | 4.17 | 6.07 → 1.90 | 0.35 → 0.73 | 56% → 98% |
| 4,096 | 8 | 9.36 | 11.26 → 1.90 | 0.86 → 0.46 | 32% → 97% |
| 65,536 | 1 | 8.06 | 9.96 → 1.90 | 0.73 → 0.34 | 38% → 97% |
| 65,536 | 8 | 24.06 | 25.96 → 1.90 | 7.28 → 0.14 | 14% → 77% |

The index column uses the ring control. Direct mapping changed its median by at most 0.01 page per GET. The last row cuts file bytes copied into io_uring read buffers from roughly 102,699 to 4,142 per GET. Submit calls are counted by the file ring's flush loop and can carry many requests. In the smallest one-table case the faster reader actually **increased** submit calls per GET. Counting kernel entries alone would miss the main effect.

### How much is the 4 KiB copy worth?

| Keys | Tables | Earlier RAM copy | Mapped + copy | Direct mapping | Direct / mapped copy, paired |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 4,096 | 1 | 356,322 | 360,268 | 342,544 | 0.95× |
| 4,096 | 8 | 300,104 | 324,654 | 357,556 | 1.10× |
| 65,536 | 1 | 274,371 | 338,672 | 354,072 | 1.05× |
| 65,536 | 8 | 174,443 | 225,134 | 296,544 | 1.35× |

The [earlier control](../redis-why-7cddb366/RESULTS.md) preloaded the entire file, copied index pages and delivered them as local completions. We reran it alongside the other variants. The two mapped modes give the closer comparison because both advance inline. They differ in scratch allocation, page copying and how a page is recovered after a candidate read. Direct access gained little on the short one-table path and won all five pairs on the larger eight-table path. The latter avoided copying about 96 KiB of index buffers per GET.

One NOP per entire search retained most of the throughput at 128 streams, even for the deeper traversal. Client and writer limits can hide that operation. The comparison supports testing one asynchronous submission per search. It gives no reason to add a NOP to the server.

## Changing the connection count

The smaller fixture used the same 700,000 GET/s aggregate ceiling at every connection count. Each cell again gives the median on-time rate and answer p99 in µs.

| Streams | Redis | Ring 1 | Mapped 1 | Ring 8 | Mapped 8 |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 8 | 258,209 / 641 | 200,240 / 562 | 494,532 / 311 | 108,488 / 834 | 406,100 / 387 |
| 128 | 305,698 / 1,719 | 187,104 / 950 | 342,544 / 308 | 103,428 / 806 | 357,556 / 586 |
| 4,000 | 219,868 / 3,693 | 184,380 / 1,986 | 305,202 / 96 | 103,682 / 2,419 | 302,669 / 531 |

The small one-table mapped reader's 96 µs p99 at 4,000 streams occurred with **305,202 GET/s actually sent**. Only about 0.001% of sends were silent. The generator threads were scheduled almost continuously, including their own polling. The figures say little about latency at 700,000 actual sends per second. The corresponding eight-table p99 was also less consistent, from 232 µs to 2,625 µs.

At 4,000 streams the ring control with one table got about 196,048 sends/s and left 5.22% without a reply. Its p99 from the first write was 674 µs, compared with 1,986 µs including client pacing. Redis received about 232,334 sends/s, replied to every one and returned 5.13% of answers late. These are different populations, even with the same offered ceiling. Each metric is a separate median.

## How much of the large-table result is client feedback?

The slowest stock eight-table run on 65,536 keys returned only 1,650 timely GET/s. The client sent 1,848.5/s and the query thread used only about 10% of a CPU. The stock median of 38,332/s includes that run. The same-binary ring control also varied widely. Once deadline misses cause the client to back off, a low offered-to-sent ratio can hide the reader's capacity.

To check this we repeated the large eight-table case with six additional paired seeds, shuffling reader and deadline within each block. The server target stayed at 700 µs. We varied only the reader and client deadline.

| Client deadline | Ring GET/s, median and range | Mapped GET/s, median and range | Paired mapped / ring |
| --- | ---: | ---: | ---: |
| 2 ms | 38,284 (9,131–41,179) | 296,120 (246,403–311,215) | 7.70× |
| 10 ms | 48,900 (48,437–49,928) | 313,470 (301,007–323,874) | 6.37× |

The 2 ms policy amplified the difference. With the looser deadline, the ring reader reached 99% query CPU and varied much less, yet the mapped reader remained ahead by **6.15× to 6.69×** in all six pairs. The 10 ms control changes both which replies qualify and the behavior of the sender. The 2 ms numbers remain the comparison for the original workload.

## What happens at a lower offered rate?

A separate check offered 20,000 GET/s over 128 streams on the larger fixture. We ran the same five seeds with 2 ms and 10 ms client deadlines. Each cell gives **actual sends/s, answer p50 and p99 in µs**.

| Reader | 2 ms deadline | 10 ms deadline |
| --- | ---: | ---: |
| Redis | 19,595 / 54 / 1,123 | 20,000 / 52 / 780 |
| Ring, 1 table | 18,415 / 60 / 1,761 | 18,862 / 60 / 7,599 |
| Mapped, 1 table | 18,914 / 49 / 1,774 | 19,874 / 48 / 1,765 |
| Ring, 8 tables | 18,854 / 100 / 1,298 | 19,219 / 94 / 6,628 |
| Mapped, 8 tables | 19,034 / 49 / 1,490 | 20,000 / 48 / 246 |

Mapping helped the median, especially for eight tables. The tails varied. For example, mapped eight-table p99 at the 10 ms deadline ranged from 164 to 8,599 µs. At that deadline the eight-table ring reader's p99 measured from the first write was 956 µs, compared with 6,628 µs from submission including pacing. Equal offered rates did not force identical actual send rates. This test gives no consistent low-load p99 advantage that we can attribute to mapping alone.

## An index-only check

We also sent only the key immediately above the largest key, with 128 streams, 4,096 stored keys and a 1,000,000 GET/s ceiling. The query visits five pages in a single table, or two pages in each of eight tables. It needs no candidate or value reads. Its reply is just a header.

| Reader | 1 table, on-time GET/s | 8 tables, on-time GET/s | 8 tables, p99 µs |
| --- | ---: | ---: | ---: |
| Ring | 273,608 | 85,262 | 809 |
| Mapped | 423,577 | 423,093 | 293 |
| One NOP + mapped | 421,318 | 423,898 | 269 |
| Redis | 355,640 | 355,640 | 1,774 |

The eight-table reader went from 16 file operations per GET to zero. The NOP mode added almost one ring submit call per GET. In that mode the query thread spent about 16% of a core in the kernel, up from roughly zero with direct mapping, yet throughput stayed around 423k. This is an example of an operation costing CPU without limiting throughput. Redis has a single result repeated for reference. This deliberately repetitive negative lookup is a diagnostic, and other miss distributions can take other paths.

## What to ask of a kernel implementation

There are two separate targets for the eventual in-kernel lookup.

1. On resident data, handle successive index comparisons without returning each page to the Rust worker. Compare against both the mapped and one-NOP references at equal offered load and at saturation. Preserve exact key and tombstone semantics.
2. On a missing page, allow independent requests to proceed while storage catches up. A kernel path could arrange an asynchronous read and continue the lookup later, or hand the unresolved search back to the existing asynchronous reader. The key test is the hot client's latency during that wait.

Moving the search into the kernel alone guarantees neither property. The first benchmark tests saved per-page work. The second tests whether a slow lookup delays everyone else. Until an implementation can meet both, use the existing reader as the baseline and keep the mapped path in this experiment.

## Test conditions and limits

- **Machine.** Ryzen 9 5900HX, 8 physical cores, 16 logical CPUs, Linux 7.0.0-44-generic, 4 KiB pages, ext4 on local NVMe. The servers and generators ran on the same host over TCP loopback. Live io_uring and TCP runs used the regular account outside the restricted command sandbox. The recorded account had no effective Linux capabilities. CPU 0 received requests, CPU 2 ran the Rust query worker, and CPUs 4, 6 and 8 ran socket writers. Redis used CPU 2 for its command thread and the other four server CPUs for I/O. Six generator threads ran on 10, 12, 14, 11, 13 and 15, the two hardware threads on each remaining core. CPU utilization includes polling.
- **Data.** All backends used identical numeric 8-byte big-endian keys and 4,096-byte values. The fixture check decoded every table, compared every key and payload against the hash fixture supplied to Redis and recorded ordered digests. Index sizes were 68 and 96 KiB for the smaller database and 1,028 and 1,056 KiB for the larger one, for one and eight tables respectively. The largest index is still small. No warm result implies that a much larger working set will remain resident. Equal prefixes, binary keys up to 256 bytes, tombstones, empty hits, page boundaries and fragmented TCP input were exercised separately in the live correctness tests.
- **Clients.** One persistent TCP stream per virtual client. Clients could batch only their own requests, with a maximum of 16 live per stream. The Redis adapter used RESP2 GET and tracked ordered replies, including expired requests. The same adaptive client selected keys, paced sends, verified whole payloads and classified deadlines. The seeded key sequence is deterministic per stream. The two servers can process different lengths of it. The Rust server retained its 700 µs mean admission target.
- **Timing.** Each warm trial started a fresh server and used a 2 s warm-up followed by a 2 s measurement at the same rate. Goodput counts verified hits and misses within the client deadline, including client pacing time. Answer p99 includes all verified replies, even late ones. Silent requests have no answer latency. Late percentages use verified answers as their denominator. Silent percentages use sent requests. Send rates can fall below the nominal offered ceiling. Each table reports the median of individual runs or their p99s, never a pooled warm percentile. The overview divides median rates. Paired ratios match by seed before taking the median. With five or six repetitions, small differences are descriptive.
- **Counters.** File operations and bytes cover both phases, divided by completed GETs. We took service-thread CPU and fault snapshots about 100 ms inside each end of the measured phase. We sampled process storage bytes from just before client startup through the latter snapshot. A zero storage delta is evidence for a warm run over that interval. Kernel counters distinguish storage traffic from buffered reads, and minor from major faults. [Linux process I/O counters](https://man7.org/linux/man-pages/man5/proc_pid_io.5.html) [Linux thread status counters](https://man7.org/linux/man-pages/man5/proc_pid_stat.5.html)
- **Scope.** The patch assumes privately generated snapshots that stay immutable while mapped. It offers no recovery if a mapping becomes invalid. Truncating a backing file can produce SIGBUS on access. [Linux mmap](https://man7.org/linux/man-pages/man2/mmap.2.html)

## Reproduce and audit

[Open the offline comparison](results.html) to change workload, index size and connection count. It contains the measurements and opens without a server.

- [Warm medians and ranges](warm.csv), [within-seed comparisons](paired.csv) and [cold probe summary](cold.csv)
- [Isolated Rust patch](mapped.patch) and [replay instructions](REPLAY.md)
- [Measurement archive](measurements.zip) with the baseline snapshot, patch, control, scripts, test logs, raw trial records and integrity checks

The stock release SHA-256 starts with `7cddb366`. The isolated executable starts with `96d8de99`. All four executables, both fixture sets and the derived results were reproduced from the archive. The full digests in `host.json` identify the working tree more precisely than its parent commit. Unpack the archive in an empty directory and run `python3 -B audit.py` to recheck the raw observations and rebuild the tables and offline page. It uses local data only.
