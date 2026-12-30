# How much CPU work does the eBPF lookup add?

[Follow a single GET](walkthrough.html) · [Offline charts](results/index.html) · [Method and replay](METHOD.md) · [Medians](results/summary.csv) · [Trials](results/trials.csv) · [Raw observations](results/measurements.zip)

**The original eBPF search retires substantially more instructions. Most of that difference also appears when we compile its way of saving and resuming the search directly to x86-64.** At 16 independent lookups per batch on the eight-table file, it retires 73.5% more instructions and takes 15.4% more cycles than the normal Rust server lookup. With a single lookup it uses 27% fewer cycles, because it can drive a sequence of dependent reads in one kernel entry.

Both paths use Rust for the search and io_uring for reads. The difference is where the search runs and how it keeps track of unfinished work. The measurements cover 53,084,160 checked lookups in KVM. They include the search, file-ring work and returning an offset or miss. They exclude TCP, queueing, payload reads and sending answers.

**Follow-up experiment.** [Manually unrolling all ten comparisons](unroll/README.md) passed verification and eliminated cursor saves between comparisons on the same page. The measurements below describe the original loop and its bounded variants. [See how the unrolled implementation performs over TCP](../unrolled/README.md).

## Three different counts

| What varies | What it means |
| --- | --- |
| Tables in the file | The same 4,096 records live in one sorted table or eight linked tables of 512 records each. A miss searches all tables. |
| Lookups per batch | The worker processes this many independent GETs together. Each has its own key, buffers and result. |
| Comparisons per step | How many entries **one lookup** can check on **one already-read page** before returning from the search function. A read or final answer ends a step early. |

For example, with [the numeric fixture](../../../../src/lsm.rs#L145-L162), key 0 is in the first table and key 7 is in the eighth. A batch of four lookups could search for keys 0, 7, 11 and 27 together. The file still contains eight tables.

## Follow the implementation

1. At startup [the server adapter](../bpf.rs#L36-L64) creates a dedicated search ring. [Ring setup](../../ring.h#L23-L75) registers memory for the request slots and attaches a program to the ring's `loop_step` callback. The [build](../../program.sh) links a C ring adapter and the Rust search into a single eBPF object. The kernel verifies and JIT-compiles it when it is loaded.
2. For each ready group [the worker](../bpf.rs#L66-L82) passes up to 16 keys to the [userspace bridge](../bridge.c#L83-L112), which fills one slot per key and calls `io_uring_enter` once. The calling query thread runs the kernel work. There is no extra eBPF thread.
3. Each time [the kernel callback](../../loop.bpf.c#L35-L102) runs, it starts a slot or consumes a read completion. A tag identifies both the slot and the read number. The callback passes that slot to [the Rust decision function](../../search.rs#L37-L101).
4. The function asks for a page or a candidate record, or finishes with a hit, miss, tombstone or error. The [original version](previous.patch) could also return `COMPARE` to keep searching this page. The [I/O code](../../loop.bpf.c#L97-L159) submits ready reads together. There is at most one outstanding read per lookup. While one waits, another slot can progress.
5. In the grouped benchmark the syscall returns when every search is done. [The server](../bpf.rs#L82-L121) handles misses and tombstones, queues the hit payloads on its existing file ring and passes results to the writers.

## Why the cursor matters

[Step through GET 4](walkthrough.html) to see which comparisons require a cursor save. The walkthrough contains its own data and runs locally.

A **cursor** is the saved state of one unfinished search. The [72-byte structure](../../../../lsm-reader/src/checkpoint.rs#L8-L22) holds table offsets and bounds, page range, search phase, slot and remaining range of entries. The key and page bytes live separately. The cursor lets the search resume after an asynchronous read without retaining a pointer to a local variable.

Suppose we have the page in memory and compare the desired prefix with slot 127. The next slot might be 64. The [Rust and unrolled eBPF readers](../../../../lsm-reader/src/lib.rs#L103-L192) update the bounds and continue in the same function. The original eBPF build did one comparison per call to [rust_next](../../search.rs). It returned `COMPARE` with the new slot saved. The ring callback immediately called the search again. That meant [reconstructing the search and validating the saved fields](../../../../lsm-reader/src/checkpoint.rs#L51-L111) before looking at slot 64. This added work **inside the same callback**, with no extra syscall or page read.

To measure that overhead we varied the key position while holding the I/O at exactly one index page and one candidate-key read. Each row below uses 16 independent lookups per batch.

| Search path | Instructions for 1 comparison | For 10 | Added per extra comparison¹ |
| --- | ---: | ---: | ---: |
| Server Rust | 6,153 | 6,512 | 40 |
| Native x86-64 with the eBPF cursor | 6,856 | 11,050 | 466 |
| Original eBPF | 7,395 | 12,150 | 528 |
| Experimental eBPF, up to 8 comparisons per step | 7,443 | 9,266 | 203 |

¹ Difference of the unrounded endpoints divided by nine. The [medians](results/summary.csv) also contain the three intermediate positions. These marginal costs apply to repeated hits on a single page.

The [native control](step.rs) also reproduces about 84% of the excess **instruction count** on the mixed eight-table workload at batch 16. It retires 53,764 instructions, between ordinary Rust at 33,240 and eBPF at 57,675. This control includes the request representation, validation, BPF-specific branches and function boundary. It cannot assign an exact cost to the JIT or to any one field check.

## CPU work per completed lookup

These are medians of six trials of 40,960 verified lookups per configuration, after 4,096 warm-up lookups. Five percent of requests miss. Each pair uses the same keys, page reads, candidate-key reads and submission groups. All measured lookups ran from the guest page cache, with unchanged block sectors read and process storage read bytes.

| Tables | Lookups per batch | Instructions, Rust → eBPF | Cycles, Rust → eBPF | L2 misses, Rust → eBPF |
| ---: | ---: | ---: | ---: | ---: |
| 1 | 1 | 20,443 → 24,769 | 28,504 → 20,735 | 19.5 → 15.9 |
| 1 | 16 | 15,778 → 23,159 | 14,753 → 16,668 | 19.9 → 21.7 |
| 8 | 1 | 41,898 → 60,020 | 58,037 → 42,262 | 32.9 → 27.4 |
| 8 | 16 | 33,240 → 57,675 | 31,766 → 36,654 | 33.1 → 35.1 |

The guest counted retired machine instructions and CPU cycles in user and kernel mode. At eight tables and batch 16, eBPF retired 1.58 instructions per cycle versus 1.05 for Rust. That explains how a 73.5% instruction gap translated to a 15.4% cycle gap.

**L2 misses look secondary.** With eight tables and batch 16 they went from 33.1 to 35.1 in the first run and from 41.4 to 40.2 in the repeat. The cycle penalty persisted in both. These [Zen 3 events](https://github.com/torvalds/linux/blob/master/tools/perf/pmu-events/arch/x86/amdzen3/cache.json#L156-L191) count data and instruction requests missing L2, excluding L2 prefetch. They do not measure stall time.

## Where the advantage changes hands

We repeated both endpoints and added intermediate batch sizes. Each cell is the change in cycles per lookup relative to Rust in the same guest. Negative numbers favor eBPF.

| File layout and eBPF variant | 1 lookup | 2 lookups | 4 lookups | 8 lookups | 16 lookups |
| --- | ---: | ---: | ---: | ---: | ---: |
| 1 table, original | −28.1% | −15.0% | −2.8% | +6.6% | +12.5% |
| 1 table, 4 comparisons per step | −29.9% | −18.0% | −6.1% | +2.2% | +7.6% |
| 8 tables, original | −27.9% | −17.6% | −6.1% | +4.5% | +14.5% |
| 8 tables, 4 comparisons per step | −32.6% | −22.4% | −12.3% | −3.4% | +5.8% |

On the eight-table file, increasing a batch from four to eight lookups reduced Rust's kernel entries per lookup from 4.48 to 2.65. Its cost fell from 41,179 to 35,798 cycles. The original eBPF program already used just one entry per batch. Its cost fell from 38,663 to 37,419 cycles. **Both got cheaper, and Rust saved more.** All six pairs agreed on the crossover, including separate elapsed-time measurements with perf switched off.

## Saving the cursor less often

In a separate experiment [steps.sh](steps.sh) changes just the comparison limit in a temporary copy of the reader. These results use the eight-table file at batch 16. The Rust control is rerun for each guest.

| Max comparisons per step | eBPF instructions | eBPF cycles | Rust cycles | eBPF cycle difference |
| ---: | ---: | ---: | ---: | ---: |
| 1, original | 57,675 | 36,654 | 31,766 | +15.4% |
| 2 | 49,374 | 34,202 | 31,628 | +8.1% |
| 4 | 45,930 | 33,169 | 31,431 | +5.5% |
| 6 | 44,292 | 33,557 | 32,023 | +4.8% |
| 8 | 44,220 | 33,086 | 31,726 | +4.3% |

**Four comparisons per step captured most of the savings from longer loops.** Eight retired fewer instructions but saved only another 83 cycles in this run. Four had the lowest cycle count on the single-table file. A straight change to ten [exceeded the verifier's processing limit](results/verifier10.txt) on this kernel. Nine was not tested. These loop variants used numeric keys. The [unrolled reader](unroll/README.md) later passed verification at ten comparisons and was tested with binary keys.

## Was the original worker saturated?

Yes. The TCP tests below ran with perf off. At low load a polling worker could consume nearly a CPU while keeping up with all requests. Under heavy load, changing the number and placement of query workers gave a stronger test of capacity.

| Query worker placement | Rust timely GET/s | eBPF timely GET/s | Rust answer p99 | eBPF answer p99 |
| --- | ---: | ---: | ---: | ---: |
| CPU 2 | 112,677 | 97,688 | 1,178 µs | 817 µs |
| CPU 2, empty polling off | 110,758 | 97,728 | 1,092 µs | 814 µs |
| CPU 4 | 113,311 | 98,311 | 1,190 µs | 852 µs |
| CPUs 2 and 3, SMT siblings | 175,597 | 140,391 | 1,205 µs | 983 µs |
| CPUs 2 and 4, separate cores | 227,057 | 185,160 | 1,165 µs | 757 µs |

With one query worker, Rust used 100% of a logical CPU and eBPF used 99.96%. Disabling empty polling or moving the worker had little effect. A second physical core raised eBPF capacity by 90% and Rust capacity by 102%. Both paths were limited by query execution. The extra instructions help explain why eBPF hit its limit earlier.

These [placement tests](results/tcp/summary.csv) use the eight-table file, 128 connections, two fixed writers, a 700,000 GET/s offered ceiling and four repeats. Each additional worker gets its own queues and rings. The SMT and separate-core cases keep that structure the same. The original three-writer sweep and these placement tests are separate comparisons. Answer p99 includes all verified answers including late ones.

## Confidence and limits

* Attaching perf to the live TCP worker significantly perturbed this VM. In the eight-table control Rust dropped from 108k to 64k timely GET/s and grouped eBPF from 90k to 65k. We used **fixed work outside TCP** for all search-cost claims.
* Counting the query thread and its pinned vCPU produced median instruction counts within 0.004% of one another in all 12 endpoint comparisons. Every event ran for its entire enabled interval. A ten-million-instruction loop counted within 0.3%, and [pointer-chase checks](results/controls.csv) distinguished a 64 KiB working set from a 16 MiB one.
* These are cache-warm measurements from one Ryzen 9 5900HX and one guest kernel. They cannot establish bare-metal costs, behavior with slow storage or a universal optimal batch size. The TCP server takes whatever work is ready. It does not wait to fill these fixed batches.
