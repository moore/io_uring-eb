# Client pacing experiment

The question is whether a bounded local queue can preserve throughput under
pressure without a compulsory batching delay under light load. A second test
asks whether waiting briefly also helps with a 500 µs deadline. Keep the
server algorithm, snapshot format and GET protocol unchanged.

## Workload and controls

Run one fresh server for each trial on a dedicated CPU. Its admission sampler
shares that CPU. Use four generator CPUs on different physical cores, eight
persistent loopback streams, a uniform key schedule, 4 KiB values, every
twentieth scheduled lookup missing and no retries. The normal snapshot has
4,096 records, fully resident. Use the same generated records in private
Redis and LMDB instances. Compare binary GETs on the prototype and LMDB TCP
adapter with pipelined RESP2 GETs on Redis. Verify every returned frame,
including late replies, and fully drain both reference databases. Only
the prototype enforces deadlines and can silently shed requests.

The prototype uses buffered io_uring reads, direct grouped replies, one
arrival timestamp per receive, independent fresh deadline checks, and
no stream share or pipe probe. The adaptive cap starts at 32, can reach
128 and has a hard stream limit of 16. The target for mean queued plus
active time is 700 µs at a 2 ms deadline and 175 µs at 500 µs. Enable
the control trace with the standard 4 ms update interval.

Use five runs per configuration. Match the seed and offered schedule within
a repetition, rotate the variant order and reverse it on even repetitions.
Assign the same key, stream and original timestamp to each arrival regardless
of completion or rejection. Client pacing can change the subset actually
sent. Keep raw counts of those changes.

| Policy | Live per stream | Live in total | Local FIFO per stream | GETs per write, maximum | Collection delay, maximum |
| --- | ---: | ---: | ---: | ---: | ---: |
| direct | unlimited | unlimited | 0 | 1 | 0 |
| skip | 8 | 64 | 0 | 1 in practice | 0 |
| singles | 8 | 64 | 8 | 1 | 0 |
| refill | 8 | 64 | 8 | 8 | 0 |
| collect8 | 8 | 64 | 8 | 8 | 250 µs |
| shared32 | 8 | 32 | 8 | 8 | 0 |

The aggregate limit of 64 equals the sum of the eight per-stream limits.
Use the 32-slot case to force actual cross-generator contention. One live
slot covers one GET, including a frame with only some bytes transmitted.
When the queue is full the new arrival is skipped. Release slots on reply or
timeout. A late reply cannot release a second slot. A local timeout does
not cancel kernel or server work.

## Suites

- **steady** runs 20k, 60k, 100k, 150k, 200k and 300k scheduled GETs/s
  separately. Compare direct, refill and collect8 everywhere. At 150k and
  200k also include skip and singles to isolate window, queue and write effects.
- **timers** schedules 100k/s with 500 µs deadlines. Cross maximum group sizes
  2, 4 and 8 with waits of 0, 50, 100, 150 and 250 µs. Keep the refill limits
  and include direct. The timer starts at the original scheduled time and
  cannot extend past half the deadline. Filling the batch or reaching the
  timer ends collection. When slots are unavailable, the queue still needs
  capacity to send. At 100k/s the nominal per-stream interval is 80 µs, so
  four GETs take 240 µs to collect. The cap alone cannot trigger batching
  when fewer than eight live requests fit in a deadline.
- **pressure** steps through 20k, 20k, 300k, 300k, 20k and 20k in 500 ms
  phases. Combine both overload phases. Confirm recovery at the end of two
  consecutive 100 ms bins with at least 95% of the second phase's timely
  rate and a p99 at most twice that baseline or 250 µs, whichever is higher.
  Report failures separately. At 100k/s compare refill and shared32 with
  normal reads and with the first connection withholding reads for 1 s.
  Compare the second 500 ms of the stall with the same control interval,
  and report the first stream's rate in the final 500 ms after resuming.
- **capacity** is a separate follow-up with fresh seeds 942–946, motivated
  by variability near the 150k/s target. Repeat the 150k/s and 200k/s
  steady workloads without a timer. Compare the original 8 live, 8 waiting
  policy with 8 live and 16 waiting, 10 live and 8 waiting, and 12 live
  and 8 waiting. The aggregate cap equals the sum of the stream limits.
  All four settings group at most eight GETs per write. Keep the original
  sweep separate so the follow-up cannot change the reported baseline.
- **storage** uses 131,072 records (512 MiB of payload) at 60k/s. Combine
  both 500 ms phases with no warmup. Preload the private file or request
  eviction of that file only, then measure actual page residency before and
  after. Compare direct with refill. Redis only participates in the resident
  test. The cold case includes warming.
- **holdout** checks the 16-entry FIFO chosen after the capacity sweep.
  With fresh seeds 1042–1046, compare only the 8-entry and 16-entry FIFOs
  under all four 2 ms targets. Keep eight live slots per connection, 64
  in total, groups of up to eight and no timer. Repeat the 60k, 150k and
  200k steady rates and the 20k to 300k to 20k recovery test. Report this
  set independently, including any target misses.

For steady rates, including timers, discard the first 500 ms and combine the three
remaining 500 ms phases using counts. Compare medians and ranges over the
five runs. The original targets on this host are 145k and 150k timely GETs/s
at 150k and 200k offered, p99 within 400 µs at 60k, at least 95k timely
GETs/s at the shorter deadline, and recovery within one second.

## Reproduction

From the repository root, build a release binary with LMDB support. Select
five available physical cores. The commands use the ordinary Linux account
in an environment permitting io_uring and loopback sockets. For Redis setup
see [the database comparison](../COMPARISON.md). The scripts only start
private servers and require fresh output directories.

```sh
cargo build --locked --release --features lmdb
cargo test --locked --features lmdb
cargo test --locked --features lmdb -- --ignored --test-threads=1
python3 -m unittest discover -s scripts
python3 scripts/batching.py --suite smoke --repeats 1 --out target/quick-pacing
for suite in steady timers pressure storage
do
  python3 scripts/batching.py --suite "$suite" --cpus 4 8 10 12 14 \
    --repeats 5 --out "target/pacing/$suite"
done
python3 scripts/batching.py --suite capacity --seed 941 --repeats 5 \
  --out target/pacing/capacity
python3 scripts/batching.py --suite holdout --seed 1041 --repeats 5 \
  --out target/pacing/holdout
python3 scripts/batching_report.py target/pacing/*/
python3 scripts/batching_view.py target/pacing
```

If a run stops between trials, repeat its command with `--resume`. The
runner checks the workload, binary hashes, environment and every saved
trial before appending. A damaged or out-of-order archive fails validation.
`resumes.jsonl` records when and where a suite resumed.

Use [the archive guide](../results/README.md) for offline verification.
