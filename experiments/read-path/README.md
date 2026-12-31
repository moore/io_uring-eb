# Evidence from seven read-path experiments

[Design decisions](../../docs/storage-research.md) ·
[TCP cache and flash results](../index-residency/README.md) ·
[Full TCP measurements](../uring-bpf/perf/server/README.md) ·
[Two-client fault experiment](../mmap-7cddb366/RESULTS.md#one-cold-lookup-can-hold-up-another-client)

The [archive](evidence.zip) contains one folder per study. Each has its
own report, source, raw measurements and checks. These were diagnostic
programs. The [current Rust server](../../docs/lsm.md#rust-index-options)
now implements selected policies and a different replacement rule.

## Check the recorded results

From the repository root, run

```sh
python3 experiments/read-path/replay.py
```

The [replay script](replay.py) uses the Python standard library. It checks
the archive digest, runs eight checks in a temporary directory and compares
all eleven CSV files with the originals after replay. It requires no KVM,
network, elevated privileges or access to the original machine.

To read the individual reports, extract into an empty directory and open
each `README.md`. For example, from the repository root run

```sh
reports=$(mktemp -d)
python3 -m zipfile -e experiments/read-path/evidence.zip "$reports"
printf '%s\n' "$reports"/*/README.md
```

Fresh measurements are separate. The lab scripts assume the extracted
study directories sit directly under `target/` beside the original build
cache. That layout also resolves the project links in two reports.
See the [KVM prerequisites](../uring-bpf/README.md) and the individual
build instructions. The archive excludes toolchains, kernels and VM images.
The reports preserve the proposals made at the time of each study. The
[decision record](../../docs/storage-research.md) tracks later revisions.

## Search experiments

The numeric fixture had 4,096 keys in eight tables, 4 KiB values and 5%
out-of-range misses. Width 16 means 16 independent searches in progress
together. Times below are elapsed time divided by completed searches.
They exclude TCP and value delivery. Each comparison uses its own control.

| Folder | What changed | What we observed |
| --- | --- | --- |
| `warm-index` | Changed how native Rust obtained index pages. Candidate keys stayed mapped. | A prefaulted heap and a prefaulted file mapping each took 0.450 µs/search. Copying the page took 0.810 µs, adding a ring NOP per page took 2.217 µs and buffered ring reads took 6.064 µs. |
| `mapped-search` | Tried no-fault copies from a process mapping in the KVM eBPF callback. | Probing both index and candidate bytes cut 5.613 to 1.634 µs/search. Direct Rust loads took 0.301 µs. A missing page-table entry caused a probe failure even with cached file data. The fallback must still do the lookup. |
| `userspace-page-handling` | Varied a fixed set of locked pages available for direct access in KVM. | Rust took 0.320 µs/search with all needed bytes mapped, 0.820 µs with only the 24 index pages and 6.293 µs with none. With none, eBPF using the same bitmap took 5.800 µs. All file bytes were warm. |

A separate `warm-index` guest profile ran 327,680 searches per trial.
For seed 42 both implementations made **3,381,082 reads**. eBPF reduced
entries into the ring from 477,656 to 20,480. It still paid for each read.
The `userspace-page-handling` ordinary-user probe also tried `userfaultfd`.
This guest rejected missing and minor fault registration on the tested
ext4 mappings. Anonymous missing-page handling worked with a staging copy.

## Managing mapped pages

| Folder | Question | What the guest measured |
| --- | --- | --- |
| `locked-page-lifecycle` | Does a buffered read lock a file page under `MLOCK_ONFAULT`? | The read warmed the file cache. Populating the mapping activated the lock. `MADV_DONTNEED_LOCKED` removed the mapping's populated page while the lock policy and quota charge remained. `munlock` released the charge. |
| `memlock-over-ram` | Does the limit reserve physical memory? | Arming a 1 TiB mapping in a 4 GiB guest charged 1 TiB with zero mapping RSS. Touching three isolated pages used 12 KiB. Adjacent populations and page tables also cost memory. This test never exhausted RAM. |
| `explicit-locking` | Can reuse pay for changing locks? | Random warm 4 KiB replacement took 6.49 µs with `munlock` and `mlock`, or 7.41 µs with lock-on-fault and batched population. The buffered control took 0.75 µs/page. Waiting for a second reference avoided most churn in the stable skewed workload. |
| `unlocked-mmap` | What happens if a hint outlives its page? | After a 16 MiB reclaim request, 256 of 768 eligible pages were missing. Trusting the hints produced 256 major faults on the issuing thread. |

The last two studies used 32 MiB files and a 4 MiB policy budget. The
following medians come from `unlocked-mmap/policy.csv`, in **µs per page
access** during the second period. The file stayed warm. Each access
verified one word. Both unlocked policies used a buffered first read,
promotion on reuse and random replacement. Discard also requested
`MADV_DONTNEED` on eviction. Forget only cleared eligibility.

| Workload | Buffered | Locked | Discard | Forget |
| --- | ---: | ---: | ---: | ---: |
| Stable 3 MiB hot set plus one-time reads | 0.566 | 0.085 | 0.083 | 0.082 |
| Switch to a disjoint hot set | 0.586 | 0.655 | 0.467 | 0.360 |
| Uniform random | 0.710 | 2.583 | 1.390 | 0.959 |

With 3 MiB eligible, median mapping RSS reached 25.5 MiB. Eligibility
alone cannot enforce a physical memory budget.

In a separate forced-fault test, one target preceded 15 independent hot
accesses. The p99 time to finish the **15 hot accesses** was 1.58 µs with
a warm target, 37.31 µs with a known cold target submitted asynchronously
and 113.02 µs with a stale hint. Each row covered 768 trials across three
boots. The guest used a RAM-backed ext4 loop device. The test demonstrates
the cost to unrelated work. It gives neither a natural reclaim rate nor
a prediction of SSD or TCP latency.
