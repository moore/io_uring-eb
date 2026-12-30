# Unroll one page of the eBPF search

**Ten explicit probes passed on the same KVM kernel that rejected the ten-iteration loop.** The search can finish the current page or ask for I/O without saving a cursor merely to keep comparing. This report describes the first unrolling prototype. The [current eBPF reader and TCP comparison](../../unrolled/README.md) use the same unrolling strategy and also remove the obsolete retry action.

[Experimental Rust patch](flat.patch) · [Guest verification logs](results/verification.txt) · [Per-lookup medians](results/summary.csv) · [Individual trials](results/trials.csv) · [Raw observations](results/measurements.zip)

## Why ten

A [4,096-byte index page](../../../../../lsm-reader/src/format.rs#L5-L15) fits 256 entries at 16 bytes each. The first page has a 32-byte header and fits 254. The [search](../../../../../lsm-reader/src/lib.rs#L115-L177) checks the first and last entries to decide which page to visit. At most 254 interior entries remain. Eight binary-search probes suffice because a depth-eight decision tree with equality at each node covers up to 255 entries. On a full page, finding slot 1 can take all ten probes.

```text
edges       interior
0 → 255  →  128 → 64 → 32 → 16 → 8 → 4 → 2 → 1
```

The bound counts index entries. Each matching eight-byte prefix can additionally require a candidate read and a full-key comparison. With all prefixes identical, a single page can therefore require ten prefix comparisons **and** ten full-key checks. The cursor still preserves the search across reads.

[bounds.rs](bounds.rs) gives every entry the same prefix so each visited slot is observable as a key read. It tries every hit and every insertion gap for every nonempty occupancy of both page types. The ordinary and modified readers each passed all 131,072 cases, with no repeated slot and a maximum of ten.

## What changed for the verifier

The patch defines a single Rust macro and expands it ten times. Only the first expansion can be resuming a key read. The subsequent nine take a constant false for that condition. Each expansion can finish early. Exhausting all ten without a result or a read is treated as corrupt state. Valid input never reaches that fallback.

LLVM removed the loop over index slots and the adapter's retry loop for `COMPARE`. The byte comparison loop for variable-length keys remains. The verifier tracks possible states at each program point. The same instruction can be processed repeatedly under different states. [Linux verifier documentation](https://docs.kernel.org/bpf/verifier.html#pruning)

| Search compiled for the grouped ring | Verifier instructions processed | JIT bytes | Outcome |
| --- | ---: | ---: | --- |
| Original, one probe per call | 45,678 | 6,702 | Accepted |
| Loop up to eight | 543,357 | 6,776 | Accepted |
| Loop up to ten, [earlier test](../results/verifier10.txt) | 1,000,001 | — | Rejected |
| Loop up to ten, no retry after ten | 1,000,001 | — | Rejected |
| Unroll ten, retain retry after ten | 433,056 | 14,424 | Accepted |
| **Unroll ten, no retry after ten** | **452,997** | **13,406** | **Accepted** |

The two pairs of ten-probe builds separate unrolling from removing the redundant retry. Both looped versions hit the guest's one-million limit. The unrolled versions increased static code size while reducing verifier work. This conclusion is specific to these builds and Linux 7.3.0-27-generic. The exact contribution from each compiler optimization is unknown.

The grouped object passed 1,170 fixtures and a group of 16 lookups. A second build with the same search and per-read tracing matched all 12,656 expected reads, including offsets and lengths. It passed the malformed record, short read, concurrent lookup and early return checks. The performance run uses the grouped object.

## Effort per verified lookup

Medians over six seeds, 40,960 measured lookups per trial after warm-up. The [earlier fixed-work method](../METHOD.md) applies. Each pair shares the same sequence of keys, read counts and submission groups. Timings with perf closed are a separate check. The full run checked 5,898,240 lookups across all three paths and both instrumentation settings.

| Tables | Lookups per batch | Instructions, Rust → unrolled | Cycles, Rust → unrolled | Cycle change | Time change, perf off |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 8 | 16,209 → 19,365 | 15,764 → 16,229 | +3.0% | +1.0% |
| 1 | 16 | 15,779 → 19,194 | 14,527 → 15,638 | +7.6% | +7.1% |
| 8 | 8 | 34,473 → 41,710 | 35,128 → 33,607 | −4.3% | −4.3% |
| 8 | 16 | 33,240 → 41,360 | 31,457 → 32,748 | +4.1% | +3.8% |

On eight tables with 16 lookups per batch, the [original eBPF build](../README.md) retired 57,675 instructions per lookup. Unrolling reduced that by 28%. The earlier eight-comparison loop used 44,220 instructions with a 4.3% cycle penalty relative to its Rust control. The new 4.1% penalty is close enough that these runs do not establish a cycle advantage over that loop. Unrolling makes the existing page bound explicit, removes intermediate cursor saves and retires fewer instructions.

## Reproduce

Start in the repository root with the [KVM setup and work executable](../METHOD.md#repeat-on-the-original-kvm-setup) and the [functional fixtures](../../../README.md#run-it). The build uses the private tool cache and a copy of the source under `target`. Omit `--check-kvm` to compile and run only the host bounds checks. The run name must be unused.

```bash
lab=experiments/uring-bpf/perf/cores
"$lab/unroll/build.sh" --prototype --check-kvm
python3 -B "$lab/run.py" lookup-unroll-flat-1 --unroll flat --scopes task off --widths 8 16 --reps 6 --count 40960
python3 -B "$lab/replay.py" --archive "$(mktemp -d)" target/bpf-lab/perf/lookup-unroll-flat-1
```

The included archive can also be checked without KVM.

```bash
lab=experiments/uring-bpf/perf/cores
out=$(mktemp -d)
unzip -q "$lab/unroll/results/measurements.zip" -d "$out/raw"
python3 -B "$lab/replay.py" "$out/replay" "$out/raw/"*
```
