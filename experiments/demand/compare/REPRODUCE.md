# Reproducing the combined-demand comparison

Run from the repository root. The [first sweep](report.html) and the
[higher loads](high/report.html) need only a browser with JavaScript.
They make no external requests. The CSVs and raw records can be checked
without a VM.

The three-way comparison and the index and workload controls select
`--lsm-records read` on Rust to reproduce the original split reads.
The [record comparison](#compare-whole-record-access) selects each
mode explicitly, including the current Rust default, `reuse`.

## Check the saved measurements

Use Python 3.11 or later with assertions enabled. Choose fresh output
directories. Node is optional for the chart check.

```sh
lab=experiments/demand/compare
work=target/demand-comparison
python3 -B "$lab/analyze.py" "$lab/measurements.jsonl.xz" "$work/verified"
python3 -B "$lab/analyze.py" "$lab/controls/measurements.jsonl.xz" "$work/verified-controls" --controls
python3 -B "$lab/analyze.py" "$lab/high/measurements.jsonl.xz" "$work/verified-high" \
  --high --million "$lab/high/million.jsonl.xz"
python3 -B "$lab/workloads.py" "$lab/high/workloads.json.xz" "$work/verified-workloads"
for f in trials.csv bursts.csv summary.csv pairs.csv machine.json; do
    cmp "$lab/$f" "$work/verified/$f"
    cmp "$lab/controls/$f" "$work/verified-controls/$f"
    cmp "$lab/high/$f" "$work/verified-high/$f"
done
cmp "$lab/high/workloads.csv" "$work/verified-workloads/workloads.csv"
cmp "$lab/high/periods.csv" "$work/verified-high/periods.csv"
cmp "$lab/high/report.html" "$work/verified-high/report.html"
cmp "$lab/report.html" "$work/verified/report.html"
node "$lab/check-report.mjs" "$work/verified/report.html"
node "$lab/check-report.mjs" "$work/verified-high/report.html"
```

The first line of each decompressed `measurements.jsonl.xz` contains the machine and
binary metadata. The following lines contain the complete guest records
in execution order. Each record has the configuration, server report,
CPU samples, client report, two phase summaries and column arrays of
1 ms counts for both phases. The Rust servers also report their startup
settings. The arrays retain the scheduled and actual start counts,
burst-state duration, all decision counts, answer p99 and dispatch p99.
The guest transposes these columns after the timed period to keep serial
traffic small. Nothing is transmitted over the serial console during a
timed phase.

[check.py](check.py) reconciles both phases and every millisecond. It
checks the schedule fingerprint, per-stream counts and 1 ms schedule
against the other backends. Adding `--replay` to either analysis command
also regenerates every schedule with a one-thread offline generator from
`target/demand-comparison/bin/uring-kv`. That option requires the build
below. The analysis compares the overlapping schedules to the original
[native trials](../summary.csv) and checks active readers, CPU placement,
Redis GETs, server completions and client replies. It fails on a missing
trial, reordered configuration or unbalanced counts.

## Run the servers again

Use the [KVM lab prerequisites](../../uring-bpf/perf/server/REPRODUCE.md#build-and-run-new-trials).
The harness expects its cached QEMU, Linux 7.3.0-27-generic guest,
`gen_init_cpio`, BPF build tools, cached Cargo dependencies, and Redis
8.0.5 under `target/redis-bin/extracted/usr`. The guest binary paths
are in [kvm.py](../../uring-bpf/perf/kvm.py) and [run.py](run.py).
The launcher checks for CPUs 0–15 in adjacent SMT pairs. Adapt both
the guest placement and host affinity checks before using different
topology. The host user needs access to `/dev/kvm`. BPF loads happen
only in the isolated guest.

```sh
lab=experiments/demand/compare
work=target/demand-comparison
bash "$lab/build.sh"
python3 -B "$lab/run.py" smoke --smoke
python3 -B "$lab/run.py" comparison
python3 -B "$lab/analyze.py" "$work/comparison" "$work/results" --replay --archive

python3 -B "$lab/run.py" higher --high
python3 -B "$lab/run.py" million --million
python3 -B "$lab/analyze.py" "$work/higher" "$work/high-results" \
  --high --million "$work/million" --replay --archive

bash "$lab/build.sh" --controls
python3 -B "$lab/run.py" lookup --controls
python3 -B "$lab/analyze.py" "$work/lookup" "$work/control-results" --controls --replay --archive
```

Each launch creates a fresh output directory under `target/demand-comparison`.
The smoke test uses a separate seed and shorter phases. The published
matrix omits the smoke test. The control build changes only the guest
supervisor. Keep the regular server executables in the same directory
for both suites. Each boot executes the black-box LSM test binaries for
both feature selections before starting the trials.

The higher suite repeats the 200k/s cases and adds 300k, 400k, 500k
and 700k/s. The 1M/s extension runs in a separate boot. When combining
the runs, the analysis checks that the kernel, CPU topology, emulator
and all executables match. It checks the repeated 200k/s schedules
against the first sweep and tests that the ON time in every bin of a
given seed is identical across all six rates. The original and higher
sweeps have separate summaries.

The standard server and client use the release build from the repository.
The second server adds `--features ebpf`. The [RESP adapter](resp.patch)
uses the existing [binary GET codec](../../redis-why-7cddb366/measurements.zip)
in a temporary copy of the client. Redis replies are ordered, so the
adapter keeps the IDs for all started GETs on their own connection until
the corresponding replies arrive, including after a timeout. A Redis
request is 27 bytes versus 26 for uring-kv. Redis does not receive a
deadline field. The same controller enforces the application deadline
in the client. Both clients verify the expected hit or miss and every
byte of every returned value.

## Replay the old ceiling and isolate the arrival pattern

The extra checks use the original benchmark client from the
[index residency study](../../index-residency/REPRODUCE.md). Build
the comparison binaries first. The native run also requires loopback,
`io_uring` and 1,056 KiB of available locked memory. Run sequentially.

```sh
lab=experiments/demand/compare
work=target/demand-comparison
python3 -B experiments/index-residency/clients.py base
python3 -B experiments/index-residency/bench.py replay_mmap_700 \
  --binary "$work/bin/uring-kv" --client target/read-path/base/uring-kv \
  --variants locked+fences --records 65536 --connections 128 --reps 5 --ms 2000 --seed 59100
bash "$lab/build.sh" --workloads
python3 -B "$lab/run.py" workloads --workloads
python3 -B "$lab/workloads.py" "$work/workloads" "$work/workload-results" \
  --native target/read-path/replay_mmap_700
```

The `workloads.json.xz` archive contains a single object with the KVM
machine metadata and raw results for 25 KVM trials and five native
trials. The KVM workload control retains the client and both phase
summaries without individual millisecond bins. Its native counterpart
also reports locked memory and resident index bytes from `/proc`.

## Compare whole-record access

These runs use the [record options](../../../docs/lsm.md#rust-record-options)
with the same locked index, page directory, demand and placement as the
main comparison. The [results](records/README.md) include three sets of
TCP trials, separate boots for tracing and a fixed-work check without
TCP. The record suites use a separate binary directory. They need the
KVM prerequisites above. They do not need a Redis installation.

To verify the saved runs without KVM or a compiler, use Bash, fresh
output directories and Python 3.11 or later with assertions enabled.

```sh
lab=experiments/demand/compare
work=target/demand-comparison
for part in main dispatch whole; do
    source="$lab/records"
    opts=()
    if [ "$part" != main ]; then
        source="$source/$part"
        opts=("--$part")
    fi
    out="$work/verify-records-$part"
    python3 -B "$lab/record_stats.py" "$source/measurements.jsonl.xz" \
        "$source/trace.jsonl.xz" "$out" "${opts[@]}"
    for f in trials.csv trace.csv summary.csv pairs.csv machine.json; do
        cmp "$source/$f" "$out/$f"
    done
done
python3 -B "$lab/probe.py" check "$lab/records/probe/measurements.jsonl.xz" "$work/verify-probe"
for f in trials.csv summary.csv machine.json; do
    cmp "$lab/records/probe/$f" "$work/verify-probe/$f"
done
```

To run again, use Bash and a fresh tag for each guest. Run the commands
sequentially. Keep both server builds and the guest supervisor unchanged
between the timed tests and their corresponding trace boots.

```sh
lab=experiments/demand/compare
work=target/demand-comparison
bash "$lab/build.sh" --records
bash "$lab/build.sh" --probe
bash "$lab/build.sh" --whole
python3 -B "$lab/records.py" record3-trace --trace
python3 -B "$lab/records.py" record-three
python3 -B "$lab/record_stats.py" "$work/record-three" "$work/record3-trace" \
    "$work/record-results" --replay --archive
python3 -B "$lab/records.py" dispatch-trace --dispatch --trace
python3 -B "$lab/records.py" record-dispatch --dispatch
python3 -B "$lab/record_stats.py" "$work/record-dispatch" "$work/dispatch-trace" \
    "$work/dispatch-results" --dispatch --replay --archive
python3 -B "$lab/records.py" whole-trace --whole --trace
python3 -B "$lab/records.py" record-whole --whole
python3 -B "$lab/record_stats.py" "$work/record-whole" "$work/whole-trace" \
    "$work/whole-results" --whole --replay --archive
python3 -B "$lab/probe.py" run record-probe
python3 -B "$lab/probe.py" check "$work/record-probe" "$work/probe-results" --archive
```

[records.py](records.py) runs the regular server and separate builds for
[dispatch](dispatch.patch) and the [single buffered read](whole.patch).
Each boot runs the integration tests
for both Rust and eBPF. Each trial starts a new server. The
[supervisor](records.patch) records server page faults and samples
`io-wq` worker times and last CPUs. The trace boots read an
`io_uring_queue_async_work` histogram by opcode across both phases.
[record_stats.py](record_stats.py) checks for lost trace events,
compares binary hashes across boots, reconciles counters, and matches
the earlier schedule IDs and counts. `--replay` also regenerates and
checks the 1 ms demand bins. `run_` counters include warmup, while
throughput and latency come from phase two. `run_payloads_per_get`
includes buffered and mapped deliveries. `run_reads_per_hit` counts
only read operations, and `run_advice_per_hit` counts memory advice.
`cpu_server_pct` includes the five application threads. The columns
ending in `_with_wq_pct` also count sampled workers present at both
endpoints. `workers_changed` identifies mismatched endpoint sets.

[probe.py](probe.py) runs the [fixed-work executable](records/probe.rs)
as a new child for each case. The [supervisor](probe.patch) pins it to
CPU 2. The `-other` arms request CPU 4 for the ring workers and check
their observed CPUs at each endpoint. The elapsed time covers only the
shuffled record loop, after mapping, setup and a warmup. Every batch
waits for all its completions before the next step. The production query
loop interleaves GETs and may process unrelated work during a wait.

## Interpreting the files

- `trials.csv` has one row for the second phase of every trial. Its
  `order` starts at 1. Fields beginning with `run_` cover both phases.
  Per-GET file counters divide by completed searches. Read entries are
  `(file_enters + bpf_enters) / completed`. The latter count does not
  include submission helper calls made within a BPF callback.
- `summary.csv` reports the median of each field over runs. Compute
  ratios within runs before taking medians. Each run has equal weight.
  The min and max columns show the full observed range.
- `high/periods.csv` pools the measured phases over all seeds per
  backend and rate. It separates whole milliseconds within bursts,
  whole milliseconds between bursts and mixed milliseconds containing
  transitions. `goodput` divides timely GETs by time in that state.
  `contribution` divides the same count by the full measurement time.
  Adding all three contributions recovers mean timely GETs/s.
  `gain_over_200k` measures the change in each contribution from the
  200k/s point in this sweep.
- `pairs.csv` subtracts the second backend from the first within each
  seed, then takes the median of the differences. Positive throughput
  and negative p99 differences favor the first backend. Goodput ratios
  divide the first backend by the second within each seed.
- `bursts.csv` separates whole milliseconds in a burst (`on`) from
  those between bursts (`off`). `off_1-2` covers the first two whole
  OFF bins after the last bin with any ON time, `off_3-10` the next
  eight and so on. The clock carries across the warmup boundary.
  The four numbered groups subdivide the `off` group, so do not sum
  them with `off`. Bins with a transition remain in overall counts. All
  outcomes refer to the application arrival bin, except `wire_starts`,
  which follows the actual dispatch bin.
- `cpu_` fields measure scheduled thread time from two guest
  `/proc/TID/schedstat` snapshots about 1.8 s apart inside phase two.
  100% is one logical CPU. Runtime includes spinning. A Redis sample
  covers the main thread and four I/O helpers. A uring-kv sample covers
  receive, query and three writers. `cpu_query_or_main_pct` pairs the
  query worker with the Redis main thread for placement, though they do
  different work. No backing-device reads were charged to the server
  processes during these intervals.
- [Client metrics](../../../docs/demand.md) describe each deadline,
  the 50 µs dispatch allowance and the full accounting identities.
  Null latency means there was no reply in that bin.
