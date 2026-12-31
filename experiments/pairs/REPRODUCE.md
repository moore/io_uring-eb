# Verify the archived SMT study

The paired-worker server and its KVM runner were retired after this
study. The archived records support rebuilding the analysis and checking
the demand schedules. Running new paired-worker trials would require
the retired prototype.

## Check all 932 trials

Use Python 3.11 or newer with assertions enabled. From the repository
root, choose a fresh output directory and run

```sh
lab=experiments/pairs
out=$(mktemp -d)
python3 -B "$lab/analyze.py" "$out/tables"
python3 -B "$lab/report.py" "$out/tables" "$out/report.html"
cmp "$lab/report.html" "$out/report.html"
```

The [validator](analyze.py) reads all nine compressed archives and checks
each regenerated CSV and machine description against its saved copy.
The [interactive charts](report.html) embed the four main summaries and
the placement results. Both the charts and the checks work offline
without KVM or a running server.

To also compare the archived six-generator inputs against a freshly
generated schedule, run the following from the repository root. The
client runs in demand-only mode with one generator and opens no sockets.

```sh
cargo build --release --locked --bin uring-kv
python3 -B experiments/pairs/analyze.py "$(mktemp -d)/tables" --client target/release/uring-kv
```

See [independent demand](../../docs/demand.md) for the traffic profiles.
Replaying demand verifies the scheduled arrivals. The performance
measurements come from the original guest runs.

## What the archives contain

The first JSON line in each archive describes the machine and guest
checks. Each later line is one whole trial in execution order. The
[validator](analyze.py) checks the plan hash, task placement, millisecond
arrival counts, client outcomes, server receipts, frame bytes, worker
resources, admissions, file completions and hardware counter controls.
It preserves every seed, including trials with high generator lateness.

Each results directory contains the following files.

| File | Contents |
| --- | --- |
| `machine.json` | Guest and host versions, CPU siblings, binary and plan hashes |
| `trials.csv` | Measured phase, warmup, server totals and CPU sample for each trial |
| `roles.csv` | Per-thread CPU, polling, resources, load and generator distribution |
| `summary.csv` | Median of each metric, grouped by workload and layout |
| `matched.csv` | Differences and ratios within each arrival seed |
| `pairs.csv` | Median within-seed comparisons, ranges and direction counts |
| `measurements.jsonl.xz` | All raw records, including the 1 ms bins and per-stream counts |

Unprefixed client results are from phase two. `warm_` covers phase one.
`run_` covers the entire run, including warmup and drain. Server counters
do not reset at phase boundaries. `cpu_` and `pmu_` cover the inner sample.
For comparisons, a ratio divides the first arm by the second. A delta
subtracts the second arm from the first.

`on_bins_p99_over_500us_pct` and `off_bins_p99_over_500us_pct` count
fully busy and fully quiet milliseconds with at least one answered
request, respectively. Each reports the share in which answer p99
exceeded 500 µs. A transition within the millisecond excludes that bin.
