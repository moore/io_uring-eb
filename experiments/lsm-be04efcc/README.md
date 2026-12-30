# Static LSM benchmark archive

This experiment compares the same Rust GET server with a resident
hash index and with one, two, four or eight immutable sorted tables.
Read the [design and findings](../../docs/lsm.md). The measurements
are specific to this machine, Linux page cache and client policy.

* [Offline report](results.html) embeds all 90 rows. Download and
  open it in a browser to change workload and metric.
* [Summary](summary.csv) has one row per workload and index. Each field
  is the median of five runs except the explicitly named min and max.
  Latencies include every verified answer. Timeouts count both late
  and unanswered GETs as a percentage of sends.
* [Paired changes](paired.csv) compares each sorted index with the
  hash control **within each seed** before taking the median.
  A negative rate change means fewer timely replies.
* [After eviction](eviction.csv) shows median counts per 100 ms.
  `goodput` is scaled to replies per second. The other traffic columns
  are counts in the interval and the medians can come from different runs.
* [Raw measurements](measurements.zip) contains the driver, exact
  configurations, machine description, compressed trial JSON, extra
  controls and replay scripts. No executables or database files are
  required for offline analysis.

## Replay without running a server

From the repository root, use a fresh directory. The Python scripts
use the standard library. The paths in the remainder of this file
are relative to the extracted archive.

```sh
dest=$(mktemp -d)
python3 -m zipfile -e experiments/lsm-be04efcc/measurements.zip "$dest"
cd "$dest"
python3 scripts/results.py matrix replay
python3 scripts/tune_report.py matrix hash --trials-csv replay/trials.csv
python3 scripts/tune_report.py controls/hash before --repeat repeat
python3 scripts/tune_report.py controls/rate hash
python3 scripts/tune_report.py controls/tail before --repeat repeat
```

Open `replay/results.html` directly. The links to the CSVs use
neighboring files. The archive download link points to the original
ZIP, which is distributed alongside the published HTML.

The raw `config.case` array contains connection count, server physical
cores, generators, value bytes, miss interval, server target in µs
and rate ceilings by phase. `hello` holds calibration, CPU assignments
and the chosen bounds. `phases` and `samples` are benchmark results,
`cpu` stores two scheduler snapshots and `server` holds final counters.
`runtime_read_bytes` covers readiness to the second scheduler sample.
File counters include warmup. The per-GET denominator is `completed`.

## Repeat the live experiment

On a host permitting loopback TCP and ordinary-user `io_uring`,
build the repository with `cargo build --release --locked`. In the
extracted directory set `KV` to the absolute path of the new release
binary. Set `BEFORE` to the release executable built from commit
`588c9fe3bef0b731cb920c247c0b440cdb4a59932f89a03c81f9967402bb9ae9`
for the separate compatibility control.

```sh
python3 scripts/lsm_baseline.py --binary "$KV" --cpu-map 0,2,4,6,8 \
    --pairs 5 --ms 1000 --out rerun
python3 scripts/results.py rerun rerun
python3 scripts/controls.py --binary "$KV" --prior "$BEFORE" --out extra
python3 scripts/controls.py --binary "$KV" --prior "$BEFORE" --out extra --tail-check
python3 scripts/binary_check.py "$KV"
```

The main comparison uses seeds 88001–88005. The controls use
88101–88105. The hash check runs the previous server twice and the
new hash path once in each group. The rate check compares 128 and
1,024 connections at both 300,000 and 700,000 GETs/s after eviction
with 65,536 records. After seeing a p99 shift in the first five hash
pairs, we separately repeated the 1,024-connection comparison with
ten fresh seeds (88201–88210). All controls use the new client.
The independent binary test encodes a separate eight-table fixture
in Python, checks every byte against Rust's output and verifies GETs
against a newest-first reference map.

### Build and host

* Rust 1.98.1, Cargo 1.98.1, Python 3.14.4. Standard release profile,
  default features. The recorded kernel and CPU topology are in
  `matrix/machine.json`.
* Client and server SHA-256
  `be04efcc83b9d58cc5faf2fe9d9ef40fab24b0ac3d0314b82abf36cc84a75805`.
* After adding more tests, the final rebuild produced SHA-256
  `7cddb366c3e2019d15ac03fd434e87f3633700d96bb6f5d126babb5c3cdfcba9`.
  Removing symbols and the GNU build ID from each executable with
  `objcopy --strip-all --remove-section=.note.gnu.build-id` produced
  byte-identical files with SHA-256
  `873a2dc3e84a83e9873d52cab5e7594fe3a35763484edbb42e21903f788251f9`.
* Previous server SHA-256
  `6e700dc45d3e85466dba071bd9bc1d184a5a86f2ff4ef844d679a11e4eab0c81`.
