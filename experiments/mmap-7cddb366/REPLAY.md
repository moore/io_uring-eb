# Replaying the mapped index experiment

This archive contains the unmodified Rust snapshot under `source/`, two independent diagnostic diffs, the client protocol adapter, server and fixture checksums, test logs, the runners and every measured trial. Nothing here installs an eBPF program. Executables and database images are omitted. The benchmark creates them locally.

## Audit the original observations

Unpack `measurements.zip` into an empty directory. Start there with Linux, Python 3.11 or later and GNU patch. The audit uses only the standard library and reads local files. It does not require Rust, a Redis installation, server privileges, TCP access or io_uring.

```sh
sha256sum -c SHA256SUMS > audit-files.log
python3 -B audit.py
python3 -B show.py main scale matched matched10 budget miss
```

The audit verifies source hashes and both diffs, revalidates the scheduled observations and run counters, then reconstructs `warm.csv`, `paired.csv`, `cold.csv`, both per-trial CSVs and `results.html`. Source checks refer to the supplied, unmodified snapshot. Keep the original `host.json` and `runs` together. `audit.py` explicitly checks the original executable identities. For a fresh run use `analysis.py` and `chart.py` directly.

## Build an independent copy

Use the paths below from that extracted directory. The source and the build directory stay separate. Do not use a production snapshot. The lab trusts that every input file stays immutable while the process has it mapped. Modifying or truncating a mapped input can invalidate Rust slice assumptions or terminate the server. There is no signal recovery or writer coordination in the patch.

Use Linux with 4 KiB pages, unrestricted regular-user io_uring and loopback TCP. The storage test needs a local, block-backed file system with observable eviction. The recorded machine had ext4 on NVMe. Allow about 2 GiB of free space plus the Cargo cache and build products. Install a current Rust toolchain with rustfmt and clippy, Python, taskset, GNU diff and patch, and Redis 8.0.5. The benchmark assumes at least 4,100 available connections for Redis and 4,000 TCP clients. Use sufficient descriptor limits. The original Rust and Redis details are recorded in `host.json`.

```sh
set -e
mkdir fresh
cp -R source fresh/
cp *.py *.patch resp.rs test-mapped.sh fresh/
cd fresh/source
export REDIS_SERVER="$(command -v redis-server)"
cargo fetch --locked
python3 -B ../prepare.py
python3 -B ../large.py
python3 -B ../fixtures.py > ../fixtures.json
python3 -B ../resident.py
mv ../lab ../copy-control
python3 -B ../build-mapped.py
python3 -B ../manifest.py
bash ../test-mapped.sh
```

The original stock executable was already built in the repository and copied intact. In a fresh directory `prepare.py` builds it first and then builds the Redis client in a scratch tree. The offline Cargo commands after `cargo fetch` use the pinned lockfile. Skip the fetch if those crates are already cached. Ensure `REDIS_SERVER` is an executable with a working runtime library path. Preserve the name `redis-server` when it is a symlink to a multi-call binary.

`resident.py` regenerates `copy.patch` and builds the earlier RAM-copy control from the original source. `build-mapped.py` resets the scratch sources and applies only `mapped.patch`. The measured benchmark client for every Rust variant is the unmodified executable. `test-mapped.sh` runs the binary-key and constrained-buffer tests under all four modes. The full ignored suite includes deliberate truncation and must run with the ring reader only.

## Run the measurements

Continue in `fresh/source`. The placement in `run.py` uses five server cores and six generator threads on three other physical cores. The Redis harness always puts its command thread on logical CPU 2. The Redis comparison uses five total service threads. The Python probe runs on the first generator CPU. Check the topology before using this placement on another machine. If adapting the CPU lists, keep the query thread on CPU 2 or also update Redis pinning and its verification in `run.py` and `redis_case.py`. The archived results describe only the recorded machine.

```sh
python3 -B ../run.py pilot
python3 -B ../run.py main scale miss
python3 -B ../run.py budget matched matched10
python3 -B ../cold.py cold-pilot
python3 -B ../cold.py cold
python3 -B ../analysis.py
python3 -B ../chart.py
```

Run one group at a time. Allow the private processes to drain. The runners use fresh loopback ports and start a new server per trial. Only a Redis instance whose PID matches the private control socket is populated. No system Redis data is used. The archive has no dependency on that server for reanalysis.

The scheduler records its exact plan and writes a file per trial, including the client observations and the server summary. The same command can resume a partial run after verifying completed records. Always start with an empty `runs` directory for an independent reproduction. Pilot files are excluded from the results. Each measured warm trial has two consecutive 2 s phases. The first warms the workload. The second supplies throughput, answer latency and refusal figures. The file operations cover both phases. The two CPU snapshots span approximately 1.8 s inside the second phase. The storage counter starts before the client launches and ends at the second snapshot.

`cold.py` writes a separate, byte-identical copy of the large eight-table file in 4 KiB pieces. It checks the SHA-256 digest before use. It never drops the system page cache. It only advises eviction of index ranges in that copy after the server is warm. It checks all 264 index pages, along with both pages containing the hot record. If Linux cannot establish the requested residency the test fails. The observation mapping has a separate file descriptor. Only that observer receives random-access advice. The server retains its normal readahead settings.

The raw cold files retain bitmaps before and after, request timing, the query thread's fault counts, server storage counters and completion accounting. The Python client deliberately waits up to three seconds to observe late replies even though it sends a 2 ms budget. Each trial includes 24 completed warm-up hits followed by exactly one miss and one hot hit. The primed control issues one extra miss before warm-up to touch every page on that search path. `mincore` shows a point-in-time snapshot. A page can change state after observation.

## Reading file names

The common suffix `5` means five server cores. `r5` is Redis, `h5` is the stock hash index and `l15` or `l85` is the stock one- or eight-table reader. `b15` and `b85` use the experimental binary in ring mode. Prefix `m` uses borrowed mapped pages, `c` copies mapped pages and `n` adds one ring NOP before a mapped search. `x115` and `x815` come from the separate RAM-copy control with a page-only substitution mask of 1.

A warm filename includes the tag, streams, seed, phase length, nominal load, miss interval, batch cap and record count, plus an explicit deadline for the budget and matched10 groups. A cold filename includes the mode, residency condition, stream count and block seed. `plan.json` specifies the order. Each block shuffles the variants. Each client still owns its own TCP stream and keys. Rates are ceilings, so faster runs can reach a different number of keys from the same seeded sequence.
