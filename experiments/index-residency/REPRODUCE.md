# Reproducing the index residency experiments

[Results](README.md) · [Standalone comparison](results/index.html) · [Server options](../../docs/lsm.md#rust-index-options)

## Check the saved measurements

From the repository root, use a recent Python 3 on Linux.

```sh
python3 -B experiments/index-residency/replay.py
```

The replay reads [measurements.zip](results/measurements.zip), checks the
[SHA-256 digest](results/measurements.sha256), matches every trial to its
plan and binaries and regenerates the six CSV files and the offline page.
It uses the standard library and project sources, including the earlier
[mmap study](../mmap-7cddb366/measurements.zip) for shared checks. It
does not start the servers, use the network or need KVM. Use the
following command for separate output.

```sh
python3 -B experiments/index-residency/report.py --out target/verified-index
```

The archive contains per-trial compressed JSON with client and server
counters, CPU samples, per-burst timing and residency checks. Plans are
ordered. In the native runs, `main` and `cold` measure the first locked
implementations, `policy` measures unfiltered random eviction, `guard`
compares that algorithm with the frequency check, `release` uses
the final normal build, and `polling` disables idle polling for a
diagnostic. The KVM plans use the normal and eBPF builds.
`manifest.json` names the checkpoint and records binary hashes.
The three source patches apply **independently** to that revision.
Each KVM folder includes the generated `init.rs` for that run. The
last series added a configurable inter-request gap to the supervisor.
The initial pair test used a fixed gap of 19 µs. The archive omits
binaries, private snapshots, device images and kernels.

## Before collecting fresh results

The benchmark uses the split record reads from before `--table-policy`.
Run the historical server builds and guest overlays below in a checkout
of `9a62a61`. The [current warm policy](../../docs/lsm.md#choose-the-lsm-reader)
retains the index options and changes how records are read.

These are machine-specific experiments. Review the CPU IDs first.
The measurements use a Ryzen 9 5900HX with 16 logical CPUs, adjacent
SMT siblings, kernel 7.3.0-27-generic and local ext4 on NVMe. The server
uses logical CPUs 0, 2, 4, 6 and 8. The controller uses 1. The six
native generator threads use 10, 12, 14, 11, 13 and 15. Redis runs
its main thread on 2 with four I/O threads on 0, 4, 6 and 8. It uses
the same generated values and the RESP variant of the same traffic
generator. See [bench.py](bench.py) and the [Redis setup](../redis-why-7cddb366/RESULTS.md).
Use a private Redis 8.0.5 executable via `REDIS_SERVER` or the existing
`target/redis-bin` extraction. Each trial starts a fresh instance on
loopback with persistence disabled and a private control socket.
The scripts expect fresh run names under `target/read-path`.
Allow about 300 MiB per KVM boot for its disposable image and boot files.

For native tests allow loopback TCP, file `io_uring` and sufficient
`RLIMIT_MEMLOCK` for the chosen indexes. The largest locked index here
requires 1,056 KiB. Use disposable immutable snapshots. The scripts
create these on demand. The results include the disk work that
actually happened during the measured interval. Running these tests
in parallel would invalidate the CPU comparisons.

## Prepare the releases

The commands below use an already populated offline Cargo cache. From
the project root, build the clients and three historical source trees
under a fresh `target/read-path`. The ordinary client is built from
the checkpoint. The other two add the existing RESP adapter or the
[access patterns](client.patch). No client combines different streams.

```sh
set -eu
here=experiments/index-residency
lab="$PWD/target/read-path"
ref=eb196045dded4b2f95903339b75b169ecad88972577065848aae87d352e98c44
python3 -B "$here/clients.py"
for stage in fixed next chosen
do
    mkdir -p "$lab/$stage/source"
    git archive "$ref" Cargo.toml Cargo.lock build.rs src tests lsm-reader |
        tar -x -C "$lab/$stage/source"
    unzip -p "$here/results/measurements.zip" "source/$stage.patch" |
        patch -s -p1 -d "$lab/$stage/source"
    cargo build --locked --release --offline --target-dir "$lab/$stage/build" \
        --manifest-path "$lab/$stage/source/Cargo.toml"
    cp "$lab/$stage/build/release/uring-kv" "$lab/$stage/"
done
cargo build --locked --release --offline --features tuning-lab --target-dir "$lab/next/build" \
    --manifest-path "$lab/next/source/Cargo.toml"
cp "$lab/next/build/release/uring-kv" "$lab/next/lab"
cargo build --locked --release --offline --features tuning-lab --target-dir "$lab/chosen/build" \
    --manifest-path "$lab/chosen/source/Cargo.toml"
cp "$lab/chosen/build/release/uring-kv" "$lab/chosen/lab"
```

The current project source also builds the final Rust binary directly
with `cargo build --locked --release`. Compare the trial configuration,
engine and counts when changing compilers or paths. A local rebuild may
have a different executable digest.

## Run the native suites

```sh
python3 -B "$here/bench.py" main --seed 53100 --matched --binary "$lab/fixed/uring-kv"
python3 -B "$here/pairs.py" cold --seed 55100
python3 -B "$here/bench.py" policy --seed 56100 --reps 5 --ms 1600 \
    --binary "$lab/next/lab" --records 65536 \
    --variants buffered first locked advisory-96 forget-96 buffered+fences locked+fences advisory-96+fences \
    --patterns stable shift skew uniform
python3 -B "$here/bench.py" guard --seed 58100 --reps 5 --ms 1600 \
    --binary "$lab/chosen/uring-kv" --previous "$lab/next/uring-kv" --records 65536 \
    --variants buffered buffered+fences random-96 advisory-96 random-96+fences advisory-96+fences advisory-24+fences \
    --patterns stable shift skew uniform
python3 -B "$here/bench.py" release --seed 59100 --reps 5 --ms 2000 --matched \
    --binary "$lab/chosen/uring-kv" \
    --variants checkpoint buffered first buffered+fences advisory-96+fences locked locked+fences hash redis
python3 -B "$here/bench.py" polling --seed 60100 --reps 4 --ms 1600 \
    --binary "$lab/chosen/lab" --records 65536 \
    --variants buffered buffered-parked buffered+fences buffered+fences-parked \
    locked locked-parked locked+fences locked+fences-parked hash hash-parked
python3 -B "$here/report.py" --local main cold policy guard release polling --out "$lab/native"
```

The original suites through `guard` sampled process memory. The final
`release` suite additionally reads the snapshot's mapped RSS from
`/proc/PID/smaps` once per run, immediately after the second CPU sample.
New runs collect this extra field in any suite.

## Run the KVM suites

Build the [guest tools](../uring-bpf/README.md#run-it) and
[eBPF executable](../../docs/lsm.md#choose-the-lsm-reader) in the main
checkout. The VM needs `/dev/kvm` access and a kernel with built-in
virtio block, ext4, BTF and `io_uring` struct ops. The default is the
guest kernel named in [kvm.py](../uring-bpf/perf/kvm.py). Use `--kernel`
to supply its path. Start with `flash.py kvmpilot pilot --bursts 3`
to check local prerequisites. The [guest supervisor](flash.rs) is
built in the run directory from the shared setup and output routines
and the normal Rust release dependencies. Use the same compiler for both.

```sh
cargo build --release --locked --offline
cargo build --release --locked --offline --features ebpf --target-dir target/ebpf
cp target/ebpf/release/uring-kv "$lab/chosen/uring-ebpf"
for i in 1 2 3
do
    python3 -B "$here/flash.py" "kvmburst$i" burst --seed "$((57000+i*100))" --bursts 64
done
for i in 1 2 3
do
    python3 -B "$here/flash.py" "kvmpair$i" pair --seed "$((57300+i*100))" --reps 40
done
for i in 1 2 3
do
    python3 -B "$here/flash.py" "kvmgap$i" gap --seed "$((57600+i*100))" --reps 40
done
python3 -B "$here/report.py" --local kvmburst1 kvmburst2 kvmburst3 kvmpair1 kvmpair2 kvmpair3 \
    kvmgap1 kvmgap2 kvmgap3 \
    --out "$lab/guest"
```

The host runs QEMU as an ordinary user. The guest has no external
network. Its only block device is a new private ext4 image built by `mkfs.ext4`
from the fixture. The launcher requires a read-only file descriptor
with `O_DIRECT` and uses [QEMU's direct cache mode](https://www.qemu.org/docs/master/system/invocation.html).
The guest mounts this device read-only and uses its own loopback TCP.
The guest alone loads the eBPF program and forces page reclaim.

A scan can place index and record bytes in the same large folio. Before
validation the supervisor uses its own file descriptor to read each
index's first and last 4 KiB pages individually where separation matters.
It then checks that exactly those 16 pages are resident. After validation
and priming it requests eviction of the test ranges with
[POSIX_FADV_DONTNEED](https://man7.org/linux/man-pages/man2/posix_fadvise.2.html).
In the stale case it first uses [process_madvise](https://man7.org/linux/man-pages/man2/process_madvise.2.html)
with `MADV_PAGEOUT` on the seven verified index mappings of its own
server child. An untouched observer mapping checks the required state
with [mincore](https://man7.org/linux/man-pages/man2/mincore.2.html)
before each burst. This observation is a point-in-time check. No
machine-wide cache flush or guest write access to host storage is used.

The [verifier](verify_flash.py) checks every issued key, fixture
partition, operation count and device observation available in the raw
records. The guest checks each ID, status, length and value before
emitting its result. A rejected request, missing reply or unexpected
residency fails the run. The guest counts block reads and 512-byte
sectors around each burst, waiting for device activity to drain before
sampling. Host byte counts come from the QEMU process and include
preparation, so use them as a cross-check only. The host path includes
QEMU, the host filesystem and the NVMe device, including any device
cache. These timings include the full guest and host storage path.

## Package and inspect fresh measurements

Once the suites above finish, generate a separate archive and an
offline page. The archiver expects the three source trees, Redis
executable and all the measured binaries prepared above. It refuses
to overwrite an existing archive. The page needs no web server.

```sh
out="$lab/fresh"
mkdir -p "$out"
python3 -B "$here/freeze.py" "$out/measurements.zip" cold guard \
    kvmburst1 kvmburst2 kvmburst3 kvmgap1 kvmgap2 kvmgap3 \
    kvmpair1 kvmpair2 kvmpair3 main policy polling release
(cd "$out" && sha256sum measurements.zip > measurements.sha256)
python3 -B "$here/report.py" --archive "$out/measurements.zip" --out "$out"
python3 -B "$here/dashboard.py" "$out"
node "$here/check-dashboard.mjs" "$out/index.html"
```

The last command exercises every view and workload with Node.js.
The browser and the offline replay do not require Node.js.
