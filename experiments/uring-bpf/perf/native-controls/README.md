# Native controls after the Ubuntu upgrade

[Method and commands](../NATIVE.md) · [Per-trial observations](trials.csv) · [Medians](summary.csv) · [Replay archive](measurements.zip) · [KVM measurements](../results/summary.csv)

Ubuntu 26.10 booted `7.3.0-27-generic` on the Ryzen 9 5900HX. The running
kernel has `CONFIG_IO_URING_BPF_OPS=y` and exposes the ring callbacks in BTF.
An ordinary user completed real file reads through `io_uring`. Loading the
eBPF program from the restricted session returned `EPERM`.

**These 36 native runs cover only the unprivileged controls.** Every run
reports zero JIT bytes and zero BPF entries. The historical guest figures
come from the `extra` suite on the same kernel release. The two
environments used the same CPU numbers, seeds and workload parameters.

Each cell shows **median on-time GETs/s and median answer p99 in µs**
over four runs. The 2 ms deadline starts at client submission. Answer p99
includes verified late replies and excludes silent refusals.

| Index | Tables | Connections | Ceiling | Native | KVM |
| --- | ---: | ---: | ---: | ---: | ---: |
| Rust LSM | 1 | 8 | 700k | 208,183 / 663 | 214,804 / 637 |
| Rust LSM | 1 | 128 | 700k | 191,585 / 632 | 191,654 / 496 |
| Rust LSM | 1 | 4,000 | 700k | 191,305 / 1,962 | 200,513 / 1,972 |
| Rust LSM | 8 | 128 | 700k | 115,621 / 1,187 | 111,962 / 1,269 |
| Rust LSM | 8 | 4,000 | 700k | 110,235 / 2,273 | 107,442 / 2,326 |
| Rust LSM | 1 | 128 | 50k | 49,976 / 86 | 50,000 / 51 |
| Rust LSM | 8 | 128 | 50k | 49,802 / 372 | 50,000 / 135 |
| Hash | — | 128 | 700k | 369,947 / 126 | 539,350 / 312 |
| Hash | — | 4,000 | 700k | 316,311 / 73 | 396,661 / 1,208 |

For the Rust LSM, the median of the 20 high-load same-seed throughput
changes was −1.31% on the host. At 128 connections the query thread used
essentially a full logical CPU for both table counts. Its estimated cost
was 5.21 µs per answer for one table and 8.63 µs for eight, including
polling. Those are CPU times per reply, distinct from client latency.

The hash control had a larger difference. For example, at 4,000
connections its generator actually sent a median 316,311 GETs/s on the
host and 400,407 GETs/s in the guest. The host answered almost every send
on time. Its lower p99 came at a lower delivered load. The offered ceiling
alone does not ensure equal traffic. The guest also used a different
user space, a virtual CPU scheduler and a different ext4 backing store.
These runs cannot isolate the cost of virtualization or predict how the
eBPF path will compare on the host.

Across warm-up and measurement, 12,727,388 GETs reached the server.
Clients verified all 12,469,687 admitted replies. The other 257,701 GETs
reconciled with admission refusals. No I/O or framing errors were reported.
The initial three smoke tests are excluded.

## Replay

From the repository root, run

```sh
lab=experiments/uring-bpf/perf
out=$(mktemp -d)
unzip -q "$lab/native-controls/measurements.zip" -d "$out"
python3 -B "$lab/analyze.py" "$out/replay" "$out/host-control-sc_td2rv"
cmp "$out/replay/trials.csv" "$lab/native-controls/trials.csv"
cmp "$out/replay/summary.csv" "$lab/native-controls/summary.csv"
```
