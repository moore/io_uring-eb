# How uring-kv stores a database

[File layout](#file-layout) · [Worked example](#worked-example) ·
[Lookup](#how-a-get-finds-a-value) · [Capacity](#capacity-and-memory) ·
[Hash fixture](#hash-fixture-directory)

The static log-structured merge tree (LSM) used in the two-host
benchmarks stores one logical key-value table in **one immutable file**.
The file begins with `UKVLSM1\n` and contains up to eight **runs**.
Each run is a sorted sequence of keys with its own index and record area.
A GET searches runs from newest to oldest. The first exact match
decides the result, including a deletion.

The code calls each run a `Table` and the builder calls the count
`--tables`. This document uses *run* for the physical unit and *row*
for one stored version of a key. A key can occupy several rows across
runs but have at most one visible value.

**The main scaling constraint is the number of rows.** With the
benchmark's eight-byte keys and 128-byte values, filling all eight
runs produces a file of about 1.25 GiB. The [capacity calculations](#capacity-and-memory)
show how this changes with value size.

The builder publishes the file offline. There is no mutable tree,
write-ahead log, compaction, transaction timestamp or separate manifest.
Run order alone determines precedence. Keep the file unchanged for the
lifetime of the server. The older [hash fixture](#hash-fixture-directory)
uses a separate directory layout.

## File layout

All multibyte integer fields are unsigned and big-endian. Keys and
values are raw bytes. A format page is **4,096 bytes**. Offsets count
bytes from the start of the file unless a field specifies another base.
Ranges use an exclusive end.

```text
File
  byte 0       [32-byte file header | padding to byte 4,096]
  byte 4,096   [run 0, newest] [padding] [run 1] ... [oldest run] EOF
                 │                         ▲
                 └── next (absolute) ──────┘

One run, starting at byte B
  B            [32-byte run header | up to 254 index entries]
  B + 4,096    [up to 256 more entries per page, if needed]
               [unused bytes in the last index page]
  D            [record 0][record 1] ... [record N−1]
  E            end of packed data

Entry i        [8-byte key prefix][8-byte offset r] ───┐
Record i       [8-byte metadata][full key][value]      │
               ▲                                       │
               └────────────── D + r ──────────────────┘
```

The file header gets a page of its own. A run header **shares** its
page with the first index entries. Only run starts and the starts of
record areas need page alignment. Records can cross page boundaries.
The builder zero-fills padding. Readers ignore it and require reserved
fields inside headers to be zero.

### File header

| File byte | Width | Field | Meaning |
| ---: | ---: | --- | --- |
| 0 | 8 | Magic | ASCII `UKVLSM1` followed by one line feed (`0a`) |
| 8 | 4 | Run count | 1–8, including empty runs |
| 12 | 4 | Largest value | Exact maximum byte length among all stored puts, even shadowed ones. Zero if none have a nonempty value. |
| 16 | 8 | First run | Always 4,096 |
| 24 | 8 | File size | Exact length in bytes including padding. The parser accepts sizes from 8,192 through `2^63 − 1`, subject to the run and record limits below. |

### Run header and index

| Byte relative to run start `B` | Width | Field | Meaning |
| ---: | ---: | --- | --- |
| 0 | 8 | Next run | Absolute byte offset of the next older run, zero for the last run |
| 8 | 4 | Row count `N` | 0–1,048,575, including tombstones |
| 12 | 4 | Reserved | Zero |
| 16 | 8 | Record bytes `L` | Combined length of all packed records, excluding the index and alignment padding |
| 24 | 8 | Reserved | Zero |

The index immediately follows the header. Entry `i` starts at
`B + 32 + 16 × i`, with `0 ≤ i < N`.

| Byte relative to entry | Width | Field | Meaning |
| ---: | ---: | --- | --- |
| 0 | 8 | Prefix | First eight bytes of the key, padded on the right with zeros for short keys |
| 8 | 8 | Record offset `r` | Relative to **this run's record area**. Points to the record metadata. |

The following is enough to calculate every boundary. `align(x)` rounds
up to a multiple of 4,096 and leaves an aligned value unchanged.

```text
index_bytes = align(32 + 16 × N)
D           = B + index_bytes
E           = D + L
record(i)   = D + entry[i].r
```

For a nonfinal run, `next` must equal `align(E)`. For the last run,
`next` must be zero and `E` must equal the file size. There is no final
rounding or footer. An empty run has one index page, `L = 0` and `D = E`.
Its header still links to the next run, if any.

### Packed record

| Byte relative to `record(i)` | Width | Field | Meaning |
| ---: | ---: | --- | --- |
| 0 | 2 | Key length `K` | 1–256 bytes |
| 2 | 1 | Kind | `0` for put, `1` for tombstone |
| 3 | 1 | Reserved | Zero |
| 4 | 4 | Value length `V` | 0–16,777,216 bytes (16 MiB). Must be zero for a tombstone. |
| 8 | `K` | Key | Entire key, including any bytes copied into the index |
| `8 + K` | `V` | Value | Opaque bytes of the put |

Records follow index order without gaps. The first relative offset is
zero. Each subsequent offset equals the preceding offset plus
`8 + K + V` for that record. The final record ends at `E`. Values have
no terminator or checksum. A put with `V = 0` is a hit with an empty
value. Only the kind byte distinguishes it from a tombstone.

## Worked example

This is the [byte-for-byte fixture in the builder tests](../src/lsm/tests.rs).
The two keys `01` and `0100` have the same eight-byte prefix. The newer
run deletes one and stores an empty value for the other.

Run these commands from the repository root. The JSON strings represent
hexadecimal bytes. The order of `--run` arguments is newest first.
The builder sorts each run and rejects duplicate keys within it.

```sh
cargo build --release --locked --bin uring-kv
work=$(mktemp -d)
printf '%s\n' '{"key":"0100","value":""}' '{"key":"01","value":null}' > "$work/new"
printf '%s\n' '{"key":"01","value":"ff00"}' > "$work/old"
target/release/uring-kv lsm-build "$work/db.lsm" --run "$work/new" --run "$work/old"
wc -c < "$work/db.lsm"
od -Ax -tx1 -v -j 4096 -N 64 "$work/db.lsm"
od -Ax -tx1 -v -j 8192 -N 19 "$work/db.lsm"
```

The file is **16,395 bytes**. File offsets below are decimal. The
first column printed by `od -Ax` is hexadecimal.

| Run | Start `B` | Rows | Record start `D` | Length `L` | End `E` | Next |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Newer | 4,096 | 2 | 8,192 | 19 | 8,211 | 12,288 |
| Older | 12,288 | 1 | 16,384 | 11 | 16,395 | 0 |

| Entry at | Prefix (hex) | `r` | Record at | Metadata (hex) | Key | Value |
| ---: | --- | ---: | ---: | --- | --- | --- |
| 4,128 | `0100000000000000` | 0 | 8,192 | `0001 01 00 00000000` | `01` | Tombstone |
| 4,144 | `0100000000000000` | 9 | 8,201 | `0002 00 00 00000000` | `0100` | Empty put |
| 12,320 | `0100000000000000` | 0 | 16,384 | `0001 00 00 00000002` | `01` | `ff00` |

For `GET 0100`, the first record's prefix matches but its full key
`01` sorts earlier. The second entry points to `8,192 + 9 = 8,201`.
Its value starts at `8,201 + 8 + 2 = 8,211` and has length zero.
This is a hit. For `GET 01`, the first record is an exact tombstone,
so the search returns a miss without consulting the old put. The file
header still records a largest value of two bytes.

To check all bytes and both lookup results with the repository test, run
`cargo test --locked --bin uring-kv v1_layout_matches_the_published_offsets`.

## How a GET finds a value

Order keys lexicographically as unsigned bytes. If one key is a proper
prefix of the other, the shorter one sorts first. Each run's full keys
must be strictly increasing. Equal index prefixes are legal, including
across page boundaries.

1. Start with the newest run. Skip empty runs.
2. Find the candidate index page. The default Rust reader builds a
   directory of full boundary keys at open time. It skips a run if
   the key is outside the run's range. Otherwise it chooses the first
   page whose last key is at least the target. Without the directory,
   the reader starts on the run's header page and binary-searches
   additional pages as needed.
3. Compare the target's padded prefix with entries on that page.
   Different prefixes settle the order. Equal prefixes require
   checking the key in the record, even for an eight-byte query.
   A mismatch continues the search. More than one candidate may need
   a record read.
4. On an exact match, return the put's value or stop with a miss for
   a tombstone. Only absence from the run allows following `next`.
   Exhausting the runs yields a miss.

The [shared search code](../lsm-reader/src/lib.rs) checks the first and
last entries of a page, then bisects the interior. At most 254 interior
entries remain, so eight bisections suffice after those two probes.
The index page stays available while the reader checks a candidate.

### What the file leaves to the reader

The choice of [reader policy](lsm.md#choose-the-lsm-reader) changes
I/O and memory use. All three read the same file. The file contains
no policy flag, page directory or record history bitmap.

| Policy | Index strategy | On a prefix match |
| --- | --- | --- |
| `warm` | Rust locks run indexes and builds the page directory by default. Both choices are configurable. | On first use, read the entire packed candidate through buffered `io_uring`, including the value even if the key turns out to differ. Later probes can use `mmap`. |
| `mlock` | Rust builds the directory and locks the entire snapshot mapping. | Inspect the mapped record directly. |
| `cold` | eBPF searches the run's index pages through `io_uring` without the directory. | Read up to 264 bytes for metadata and key. On an exact nonempty hit, the server reads the value separately. |

The index stores a start offset but no length. Rust normally subtracts
two adjacent offsets to get the packed length. For the final entry of
a page, it uses a record end saved during validation. This avoids
fetching the next index page just to get that boundary.

## Capacity and memory

**Row count is the first limit for small values.** The current reader
and writer enforce at most `8 × 1,048,575 = 8,388,600` physical rows per
file. Tombstones and older versions consume slots. The limit applies
even though the file uses 64-bit offsets and 32-bit count fields.

Each row costs `16 + 8 + K + V` bytes before file and run headers and
padding. With eight-byte keys this is **32 bytes plus the value**.
A 128-byte value therefore costs 160 bytes per row, including a
144-byte packed record and a 16-byte index entry. A 4 KiB value
occupies a 4,112-byte packed record that necessarily spans pages.

### What fits in one generated file

The [numeric builder](../src/lsm.rs) encodes keys `0..records` as
eight-byte big-endian integers. It places key `k` in run `k % tables`.
With 16 keys and four runs, run 0 holds `0, 4, 8, 12` and run 1 holds
`1, 5, 9, 13`. A GET for 9 falls in the range of run 0, so the reader
searches it before finding 9 in run 1. This exercises multi-run searches
without creating old versions or tombstones.

These are calculated logical sizes for eight equal runs. The index
column includes run headers and index padding. Total file size includes
the file header page and all alignment gaps.

| Physical rows | Value bytes | Total run indexes | Exact file bytes | File size |
| ---: | ---: | ---: | ---: | ---: |
| 49,152 | 128 | 800 KiB | 7,901,184 | 7.54 MiB |
| 65,536 | 4,096 | 1,056 KiB | 270,569,472 | 258.04 MiB |
| 8,388,600 | 128 | 128.03 MiB | 1,342,214,000 | 1.25 GiB |
| 8,388,600 | 4,096 | 128.03 MiB | 34,628,177,904 | 32.25 GiB |

A maximum run has 4,097 index pages. Without the directory, the
current search visits at most 14 index pages per run, including the
first. The [bounded traversal test](../lsm-reader/src/tests.rs) also
covers the case where all key prefixes collide. Increasing the row or
run limits would require checking the traversal bounds and the
[eBPF read budget](../experiments/uring-bpf/shared.h) together.

### What grows with the database

| Stage | Cost in the current implementation |
| --- | --- |
| Offline build | The builder collects one run at a time. JSON imports hold the decoded keys and values for that run in RAM while sorting. Numeric fixtures keep keys and descriptors and generate values into reusable scratch space. |
| Open, all policies | The [validator](../src/lsm.rs) reads every index page and probes every record, including shadowed rows. Each probe reads `min(264, E − record_start)` bytes. It can include value bytes or cross into later records. Opening a large file can bring substantial data into the page cache even under `cold`. |
| Rust mappings | Both `warm` and `mlock` map the entire file into virtual address space and require 4 KiB system pages. Only `mlock` pins the entire mapping. Default `warm` pins the index pages. [Other index modes](lsm.md#rust-index-options) can reduce this requirement. |
| Rust metadata | The reader keeps one 8-byte record end per index page. The [page directory](../src/server/worker/fences.rs) stores the first full key of each nonempty run and the last full key of every populated index page. |
| Warm record history | [One bit per row](../src/server/worker/cache.rs), rounded up to 64-bit words per run, takes 1 MiB at the row limit. A set bit means a previous read succeeded. After eviction, a later mapped load can still fault and block a query worker. |

The validator checks the file header and size, chain, reserved fields,
record bounds and contiguity, strict key ordering, prefix agreement
and the exact maximum value length. The format provides no integrity
check for the contents of a value. Validation failure stops startup.

## Hash fixture directory

The alternative [hash fixture](../src/fixture.rs) serves numeric keys.
The directory contains two files. The server builds a hash map of all
keys and ranges in RAM at open time. It reads values by offset.

| File | Layout |
| --- | --- |
| `index.bin` | Eight-byte magic `UKV1IDX\n` followed by a sequence of 20-byte entries |
| `records.bin` | Raw value bytes, with no per-value header |

Each entry contains a big-endian `u64` key, a `u64` byte offset into
`records.bin` and a `u32` value length. The loader requires unique
keys, complete entries and ranges within the data file. The same
16 MiB value limit applies. Entries need no sort order. There are
no runs, tombstones or version selection in this format.

## Implementation references

- [Layout constants, encoding and parsing](../lsm-reader/src/format.rs)
- [Offline construction and startup validation](../src/lsm.rs)
- [File mappings and record boundaries](../src/server/worker/mapped.rs)
- [Snapshot and TCP specification](../SPEC.md#snapshot)
