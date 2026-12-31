# How many tables should a GET search?

**2026-12-31** · [Probe](probe.cc) · [All 72 cases](results.csv) ·
[Earlier server measurements](../index-residency/README.md) ·
[Design decisions](../../docs/storage-research.md)

A key that hits in the fifth table is absent from the first four.
Those negative lookups make filters interesting even in a workload
with very few misses. The [current directory](../../src/server/worker/fences.rs)
narrows each candidate table to one page. This experiment counts how
often that page would be needed with different table layouts and
filters. **It measures logical index page visits only.** It does not
run a LevelDB database, submit I/O or estimate throughput or p99.

## Results

All layouts have eight tables of 8,192 distinct keys each. Each filter
below uses LevelDB 1.23 at ten bits per key. The memory column counts
encoded filter bytes, excluding containers, the existing directory and
allocator overhead. The mix gives 95% weight to a uniform hit and 5%
to the benchmark's out-of-range miss. The in-range miss column is a
separate test.

| Numeric key layout | Filters | Extra bytes | Pages per hit | Pages per in-range miss | Pages per GET in mix |
| --- | --- | ---: | ---: | ---: | ---: |
| Current interleaving | None | 0 | 4.500 | 7.999 | 4.275 |
| Current interleaving | One per table | 81,928 | 1.011 | 0.028 | 0.960 |
| Current interleaving | One per index page | 82,232 | 1.326 | 0.003 | 1.260 |
| Recent run + partitioned base | None | 0 | 1.875 | 2.000 | 1.781 |
| Recent run + partitioned base | Recent run only | 10,241 | 1.003 | 1.004 | 0.953 |
| Recent run + partitioned base | All tables | 81,928 | 1.003 | 0.007 | 0.953 |
| Eight disjoint ranges | None | 0 | 1.000 | 1.000 | 0.950 |

On the existing layout, a table filter eliminated **228,647 of the
229,348 unnecessary page visits** across all successful lookups.
The directory already removes every out-of-range miss. All savings in
the 95/5 mix therefore came from hits. The exhaustive 4.274594 baseline
is close to the [sampled server result](../index-residency/results/summary.csv)
of 4.27576 for `release`, `buffered+fences` at 65,536 keys and 700k/s.

On the partitioned base with one recent run, a filter on the recent run
alone matched all eight filters for hits. The remaining target in the
base is always present when a hit reaches it. Filtering the base still
helped greatly on in-range misses. The preferred filter placement thus
depends on what misses look like.

## What changed between runs?

* **Layout.** `modulo` assigns sorted rank `k` to table `k % 8`, as in
  [our generator](../../src/lsm.rs). For `delta`, table zero keeps
  every eighth key. The remaining seven tables partition the sorted
  remainder into disjoint ranges. For `ranges`, all eight partition
  sorted order. The latter two are hypothetical layouts. There are no
  duplicate versions or deletes in this enumeration.
* **Keys.** The main case uses the eight-byte big-endian IDs from zero
  to 65,535. The controls use sorted random eight-byte strings
  (`mt19937_64`, seed 7123) and a shared eight-byte `tenant-1` prefix
  followed by the original ID. Each case checks every present key, one
  absent key above the maximum, and all 65,535 gaps. A gap probe appends
  a zero byte to the preceding key. These misses share its prefix.
* **Page selection.** Check the table range, optionally consult the
  table filter, select the first page maximum at or above the query,
  optionally consult the page filter, then count a page visit and
  check the exact key. There are 254 rows on the first page and up
  to 256 on each following page. This model excludes directory CPU
  time, candidate key reads and payload reads.
* **Filter placement.** LevelDB's [point lookup](https://github.com/google/leveldb/blob/main/table/table.cc#L214-L234)
  optionally tests a filter after locating a candidate data block. Its
  [filter groups](https://github.com/google/leveldb/blob/main/doc/table_format.md#filter-meta-block)
  follow physical block offsets. Our experiment uses the same
  [Bloom filter policy](https://github.com/google/leveldb/blob/main/util/bloom.cc)
  with boundaries chosen for our file. Neither grouping reproduces
  LevelDB's on-disk layout.

At ten bits per key in the interleaved layout, table and page filters
gave 0.979 and 0.980 pages/GET on random keys, versus 0.960 and 1.260 on
numeric keys. With the common prefix the counts were 0.965 and 1.363.
False positive rates depend on key bytes and grouping. A result on the
numeric fixture alone would give misleading guidance.

## Reproduce

The probe is standalone C++ to call the LevelDB public API. The server
has no new dependency. With LevelDB headers and the library available
on the usual search paths, run from the repository root.

```sh
d=target/leveldb-lessons
e=experiments/leveldb-routing
mkdir -p "$d"
g++ -std=c++17 -O2 -Wall -Wextra -Werror "$e/probe.cc" -lleveldb -o "$d/probe"
"$d/probe" > "$d/replay.csv"
cmp "$e/results.csv" "$d/replay.csv"
```

The recorded run used GCC 15.3 and Ubuntu `libleveldb-dev` and
`libleveldb1d` version `1.23-6` on x86-64, extracted under the build
directory. Different filter implementations can give different counts.
