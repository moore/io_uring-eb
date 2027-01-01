# Read-only GET protocol

This specification covers the [current implementation](DESIGN.md).
A Linux process serves a single immutable snapshot to trusted TCP
clients. Updates, replication, authentication and automatic retries
are outside this protocol. All integer fields are unsigned and
big-endian. TCP has no message boundaries.

## Snapshot

The [database format guide](docs/snapshot-format.md) includes a layout
diagram, a byte-for-byte example and capacity calculations.

Pass a hash fixture directory or a single static LSM file to `serve`.
Keep the snapshot unchanged for the lifetime of the server. Both formats
allow zero-byte values and values up to 16 MiB. The server checks the
[buffer budget](DESIGN.md#bounded-resources) against the largest value.
The directory uses the resident hash index. Passing `--table-policy`
or any LSM index option with a directory is an error.

### Logical table policy

Opening an LSM file requires exactly one `--table-policy`. It applies to
the full logical table, including every sorted run. The policy belongs
to this open instance. It is absent from both the file and the wire
protocol. Reopening a file with a different policy preserves key order,
tombstones and visible values.

| Policy | Required behavior |
| --- | --- |
| `mlock` | Lock the complete read-only file mapping before serving. Read all index and record bytes through that mapping. Fail startup if locking fails. |
| `warm` | Fetch each new packed candidate through one logical buffered read. Use the returned bytes for its first comparison and any matching value. After successful validation allow direct mapped access to that row. |
| `cold` | Use the io_uring eBPF traversal. Submit separate payload reads for nonempty hits. Require the `ebpf` feature and a successful attachment. |

Only `warm` accepts [index options](docs/lsm.md#rust-index-options).
The defaults are `--lsm-index locked` and `--lsm-fences`. Before
listening, lock every run's index pages and build a full-key page
directory. Record pages remain unlocked. An explicit `--lsm-index`
changes index access independently of the directory, which
`--no-lsm-fences` disables. A failed lock fails the open. There is no
automatic policy selection or downgrade. The readiness JSON includes
`table_policy` (`null` for a directory) and the executing `lookup`
engine. A failed open produces no readiness line.

A mapped snapshot must remain immutable and accessible through
shutdown. Replacing or truncating the bytes in place violates this contract.

### Hash fixture directory

The [loader](src/fixture.rs) reads the index into memory and keeps
the data file open for positional reads.

- `records.bin` contains the value bytes.
- `index.bin` begins with the eight bytes `UKV1IDX\n`, ending in a
  single line feed. Every following 20-byte entry contains a key
  (8 bytes), offset in `records.bin` (8 bytes) and length (4 bytes).

Keys are unique. Each range must fit the data file.

### Static LSM file

The [format implementation](lsm-reader/src/format.rs) uses 4,096-byte
pages. All offsets are byte offsets from the start of the file except
the record offsets in index entries. Ranges are half open. Writers
zero-fill padding. Readers ignore padding and require reserved fields
to be zero.

| File offset | Bytes | Meaning |
| ---: | ---: | --- |
| 0 | 8 | Magic `UKVLSM1\n` including the final line feed |
| 8 | 4 | Number of tables, 1 through 8 |
| 12 | 4 | Largest value length in any table, zero if none |
| 16 | 8 | First table offset, always 4,096 |
| 24 | 8 | Exact file size including padding between tables |

Tables run from newest to oldest. Each starts with a 32-byte header,
then a fixed-width sorted index, page padding and packed records.
The first index page includes the header.

| Table offset | Bytes | Meaning |
| ---: | ---: | --- |
| 0 | 8 | Absolute offset of the next table, zero only for the last |
| 8 | 4 | Row count, 0 through 1,048,575 |
| 12 | 4 | Reserved |
| 16 | 8 | Length in bytes of the packed record area |
| 24 | 8 | Reserved |
| 32 | 16 per row | Index entries in strictly increasing full-key order |

Entry `i` starts at `table + 32 + 16 * i`. Its first eight bytes are
the first eight key bytes, padded on the right with zeros for shorter
keys. Its last eight bytes give the offset from the start of the record
area to the record header. The record area starts at the first page
boundary at or after `table + 32 + 16 * rows`. There are 254 entries
on the first page and up to 256 per subsequent page.

| Record offset | Bytes | Meaning |
| ---: | ---: | --- |
| 0 | 2 | Key length, 1 through 256 |
| 2 | 1 | Kind, 0 for put and 1 for tombstone |
| 3 | 1 | Reserved |
| 4 | 4 | Value length, zero for a tombstone |
| 8 | variable | Full key followed immediately by the value |

Records occur in index order with no gaps or trailing bytes. The next
table starts at the first page boundary at or after the end of the
record area. The last area ends at EOF. An empty table occupies one
index page. The [loader](src/lsm.rs) checks the entire chain, index
ordering, prefix agreement, record spans and maximum value at startup.

Compare full keys lexicographically as unsigned bytes. A shorter key
sorts before any longer key that starts with it. Equal prefixes require
a full-key comparison, even for an eight-byte query. Within each table
keys are unique. The same key can occur in several tables. The newest
exact match wins. A put returns a hit even for an empty value. A
tombstone returns a miss and prevents a search of older tables.
Exhausting all tables also returns a miss.

## Request

| Offset | Bytes | Meaning |
| ---: | ---: | --- |
| 0 | 8 | Client-chosen request ID |
| 8 | 8 | Remaining budget in microseconds |
| 16 | 2 | Key length, 1 through 256 |
| 18 | variable | Key bytes |

An eight-byte numeric key makes a 26-byte request. Encode it as a
big-endian integer. Other valid lengths miss in the hash fixture.
The LSM accepts all valid lengths and treats the bytes literally,
including embedded zeros. An invalid length closes the connection.
A zero budget causes a silent refusal. Use distinct IDs on each stream, including
for repeated keys. A timed-out request can still produce a late reply.

## Reply

| Offset | Bytes | Meaning |
| ---: | ---: | --- |
| 0 | 8 | Original request ID |
| 8 | 1 | Status code |
| 9 | 4 | Body length |
| 13 | variable | Value bytes, present only for a hit |

| Status | Code | Meaning |
| --- | ---: | --- |
| Hit | 0 | The key exists. An empty body is a valid value. |
| Miss | 1 | The key is absent. The body is empty. |

These are the only two valid status codes. The client must reject unknown
codes and any nonempty miss. Hit and miss framing is unchanged. Deploy
the silent-refusal server before a client that rejects the old status 2.

## Timing and failure

A request carries a remaining duration in microseconds. The benchmark
reserves send capacity before generating a GET. It checks the client's
expected pacing delay plus round-trip time before sending. A local
rejection creates no wire ID. If a GET waits for a backoff interval,
the sender deducts that time from its budget before writing. The
Python example shares one deadline across the entire batch.

For [independent benchmark demand](docs/demand.md), each scheduled
opportunity has one decision. A full window or active backoff consumes
the opportunity without a GET. Dispatch delay reduces the original
budget, and a stale opportunity is recorded as generator lateness.
These choices leave the wire format and server policy unchanged.

An incomplete frame holds no admission slot. As soon as a GET is
complete, the server checks its budget, global and per-stream capacity
and whether output on the stream is blocked.
A blocked stream cannot admit another GET until it becomes writable.
If blocked streams hold every read buffer, the server also refuses
new arrivals before lookup. It estimates mean time on a full drain
or after a configured number of retirements (default 10,000) and adjusts
capacity from that estimate.
The client decides whether the complete reply arrived on time.

**Refusal is silent.** The receiver consumes the complete request, counts
the refusal, and continues parsing the stream. This applies to zero
budgets, full admission windows and blocked output. A refusal produces
no job, file read, response bytes, completion receipt or retirement.
There is no response for the ID, even when its neighbors in the same
TCP write are admitted. The server never sends an unsolicited window
update. A positive budget allows admission but does not guarantee a
reply by the deadline.

A client needs a deadline for each request. At expiry it releases the
slot once and treats the outcome as unknown. The server may still be
working on the GET. Only status 1 confirms a miss. An expired ID must
remain distinguishable from new requests. A late answer cannot free a
second slot. The benchmark backs off on expiry and never retries.

On a file I/O or traversal error the server closes the affected
connection. An incomplete lookup cannot establish a miss. An eBPF
startup failure prevents the server from announcing readiness. If a
ring fails and the server cannot validate the outstanding completions,
the server stops. Clients must treat unfinished GETs as unknown.

Ready hits and misses on a connection can share a write. Independent
sockets can share a submission. Each TCP stream has at most one send in
flight. A partial reply must finish before the next frame starts.

One stream may carry many requests. Replies may arrive out of order.
Consume the full header and body before processing the next reply.
If a caller abandons a partial frame, close the stream or finish parsing
it before reuse. The [example client](examples/retire.py) closes the
stream on timeout or malformed data.
