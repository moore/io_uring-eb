# Read-only GET protocol

This specification covers the [current implementation](DESIGN.md).
A Linux process serves a single immutable snapshot to trusted TCP
clients. Updates, replication, authentication and automatic retries
are outside this protocol. All integer fields are unsigned and
big-endian. TCP has no message boundaries.

## Snapshot

The directory contains two files. Keep both unchanged for the lifetime
of the server. The [loader](src/fixture.rs) reads the index into memory
and keeps the data file open for positional reads.

- `records.bin` contains the value bytes.
- `index.bin` begins with the eight bytes `UKV1IDX\n`, ending in a
  single line feed. Every following 20-byte entry contains a key
  (8 bytes), offset in `records.bin` (8 bytes) and length (4 bytes).

Keys are unique. Each range must fit the data file and each length
must be at most 16 MiB. A zero length is a valid hit. The server also
checks the configured [buffer budget](DESIGN.md#bounded-resources).

## Request

| Offset | Bytes | Meaning |
| ---: | ---: | --- |
| 0 | 8 | Client-chosen request ID |
| 8 | 8 | Remaining budget in microseconds |
| 16 | 2 | Key length, 1 through 256 |
| 18 | variable | Key bytes |

An eight-byte numeric key makes a 26-byte request. Other valid key
lengths miss. An invalid length closes the connection. A zero budget
causes a silent refusal. Use distinct IDs on each stream, including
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

Ready hits and misses on a connection can share a write. Independent
sockets can share a submission. Each TCP stream has at most one send in
flight. A partial reply must finish before the next frame starts.

One stream may carry many requests. Replies may arrive out of order.
Consume the full header and body before processing the next reply.
If a caller abandons a partial frame, close the stream or finish parsing
it before reuse. The [example client](examples/retire.py) closes the
stream on timeout or malformed data.
