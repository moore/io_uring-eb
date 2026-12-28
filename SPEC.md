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
causes an immediate refusal. Use distinct IDs on each stream, including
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
| Rejected (NAK) | 2 | The server refused admission. The body is empty. |

## Timing and failure

A request carries a remaining duration in microseconds. The benchmark
reserves send capacity before generating a GET. It checks the client's
expected pacing delay plus round-trip time before sending. A local
rejection creates no wire ID. If a GET waits for a backoff interval,
the sender deducts that time from its budget before writing. The
Python example also shares a deadline across multiple writes.

An incomplete frame holds no admission slot. As soon as a GET is
complete, the server checks its budget, global and per-stream capacity
and whether output on the stream is blocked.
A blocked stream cannot admit another GET until it becomes writable.
If blocked streams hold every read buffer, the server also refuses
new arrivals before lookup. It estimates mean time on a full drain
or after 10,000 retirements and adjusts capacity from that estimate.
The client decides whether the complete reply arrived on time.

Each well-formed GET refused at admission gets its own 13-byte negative
acknowledgment (NAK), even when a single write contains several refusals.
The server echoes the ID, sets status 2 and sends no body. A refusal
consumes no GET or file read slot. It travels through the same query
worker and the same connection's writer as admitted work. Ready NAKs,
hits and misses on one connection may share a write. Independent sockets
can share a submission. Each TCP stream has at most one outstanding send.
A partial reply must finish before another frame can start on that
stream. A full per-stream refusal queue pauses input on that stream.
A separate global limit can pause reads until the writer picks up
more refusals.

A NAK confirms the server did no lookup. A sender with a positive
budget can reduce concurrency on that stream or delay the next send
when only one request is outstanding. Sending a zero budget also
produces a NAK, regardless of load. The server makes no promise that a
reply will arrive before the deadline.
A timeout or disconnect leaves any unanswered outcome unknown. Only
status 1 confirms a miss.

One stream may carry many requests. Replies may arrive out of order.
Consume the full header and body before processing the next reply.
If a caller abandons a partial frame, close the stream or finish parsing
it before reuse. The [example client](examples/retire.py) closes the
stream on timeout or malformed data.
