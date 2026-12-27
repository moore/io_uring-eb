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
causes a silent drop. Use distinct IDs on each stream, including for
repeated keys. A timed-out request can still produce a late reply.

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
| Rejected | 2 | The server refused admission. The body is empty. |

## Timing and failure

The client starts its deadline before local queueing and sends a remaining
duration. The server admits a positive-budget GET only when capacity
allows. It estimates mean server time on a full drain or after 10,000
retirements and uses the result to adjust capacity. The client decides
whether the complete reply arrived on time.

At capacity, the server can drop a request silently. With
`--reject-overload` a stream with room can carry one pending rejection
header. Rejections consume no GET or file read slot. A timeout or
disconnect leaves the outcome unknown. Clients must distinguish this
from a confirmed miss.

One stream may carry many requests. Replies may arrive out of order.
Consume the full header and body before processing the next reply.
If a caller abandons a partial frame, close the stream or finish parsing
it before reuse. The [example client](examples/retire.py) closes the
stream on timeout or malformed data.
