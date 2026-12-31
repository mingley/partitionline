# Memory and delivery

What the client's buffers limit, and what you can conclude from each outcome.

## What the limits cover

| | Counted | Not counted |
|---|---|---|
| Producer `buffer_memory` | Keys, values and headers of accepted records | Records you have not sent yet |
| Consumer `buffer_memory` | Keys, values and headers of prefetched records | Records already returned to you |

**Neither limits the memory of your process.** Sockets, TLS, compression,
metadata and record objects come on top.

## Producer

- Space is reserved when a record is accepted, and freed when it is acknowledged
  or fails for good.
- A record larger than `max_request_size` or `buffer_memory` fails at once with
  `RecordTooLarge`.
- `buffer_memory` of zero removes the limit.
- The client copies your data unless it owns the only reference to it.
- `ProducerMetrics::bytes_buffered` shows the current use.

## Consumer

- The limit is shared by all partitions and brokers.
- Batches that do not fit stay compressed until there is room. Those are limited
  to the larger of `buffer_memory` and `max_bytes`.
- One batch over the limit is still accepted, so the consumer always moves
  forward.
- One batch can expand to 64 MiB at most.
- Pausing a partition keeps its records. Seek, unassign and close drop them.
- `Consumer::buffered_bytes()` shows the current use.

Prefetching a record does not move your position. Only returned records count
towards a commit.

## Outcomes

| Outcome | What you know |
|---|---|
| Rejected | The client never accepted the record. It was not stored. |
| Accepted | The client queued it. That says nothing about the broker. |
| Acknowledged | The broker stored it, as strictly as `acks` asks |
| Failed | The broker refused it |
| Unknown | It was accepted, but no answer arrived. It may be stored. |

**A timeout is an unknown, not a failure.** So is dropping a `send` future after
the record was accepted.

With `acks=0`, success means the bytes were written to the socket.

## Closing

`close` refuses new records, finishes queued ones up to its deadline, and stops
the background tasks. If the deadline passes, the remaining records are unknown.

Dropping the last `Producer` stops its tasks at once.

## Deadlines and long lists

A timeout covers the whole call, including the work before any network traffic.
Long lists are processed in steps of at most 8,192 items, with a check of the
deadline and a chance for other tasks to run between steps.
