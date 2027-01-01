# How it works

What happens inside the client. For how to use it, see the [guide](guide.md).

## Sending a record

1. **Partition.** The record gets a partition from its key, in turn if it has no
   key, or from your own `Partitioner`.
2. **Queue.** It joins the queue of one connection, chosen by
   `partition % connections`. A partition always uses the same connection, which
   keeps its records in order.
3. **Batch.** The connection's worker waits for `linger` or for a full batch.
4. **Send.** It writes one Produce request per batch. Several can be in flight
   at once.
5. **Finish.** The broker's answer completes each record's `send`. Retriable
   errors go back to step 3 until `delivery_timeout`.

An uncompressed batch is written straight into the request buffer.

## Fetching records

1. **Ask.** `fetch` sends one request to each broker that leads an assigned
   partition.
2. **Wait.** It returns after the first answer, plus about 10 ms for the others.
   Slower answers are used by a later call, which does not wait the 10 ms for
   them again.
3. **Check.** Each batch's checksum is verified before its records are used.
4. **Return.** Records beyond `max_poll_records` stay buffered for the next
   call.

When a broker has more records waiting, the next request to it goes out before
its current answer is decoded. It uses a second connection and asks only for
what fits in `buffer_memory`.

A seek, a change of assignment or a close discards answers that no longer apply.

## Group membership

A background task sends heartbeats, so a slow `poll` loop does not remove the
member at once. It is removed when `max_poll_interval` passes without a `poll`.

| Protocol | Who assigns partitions |
|---|---|
| Classic: range, sticky, cooperative | One member, elected leader |
| KIP-848 | The broker |

In a cooperative rebalance, a partition that moves is held back until its old
owner has given it up.

## Connections

- Each producer opens up to `connections` sockets per broker.
- Plain TCP and TLS use separate code, so plain connections pay nothing for TLS.
- API versions are agreed with each broker when it connects.
- Failed connections are retried with a growing delay.

## Admin calls

Each call finds the right broker, such as the controller or a group's
coordinator, and retries if it has moved. One deadline covers the whole call.

## Metrics

Counters are kept in the client and copied when you call `metrics()`. Latency
covers the last 1,024 samples.

## Next

- [Memory and delivery](resource-contract.md) for buffers and outcomes
- [Wire versions](wire-versions.md) for the bytes on the network
