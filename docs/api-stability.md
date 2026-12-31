# API stability

Partitionline is 0.x, so its API can still change. This page says what to rely
on.

## Version numbers

| Change | Version |
|---|---|
| Bug fix | Patch, such as 0.3.0 to 0.3.1 |
| Breaking change to a stable type, or a new default | Minor, such as 0.3 to 0.4 |

Both are listed in the [changelog](../CHANGELOG.md).

## Stable

| Area | Types |
|---|---|
| Producing | `Producer`, `ProducerConfig`, `ProduceRecord`, `RecordMetadata` |
| Consuming | `Consumer`, `ConsumerConfig`, `ConsumerRecords`, `FetchedRecord` |
| Groups | `ConsumerGroup`, `ConsumerGroupMetadata`, `ShareGroup`, `ShareRecords` |
| Admin | `Admin`, `AdminConfig`, `NewTopic` and common options |
| Settings | `Sasl`, `TlsConfig`, `OidcConfig`, `Acks`, `IsolationLevel`, `Compression` |
| Errors | `Error`, `Result`, `ApiError` |
| Offsets | `TopicPartition`, `OffsetAndMetadata`, `OffsetAndTimestamp` |
| Extension points | `Partitioner`, `ProducerInterceptor`, `ConsumerInterceptor` |
| Metrics | `ProducerMetrics`, `ConsumerMetrics`, `ShareMetrics`, `AdminMetrics` |

## May change

| Area | Advice |
|---|---|
| `partitionline::protocol` | For tests and tools. Prefer the clients. |
| Raw Admin request and response types | Prefer the `Admin` methods |
| Metrics fields | New ones may appear. Existing ones stay. |

## Write code that keeps compiling

Use the builders. If you set fields directly, finish with
`..Default::default()`, because new fields can be added.

Tested Kafka versions and platforms are in [Compatibility](support.md).

Match on `Error` variants, never on the text of a message.

## Error categories

| Category | Errors | What to do |
|---|---|---|
| Retriable | Exactly those where `Error::is_retriable()` is true | Retry after a wait. The client has already retried within its timeout. |
| Abort required | A failed send inside a transaction | Call `abort_transaction`, then start a new one |
| Fatal | `Closed`, failed authentication, `PRODUCER_FENCED` | Fix the cause and create a new client |
| Unsupported | `Unsupported` | Upgrade the broker or turn the feature on. Retrying will not help. |
| Unknown delivery | A `Timeout` or `Io` error from `send` | The record may be stored. See [outcomes](resource-contract.md#outcomes). |
| Your input | `RecordTooLarge`, `QueueFull`, `Protocol` | Fix the call. The client is still usable. |
| Not a failure | `Wakeup` | Call `fetch` or `poll` again |
| Left the group | `MaxPollInterval` | Join again |

<details>
<summary>Every retriable error</summary>

`Io` and `Timeout`, plus these broker codes:

- `NOT_LEADER_OR_FOLLOWER`, `LEADER_NOT_AVAILABLE`
- `NOT_ENOUGH_REPLICAS`, `NOT_ENOUGH_REPLICAS_AFTER_APPEND`
- `REQUEST_TIMED_OUT`, `NOT_CONTROLLER`, `UNKNOWN_TOPIC_OR_PARTITION`
- `COORDINATOR_LOAD_IN_PROGRESS`, `COORDINATOR_NOT_AVAILABLE`, `NOT_COORDINATOR`
- `SHARE_SESSION_NOT_FOUND`, `INVALID_SHARE_SESSION_EPOCH`

</details>

<details>
<summary>Transaction errors</summary>

| Codes | Meaning |
|---|---|
| `UNKNOWN_PRODUCER_ID`, `INVALID_PRODUCER_EPOCH`, `TRANSACTION_ABORTABLE`, `INVALID_TXN_STATE`, `CONCURRENT_TRANSACTIONS` | Abort, then continue with the same producer |
| `PRODUCER_FENCED`, `INVALID_PRODUCER_ID_MAPPING`, `TRANSACTIONAL_ID_AUTHORIZATION_FAILED` | Stop using this producer |

Stop sending until the abort finishes. Calling `init_transactions` again does
not clear the error.

</details>
