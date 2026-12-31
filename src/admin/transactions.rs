//! List, describe, fence and abort transactions.

use super::coordinators::borrowed_ids;
use super::helpers::{collect_strings, open_result_slots, pending_indexes};
use super::leaders::LeaderFrame;
use super::Admin;
use crate::error::{self, Error, Result};
use crate::net::BrokerConn;
use crate::protocol::admin::{
    decode_describe_transactions_response, decode_list_transactions_response,
    encode_describe_transactions_ids, encode_list_transactions_states, TransactionListing,
    TransactionState,
};
use crate::protocol::api::{decode_metadata_response, encode_metadata_request_topics};
use crate::protocol::api_keys::{
    pick_version, DESCRIBE_TRANSACTIONS, INIT_PRODUCER_ID, LIST_TRANSACTIONS, METADATA,
    WRITE_TXN_MARKERS,
};
use crate::protocol::group::COORDINATOR_TRANSACTION;
use crate::protocol::idem::{decode_init_producer_id_response, encode_init_producer_id_request};
use crate::protocol::txn::{
    decode_write_txn_markers_response, encode_write_txn_markers_named, BorrowedTxnMarker,
    BorrowedTxnMarkerTopic, TransactionResult,
};
use bytes::BytesMut;
use std::collections::HashMap;
use std::fmt;
use std::time::{Duration, Instant};

/// One transactional.id fenced by [`Admin::fence_producers`].
///
/// Java `FenceProducersResult`: [`Self::producer_id`] is `producerId`,
/// [`Self::epoch`] is `epoch`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FencedProducer {
    /// Kafka `transactional.id`.
    pub transactional_id: String,
    /// Producer id after InitProducerId.
    pub producer_id: i64,
    /// Producer epoch after InitProducerId.
    pub epoch: i16,
}

impl FencedProducer {
    /// Kafka `transactional.id`.
    #[must_use]
    pub fn transactional_id(&self) -> &str {
        self.transactional_id.as_str()
    }

    /// Java `FenceProducersResult.producerId`.
    #[must_use]
    pub fn producer_id(&self) -> i64 {
        self.producer_id
    }

    /// Java `FenceProducersResult.epochId`.
    #[must_use]
    pub fn epoch(&self) -> i16 {
        self.epoch
    }
}

/// Spec for [`Admin::abort_transaction`] (Java `AbortTransactionSpec`).
///
/// Sends WriteTxnMarkers (api 27) with
/// [`crate::TransactionResult::Abort`] (`transactionResult` false)
/// to the Metadata partition leader.
///
/// [`std::fmt::Display`] is Java `AbortTransactionSpec.toString`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AbortTransactionSpec {
    /// Topic name.
    pub topic: String,
    /// Partition index.
    pub partition: i32,
    /// Producer id that owns the open transaction.
    pub producer_id: i64,
    /// Producer epoch.
    pub producer_epoch: i16,
    /// Transaction coordinator epoch.
    pub coordinator_epoch: i32,
}

impl AbortTransactionSpec {
    /// Abort the open transaction of `producer_id` on `partition`.
    #[must_use]
    pub fn new(
        partition: impl Into<crate::TopicPartition>,
        producer_id: i64,
        producer_epoch: i16,
        coordinator_epoch: i32,
    ) -> Self {
        let tp = partition.into();
        Self {
            topic: tp.topic,
            partition: tp.partition,
            producer_id,
            producer_epoch,
            coordinator_epoch,
        }
    }

    /// Java `AbortTransactionSpec.topicPartition`.
    #[must_use]
    pub fn topic_partition(&self) -> crate::TopicPartition {
        crate::TopicPartition::new(self.topic.clone(), self.partition)
    }

    /// Java `AbortTransactionSpec.producerId`.
    #[must_use]
    pub fn producer_id(&self) -> i64 {
        self.producer_id
    }

    /// Java `AbortTransactionSpec.producerEpoch`.
    #[must_use]
    pub fn producer_epoch(&self) -> i16 {
        self.producer_epoch
    }

    /// Java `AbortTransactionSpec.coordinatorEpoch`.
    #[must_use]
    pub fn coordinator_epoch(&self) -> i32 {
        self.coordinator_epoch
    }
}

impl fmt::Display for AbortTransactionSpec {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("AbortTransactionSpec(topicPartition=")?;
        write!(f, "{}-{}", self.topic, self.partition)?;
        f.write_str(", producerId=")?;
        write!(f, "{}", self.producer_id())?;
        f.write_str(", producerEpoch=")?;
        write!(f, "{}", self.producer_epoch())?;
        f.write_str(", coordinatorEpoch=")?;
        write!(f, "{}", self.coordinator_epoch())?;
        f.write_str(")")
    }
}

/// The result of querying one broker for transactions.
///
/// A successful empty listing is a complete broker response. An error retains
/// that broker's origin; it must not be flattened into a complete cluster result.
#[derive(Debug)]
pub struct BrokerTransactionListings {
    /// Broker ID from the initial Metadata membership snapshot.
    pub broker_id: i32,
    /// Listings in the broker's response order, or that broker's failure.
    pub listings: Result<Vec<TransactionListing>>,
}

/// Bounded transaction-list filters shared by every broker query.
///
/// Defaults select every transaction. Public calls normalize a null or empty
/// pattern to no filter. Nonempty patterns require API66 v2 on each broker;
/// invalid regular expressions remain broker errors. See the raw protocol type
/// for serialization that preserves an explicitly empty pattern.
pub type ListTransactionsOptions = crate::protocol::admin::ListTransactionsRequestData;

struct ListTransactionsQuery<'a, S: AsRef<str>> {
    states: &'a [S],
    producer_ids: &'a [i64],
    duration_ms: i64,
    pattern: Option<&'a str>,
}

#[derive(Default)]
struct ListTransactionsBudget {
    listings: usize,
    response_bytes: usize,
    refreshes: usize,
    exhausted: bool,
}

fn list_transactions_retryable(error: &Error) -> bool {
    // This is an all-brokers query. A coordinator load delay retries the same
    // broker; NOT_COORDINATOR is not a request to look up an empty ID.
    matches!(error, Error::Io(_) | Error::Timeout)
        || error.broker_code() == Some(error::COORDINATOR_LOAD_IN_PROGRESS)
}

fn validate_list_transactions_body(mut bytes: &[u8], remaining_listings: usize) -> Result<()> {
    use crate::protocol::buf;
    let _ = buf::get_i32(&mut bytes)?;
    let _ = buf::get_i16(&mut bytes)?;
    let unknown = buf::get_array_len(&mut bytes, true)?
        .ok_or_else(|| Error::protocol("null ListTransactions unknown-filter array"))?;
    if unknown > 8_192 {
        return Err(Error::protocol(
            "ListTransactions unknown-filter count exceeds local limit",
        ));
    }
    for _ in 0..unknown {
        list_transactions_skip_string(&mut bytes, true, false)?;
    }
    let count = buf::get_array_len(&mut bytes, true)?
        .ok_or_else(|| Error::protocol("null ListTransactions listing array"))?;
    // Every listing includes two compact strings, an i64 and a tag count.
    if count > remaining_listings || count > bytes.len() / 11 {
        return Err(Error::protocol(
            "ListTransactions listing count exceeds local limit or body",
        ));
    }
    for _ in 0..count {
        list_transactions_skip_string(&mut bytes, true, false)?;
        let _ = buf::get_i64(&mut bytes)?;
        list_transactions_skip_string(&mut bytes, true, false)?;
        buf::skip_tagged_fields(&mut bytes)?;
    }
    buf::skip_tagged_fields(&mut bytes)?;
    if !bytes.is_empty() {
        return Err(Error::protocol("trailing ListTransactions response bytes"));
    }
    Ok(())
}

fn list_transactions_skip_string(bytes: &mut &[u8], flexible: bool, nullable: bool) -> Result<()> {
    let count = if flexible {
        let encoded = crate::protocol::buf::get_unsigned_varint(bytes)?;
        if encoded == 0 {
            if nullable {
                return Ok(());
            }
            return Err(Error::protocol("null required ListTransactions string"));
        }
        usize::try_from(encoded - 1)
            .map_err(|_| Error::protocol("ListTransactions string length overflow"))?
    } else {
        let length = crate::protocol::buf::get_i16(bytes)?;
        if length < 0 {
            if nullable && length == -1 {
                return Ok(());
            }
            return Err(Error::protocol(
                "null or invalid ListTransactions Metadata string",
            ));
        }
        usize::try_from(length)
            .map_err(|_| Error::protocol("ListTransactions Metadata string length overflow"))?
    };
    if count > 64 * 1024 || count > bytes.len() {
        return Err(Error::protocol(
            "ListTransactions string exceeds local limit or body",
        ));
    }
    let (text, remaining) = bytes.split_at(count);
    let _ =
        std::str::from_utf8(text).map_err(|_| Error::protocol("invalid ListTransactions UTF-8"))?;
    *bytes = remaining;
    Ok(())
}

fn validate_list_transactions_metadata(mut bytes: &[u8], version: i16) -> Result<()> {
    use crate::protocol::buf;
    let flexible = version >= 9;
    if version >= 3 {
        let _ = buf::get_i32(&mut bytes)?;
    }
    let brokers = buf::get_array_len(&mut bytes, flexible)?
        .ok_or_else(|| Error::protocol("null ListTransactions Metadata broker array"))?;
    if brokers == 0 || brokers > 256 {
        return Err(Error::protocol(
            "ListTransactions Metadata broker count outside 1..=256",
        ));
    }
    for _ in 0..brokers {
        let _ = buf::get_i32(&mut bytes)?;
        list_transactions_skip_string(&mut bytes, flexible, false)?;
        let port = buf::get_i32(&mut bytes)?;
        if !(1..=65_535).contains(&port) {
            return Err(Error::protocol(
                "invalid ListTransactions Metadata broker port",
            ));
        }
        if version >= 1 {
            list_transactions_skip_string(&mut bytes, flexible, true)?;
        }
        if flexible {
            buf::skip_tagged_fields(&mut bytes)?;
        }
    }
    if version >= 2 {
        list_transactions_skip_string(&mut bytes, flexible, true)?;
    }
    if version >= 1 {
        let _ = buf::get_i32(&mut bytes)?;
    }
    // This operation requests an empty topic selection. Reject a nonzero/null
    // topic count before decode_metadata_response allocates any topic vector.
    if buf::get_array_len(&mut bytes, flexible)? != Some(0) {
        return Err(Error::protocol(
            "unexpected ListTransactions Metadata topics",
        ));
    }
    if (8..=10).contains(&version) {
        let _ = buf::get_i32(&mut bytes)?;
    }
    if version >= 13 {
        let _ = buf::get_i16(&mut bytes)?;
    }
    if flexible {
        buf::skip_tagged_fields(&mut bytes)?;
    }
    if !bytes.is_empty() {
        return Err(Error::protocol("trailing ListTransactions Metadata bytes"));
    }
    Ok(())
}

impl Admin {
    /// Fence transactional producers (Java `Admin.fenceProducers`).
    ///
    /// InitProducerId v0–v5 on each `transactional.id`'s transaction coordinator.
    /// Empty `transactional_ids` returns an empty list.
    /// [`AdminConfig::request_timeout`](crate::admin::AdminConfig::request_timeout) is the RPC deadline and is sent as
    /// `transaction.timeout.ms`. Java `forceTerminateTransaction` is
    /// [`Self::force_terminate_transaction`].
    pub async fn fence_producers(
        &mut self,
        transactional_ids: impl IntoIterator<Item = impl Into<String>>,
    ) -> Result<Vec<FencedProducer>> {
        let timeout = self.cfg.request_timeout;
        self.fence_producers_timeout(transactional_ids, timeout)
            .await
    }

    /// [`Self::fence_producers`] with its own timeout (Java `fenceProducers` plus
    /// `FenceProducersOptions.timeoutMs`).
    ///
    /// `timeout` is the shared deadline and InitProducerId
    /// `transaction.timeout.ms`. Distinct coordinators are fenced together.
    ///
    /// Ids are copied in slices of 8,192, so the timeout can still fire while a
    /// long list is prepared. Each id is still copied.
    pub async fn fence_producers_timeout(
        &mut self,
        transactional_ids: impl IntoIterator<Item = impl Into<String>>,
        timeout: Duration,
    ) -> Result<Vec<FencedProducer>> {
        let ids = collect_strings(transactional_ids);
        if ids.len() <= 1 {
            let mut out = Vec::new();
            for id in &ids {
                let (producer_id, epoch) = self.fence_one(id, timeout).await?;
                out.push(FencedProducer {
                    transactional_id: id.clone(),
                    producer_id,
                    epoch,
                });
            }
            return Ok(out);
        }
        if timeout.is_zero() {
            return Err(Error::Timeout);
        }
        let deadline = Instant::now()
            .checked_add(timeout)
            .ok_or_else(|| Error::protocol("fenceProducers deadline overflow"))?;
        let version = self
            .versions
            .get(&INIT_PRODUCER_ID)
            .and_then(|v| pick_version(v.min_version, v.max_version, 0, 5))
            .ok_or_else(|| Error::Unsupported("broker does not support InitProducerId".into()))?;
        let txn_timeout_ms = crate::consumer::duration_millis_i32(timeout);
        let refs: Vec<&str> = ids.iter().map(String::as_str).collect();
        let mut out: Vec<Option<(i64, i16)>> = open_result_slots(ids.len());
        let mut pending = pending_indexes(ids.len());
        let mut attempt = 0u32;
        while !pending.is_empty() {
            if Instant::now() >= deadline {
                return Err(Error::Timeout);
            }
            let by_node = self
                .coordinator_nodes(COORDINATOR_TRANSACTION, &refs, &pending, deadline)
                .await?;
            let mut nodes: Vec<i32> = by_node.keys().copied().collect();
            nodes.sort_unstable();
            let mut wave: Vec<(i32, usize)> = Vec::new();
            let mut later = Vec::new();
            for node in &nodes {
                let Some(idxs) = by_node.get(node) else {
                    continue;
                };
                let mut first = true;
                for &index in idxs {
                    if first {
                        wave.push((*node, index));
                        first = false;
                    } else {
                        later.push(index);
                    }
                }
            }
            if wave.len() <= 1 {
                let Some((_, index)) = wave.pop() else {
                    break;
                };
                let id = refs
                    .get(index)
                    .copied()
                    .ok_or_else(|| Error::protocol("missing transactional id"))?;
                let (producer_id, epoch) =
                    self.fence_one_until(id, txn_timeout_ms, deadline).await?;
                if let Some(slot) = out.get_mut(index) {
                    *slot = Some((producer_id, epoch));
                }
                pending = later;
                continue;
            }
            let mut node_index: HashMap<i32, usize> = HashMap::new();
            for (node, index) in &wave {
                let _ = node_index.insert(*node, *index);
            }
            let wave_nodes: Vec<i32> = wave.iter().map(|(node, _)| *node).collect();
            let mut finished = self
                .exchange_leaders(&wave_nodes, deadline, |_admin, node, _conn, _timeout| {
                    let index = node_index
                        .get(&node)
                        .copied()
                        .ok_or_else(|| Error::protocol("missing transactional id"))?;
                    let id = refs
                        .get(index)
                        .copied()
                        .ok_or_else(|| Error::protocol("missing transactional id"))?;
                    let mut payload = BytesMut::new();
                    encode_init_producer_id_request(
                        &mut payload,
                        version,
                        Some(id),
                        txn_timeout_ms,
                        crate::RecordBatch::NO_PRODUCER_ID,
                        crate::RecordBatch::NO_PRODUCER_EPOCH,
                    )?;
                    Ok(LeaderFrame::ready(
                        INIT_PRODUCER_ID,
                        version,
                        payload.freeze(),
                    ))
                })
                .await;
            let mut again = Vec::new();
            for (node, index) in wave {
                if refs.get(index).is_none() {
                    return Err(Error::protocol("missing transactional id"));
                }
                let Some((spoken, body)) = finished.remove(&node) else {
                    self.forget_coordinator(COORDINATOR_TRANSACTION, &refs, &[index], node)
                        .await;
                    again.push(index);
                    continue;
                };
                match body {
                    Err(error) if matches!(error, Error::Timeout) => return Err(error),
                    Err(error) if error.is_retriable() => {
                        self.forget_coordinator(COORDINATOR_TRANSACTION, &refs, &[index], node)
                            .await;
                        again.push(index);
                    }
                    Err(error) => return Err(error),
                    Ok(body) => {
                        let (err, producer_id, epoch, ..) =
                            decode_init_producer_id_response(&mut body.clone(), spoken)?;
                        if err == 0 {
                            if let Some(slot) = out.get_mut(index) {
                                *slot = Some((producer_id, epoch));
                            }
                        } else if error::coordinator_retriable(err) {
                            self.forget_coordinator(COORDINATOR_TRANSACTION, &refs, &[index], node)
                                .await;
                            again.push(index);
                        } else {
                            return Err(Error::broker(err, "InitProducerId"));
                        }
                    }
                }
            }
            let retry = !again.is_empty();
            pending = later;
            pending.extend(again);
            if retry {
                self.wait_retry(&mut attempt, deadline).await?;
            }
        }
        out.into_iter()
            .zip(ids)
            .map(|(fenced, transactional_id)| {
                let (producer_id, epoch) = fenced.ok_or_else(|| {
                    Error::protocol(format!("InitProducerId missing {transactional_id}"))
                })?;
                Ok(FencedProducer {
                    transactional_id,
                    producer_id,
                    epoch,
                })
            })
            .collect()
    }

    /// Force-terminate a transactional id (Java `Admin.forceTerminateTransaction`).
    ///
    /// Same wire as [`Self::fence_producers`] for one id: InitProducerId on the
    /// transaction coordinator. Java's `forceTerminateTransaction` calls
    /// `fenceProducers` with a singleton set. Waits up to
    /// [`AdminConfig::request_timeout`](crate::admin::AdminConfig::request_timeout).
    pub async fn force_terminate_transaction(
        &mut self,
        transactional_id: impl Into<String>,
    ) -> Result<FencedProducer> {
        let timeout = self.cfg.request_timeout;
        self.force_terminate_transaction_timeout(transactional_id, timeout)
            .await
    }

    /// [`Self::force_terminate_transaction`] with its own timeout (Java
    /// `forceTerminateTransaction` plus `FenceProducersOptions.timeoutMs`).
    pub async fn force_terminate_transaction_timeout(
        &mut self,
        transactional_id: impl Into<String>,
        timeout: Duration,
    ) -> Result<FencedProducer> {
        let transactional_id = transactional_id.into();
        let (producer_id, epoch) = self.fence_one(&transactional_id, timeout).await?;
        Ok(FencedProducer {
            transactional_id,
            producer_id,
            epoch,
        })
    }

    async fn fence_one(&mut self, transactional_id: &str, timeout: Duration) -> Result<(i64, i16)> {
        let txn_timeout_ms = crate::consumer::duration_millis_i32(timeout);
        let deadline = Instant::now() + timeout;
        self.fence_one_until(transactional_id, txn_timeout_ms, deadline)
            .await
    }

    async fn fence_one_until(
        &mut self,
        transactional_id: &str,
        txn_timeout_ms: i32,
        deadline: Instant,
    ) -> Result<(i64, i16)> {
        let version = self
            .versions
            .get(&INIT_PRODUCER_ID)
            .and_then(|v| pick_version(v.min_version, v.max_version, 0, 5))
            .ok_or_else(|| Error::Unsupported("broker does not support InitProducerId".into()))?;
        let (err, producer) = self
            .call_coordinator(
                (COORDINATOR_TRANSACTION, transactional_id),
                (INIT_PRODUCER_ID, version),
                deadline,
                |buf| {
                    encode_init_producer_id_request(
                        buf,
                        version,
                        Some(transactional_id),
                        txn_timeout_ms,
                        crate::RecordBatch::NO_PRODUCER_ID,
                        crate::RecordBatch::NO_PRODUCER_EPOCH,
                    )
                },
                |body| {
                    let (err, id, epoch, ..) = decode_init_producer_id_response(body, version)?;
                    Ok((err, (id, epoch)))
                },
            )
            .await?;
        if err != 0 {
            return Err(Error::broker(err, "InitProducerId"));
        }
        Ok(producer)
    }

    /// Force-abort an open transaction on a partition (Java `abortTransaction`).
    ///
    /// Sends WriteTxnMarkers (api27) v0 classic or v1/v2 flexible with
    /// `transactionResult=false` to the Metadata partition leader.
    /// `NOT_LEADER_OR_FOLLOWER` and fenced/unknown leader epochs refresh Metadata
    /// and retry. Version2 sends default TransactionVersion0 like Java force-abort.
    pub async fn abort_transaction(&mut self, spec: AbortTransactionSpec) -> Result<()> {
        let timeout = self.cfg.request_timeout;
        self.abort_transaction_timeout(spec, timeout).await
    }

    /// [`Self::abort_transaction`] with its own deadline.
    pub async fn abort_transaction_timeout(
        &mut self,
        spec: AbortTransactionSpec,
        timeout: Duration,
    ) -> Result<()> {
        let version = self
            .versions
            .get(&WRITE_TXN_MARKERS)
            .and_then(|v| pick_version(v.min_version, v.max_version, 0, 2))
            .ok_or_else(|| Error::Unsupported("broker does not support WriteTxnMarkers".into()))?;
        if timeout.is_zero() {
            return Err(Error::Timeout);
        }
        let deadline = Instant::now()
            .checked_add(timeout)
            .ok_or_else(|| Error::protocol("WriteTxnMarkers deadline overflow"))?;
        let mut attempt = 0u32;
        let partitions = [spec.partition];
        let topics = [BorrowedTxnMarkerTopic {
            name: spec.topic.as_str(),
            partitions: &partitions,
        }];
        let marker = [BorrowedTxnMarker {
            producer_id: spec.producer_id,
            producer_epoch: spec.producer_epoch,
            transaction_result: TransactionResult::Abort.id(),
            topics: &topics,
            coordinator_epoch: spec.coordinator_epoch,
        }];
        loop {
            if Instant::now() >= deadline {
                return Err(Error::Timeout);
            }
            if self.cluster.leader_id(&spec.topic, spec.partition).is_err() {
                let topics = [spec.topic.as_str()];
                self.refresh_metadata_ref(Some(&topics), deadline).await?;
            }
            let node = self.cluster.leader_id(&spec.topic, spec.partition)?;
            let body = {
                self.roundtrip_known_node(
                    node,
                    deadline,
                    WRITE_TXN_MARKERS,
                    version,
                    |buf| encode_write_txn_markers_named(buf, version, &marker),
                    deadline.saturating_duration_since(Instant::now()),
                )
                .await
            };
            let body = match body {
                Ok(b) => b,
                Err(e) if e.is_retriable() => {
                    self.drop_node_conn(node).await;
                    self.wait_retry(&mut attempt, deadline).await?;
                    continue;
                }
                Err(e) => return Err(e),
            };
            let mut cursor = body.clone();
            let resp = decode_write_txn_markers_response(&mut cursor, version)?;
            if !cursor.is_empty() {
                return Err(Error::protocol("WriteTxnMarkers trailing response bytes"));
            }
            // Official AbortTransactionHandler requires exactly one matching
            // marker/topic/partition before consulting its error. A generic
            // batched codec permits many entries; this public operation sent
            // exactly one marker and must not infer success from absence.
            let [marker_result] = resp.as_slice() else {
                return Err(Error::protocol("WriteTxnMarkers unexpected marker count"));
            };
            if marker_result.producer_id != spec.producer_id {
                return Err(Error::protocol(
                    "WriteTxnMarkers unexpected producer identity",
                ));
            }
            let [topic_result] = marker_result.topics.as_slice() else {
                return Err(Error::protocol("WriteTxnMarkers unexpected topic count"));
            };
            if topic_result.name != spec.topic {
                return Err(Error::protocol("WriteTxnMarkers unexpected topic identity"));
            }
            let [partition_result] = topic_result.partitions.as_slice() else {
                return Err(Error::protocol(
                    "WriteTxnMarkers unexpected partition count",
                ));
            };
            if partition_result.partition_index != spec.partition {
                return Err(Error::protocol(
                    "WriteTxnMarkers unexpected partition identity",
                ));
            }
            let error_code = partition_result.error_code;
            if error_code == 0 {
                return Ok(());
            }
            let e = Error::broker(error_code, "WriteTxnMarkers");
            if matches!(
                error_code,
                error::FENCED_LEADER_EPOCH
                    | error::UNKNOWN_LEADER_EPOCH
                    | error::BROKER_NOT_AVAILABLE
                    | error::REPLICA_NOT_AVAILABLE
            ) || e.is_retriable()
            {
                let known = [node];
                self.cluster.invalidate_topic(&spec.topic);
                self.discard_node_conn(node).await;
                self.wait_retry(&mut attempt, deadline).await?;
                let topics = [spec.topic.as_str()];
                self.refresh_topics_while_dialing(&topics, &known, deadline)
                    .await?;
                continue;
            }
            return Err(e);
        }
    }

    /// Describe transactional.id state (DescribeTransactions api 65).
    ///
    /// Sent to the transaction coordinator. This is not `NOT_CONTROLLER` (41).
    /// Empty input is a no-op.
    pub async fn describe_transactions(
        &mut self,
        transactional_ids: &[&str],
    ) -> Result<Vec<TransactionState>> {
        let timeout = self.cfg.request_timeout;
        self.describe_transactions_timeout(transactional_ids, timeout)
            .await
    }

    /// [`Self::describe_transactions`] with its own deadline.
    pub async fn describe_transactions_timeout(
        &mut self,
        transactional_ids: &[&str],
        timeout: Duration,
    ) -> Result<Vec<TransactionState>> {
        if transactional_ids.is_empty() {
            return Ok(Vec::new());
        }
        let version = self.describe_transactions_version.ok_or_else(|| {
            Error::Unsupported("broker does not support DescribeTransactions".into())
        })?;
        let deadline = Instant::now() + timeout;
        self.call_coordinators(
            transactional_ids,
            (DESCRIBE_TRANSACTIONS, version),
            deadline,
            |buf, idxs| {
                encode_describe_transactions_ids(buf, &borrowed_ids(transactional_ids, idxs))
            },
            |body| Ok(decode_describe_transactions_response(body)?.0),
        )
        .await
    }

    /// List transactional.id state from every broker (ListTransactions api 66).
    ///
    /// Queries every broker from Metadata and negotiates each connection. Complete
    /// results require every broker to succeed; load delays retry the affected
    /// broker under one caller deadline. Duration is unfiltered (`-1`). See
    /// [`Self::list_transactions_with_duration`] for Java
    /// `ListTransactionsOptions.filterOnDuration`.
    pub async fn list_transactions(
        &mut self,
        state_filters: &[&str],
        producer_id_filters: &[i64],
    ) -> Result<Vec<TransactionListing>> {
        let timeout = self.cfg.request_timeout;
        self.list_transactions_timeout(state_filters, producer_id_filters, timeout)
            .await
    }

    /// [`Self::list_transactions`] with its own deadline.
    ///
    /// DurationFilter stays `-1` (unfiltered). See
    /// [`Self::list_transactions_with_duration_timeout`] for `filterOnDuration`
    /// plus deadline.
    pub async fn list_transactions_timeout(
        &mut self,
        state_filters: &[&str],
        producer_id_filters: &[i64],
        timeout: Duration,
    ) -> Result<Vec<TransactionListing>> {
        self.list_transactions_with_duration_timeout(
            state_filters,
            producer_id_filters,
            -1,
            timeout,
        )
        .await
    }

    /// List every transaction (Java `Admin.listTransactions()`).
    ///
    /// Same wire as [`Self::list_transactions`] with empty state and
    /// producer-id filters and DurationFilter `-1` (Java
    /// `ListTransactionsOptions` default).
    pub async fn list_transactions_all(&mut self) -> Result<Vec<TransactionListing>> {
        self.list_transactions(&[], &[]).await
    }

    /// [`Self::list_transactions_all`] with its own deadline.
    pub async fn list_transactions_all_timeout(
        &mut self,
        timeout: Duration,
    ) -> Result<Vec<TransactionListing>> {
        self.list_transactions_timeout(&[], &[], timeout).await
    }

    /// ListTransactions with a duration filter (Java `listTransactions` plus
    /// `ListTransactionsOptions.filterOnDuration`).
    ///
    /// Negative `duration_ms` means no duration filter (Java default `-1`). Java
    /// `ListTransactionsRequest.Builder.build` rejects a non-negative
    /// DurationFilter on v0 ([`Error::Unsupported`]). This crate speaks 0–1. v2
    /// Pattern filters use [`Self::list_transactions_with_options`].
    pub async fn list_transactions_with_duration(
        &mut self,
        state_filters: &[&str],
        producer_id_filters: &[i64],
        duration_ms: i64,
    ) -> Result<Vec<TransactionListing>> {
        let timeout = self.cfg.request_timeout;
        self.list_transactions_with_duration_timeout(
            state_filters,
            producer_id_filters,
            duration_ms,
            timeout,
        )
        .await
    }

    /// List transactions with complete results from every discovered broker.
    ///
    /// Discovery, authentication, negotiation and retries share one absolute
    /// deadline. Brokers are queried sequentially in ascending ID order; their
    /// listings are concatenated without deduplicating transactional IDs.
    /// Use [`Self::list_transactions_by_broker_timeout`] to inspect partial
    /// successes and the error from each broker.
    pub async fn list_transactions_with_duration_timeout(
        &mut self,
        state_filters: &[&str],
        producer_id_filters: &[i64],
        duration_ms: i64,
        timeout: Duration,
    ) -> Result<Vec<TransactionListing>> {
        let results = self
            .list_transactions_by_broker_timeout(
                state_filters,
                producer_id_filters,
                duration_ms,
                timeout,
            )
            .await?;
        let mut all = Vec::new();
        for broker in results {
            all.extend(broker.listings?);
        }
        Ok(all)
    }

    /// List transactions with broker IDs and individual success/error results.
    ///
    /// This queries the broker membership returned by one Metadata discovery,
    /// including brokers which own no matching transactions. Results retain
    /// duplicate IDs and contradictory states from different brokers. A
    /// discovery failure is returned directly; after discovery each broker has
    /// a result, including brokers not reached before the deadline.
    ///
    /// The local limits are 256 brokers, 100,000 listings, 16 MiB of cumulative
    /// API66 response bodies, eight attempts per broker and three Metadata
    /// refreshes. Only one broker request is active. Discovery and refresh
    /// bodies are limited to 1 MiB. The transport's existing 100 MiB frame cap
    /// applies before this operation can inspect a received body. Filter arrays
    /// are limited to 8,192 elements each and state-filter text to 256 KiB.
    /// Exceeding a limit returns an error rather than a partial-only success.
    ///
    /// Duration filters require API66 v1 on every broker. This operation speaks
    /// versions 0–2 and negotiates separately on each selected connection.
    /// All work is awaited by this future; dropping it cancels its active wait.
    pub async fn list_transactions_by_broker(
        &mut self,
        state_filters: &[&str],
        producer_id_filters: &[i64],
        duration_ms: i64,
    ) -> Result<Vec<BrokerTransactionListings>> {
        let timeout = self.cfg.request_timeout;
        self.list_transactions_by_broker_timeout(
            state_filters,
            producer_id_filters,
            duration_ms,
            timeout,
        )
        .await
    }

    /// [`Self::list_transactions_by_broker`] with one total caller deadline.
    ///
    /// A timeout preserves completed broker results and records [`Error::Timeout`]
    /// for each remaining broker. The complete-only Vec-returning methods fail
    /// when any broker fails. Membership is the initial discovery snapshot;
    /// bounded refreshes resolve address changes for those broker IDs.
    pub async fn list_transactions_by_broker_timeout(
        &mut self,
        state_filters: &[&str],
        producer_id_filters: &[i64],
        duration_ms: i64,
        timeout: Duration,
    ) -> Result<Vec<BrokerTransactionListings>> {
        self.list_transactions_by_broker_inner(
            state_filters,
            producer_id_filters,
            duration_ms,
            None,
            timeout,
        )
        .await
    }

    /// Query every broker with typed state, producer, duration and pattern options.
    pub async fn list_transactions_with_options(
        &mut self,
        options: &ListTransactionsOptions,
    ) -> Result<Vec<TransactionListing>> {
        self.list_transactions_with_options_timeout(options, self.cfg.request_timeout)
            .await
    }

    /// Typed complete-only query under one original caller deadline.
    pub async fn list_transactions_with_options_timeout(
        &mut self,
        options: &ListTransactionsOptions,
        timeout: Duration,
    ) -> Result<Vec<TransactionListing>> {
        let brokers = self
            .list_transactions_by_broker_with_options_timeout(options, timeout)
            .await?;
        let mut all = Vec::new();
        for broker in brokers {
            all.extend(broker.listings?);
        }
        Ok(all)
    }

    /// Typed query preserving broker origins and partial errors.
    pub async fn list_transactions_by_broker_with_options(
        &mut self,
        options: &ListTransactionsOptions,
    ) -> Result<Vec<BrokerTransactionListings>> {
        self.list_transactions_by_broker_with_options_timeout(options, self.cfg.request_timeout)
            .await
    }

    /// Typed per-broker query with shared deadline and the ordinary listing bounds.
    ///
    /// Pattern text is limited to256 KiB before discovery or request writes.
    /// Nonempty patterns require v2; unsupported brokers remain explicit errors.
    pub async fn list_transactions_by_broker_with_options_timeout(
        &mut self,
        options: &ListTransactionsOptions,
        timeout: Duration,
    ) -> Result<Vec<BrokerTransactionListings>> {
        let pattern = options
            .transactional_id_pattern
            .as_deref()
            .filter(|p| !p.is_empty());
        self.list_transactions_by_broker_inner(
            &options.state_filters,
            &options.producer_id_filters,
            options.duration_ms,
            pattern,
            timeout,
        )
        .await
    }

    async fn list_transactions_by_broker_inner<S: AsRef<str>>(
        &mut self,
        state_filters: &[S],
        producer_id_filters: &[i64],
        duration_ms: i64,
        pattern: Option<&str>,
        timeout: Duration,
    ) -> Result<Vec<BrokerTransactionListings>> {
        if timeout.is_zero() {
            return Err(Error::Timeout);
        }
        let deadline = Instant::now()
            .checked_add(timeout)
            .ok_or_else(|| Error::protocol("ListTransactions deadline overflow"))?;
        if state_filters.len() > 8_192 || producer_id_filters.len() > 8_192 {
            return Err(Error::protocol(
                "ListTransactions filter count exceeds local limit",
            ));
        }
        let text_bytes = state_filters.iter().try_fold(0usize, |total, value| {
            total.checked_add(value.as_ref().len())
        });
        if text_bytes.is_none_or(|bytes| bytes > 256 * 1024)
            || pattern.is_some_and(|p| p.len() > 256 * 1024)
        {
            return Err(Error::protocol(
                "ListTransactions filter text exceeds local limit",
            ));
        }
        let query = ListTransactionsQuery {
            states: state_filters,
            producer_ids: producer_id_filters,
            duration_ms,
            pattern,
        };
        let nodes = self.list_transactions_broker_ids(deadline).await?;
        let mut results = Vec::with_capacity(nodes.len());
        let mut budget = ListTransactionsBudget::default();
        for node in nodes {
            let listings = self
                .list_transactions_on_broker(node, &query, deadline, &mut budget)
                .await;
            results.push(BrokerTransactionListings {
                broker_id: node,
                listings,
            });
        }
        Ok(results)
    }

    async fn list_transactions_broker_ids(&mut self, deadline: Instant) -> Result<Vec<i32>> {
        let version = self.metadata_version;
        let body = self
            .roundtrip_bootstrap(
                METADATA,
                version,
                |buf| encode_metadata_request_topics(buf, version, Some(&[]), version < 4, false),
                deadline.saturating_duration_since(Instant::now()),
            )
            .await?;
        if body.len() > 1024 * 1024 {
            return Err(Error::protocol(
                "ListTransactions Metadata exceeds 1 MiB limit",
            ));
        }
        // Validate every borrowed field and empty topic selection before the
        // ordinary decoder allocates any broker, string or topic vector.
        validate_list_transactions_metadata(&body, version)?;
        let mut cursor = body.as_ref();
        // Empty topic selection would truncate the stored image's topic buffers.
        let metadata = decode_metadata_response(&mut cursor, version)?;
        if !cursor.is_empty() || !metadata.topics.is_empty() {
            return Err(Error::protocol(
                "unexpected ListTransactions Metadata topic or trailing bytes",
            ));
        }
        metadata.check()?;
        let mut nodes: Vec<i32> = metadata
            .brokers
            .iter()
            .map(|broker| broker.node_id)
            .collect();
        nodes.sort_unstable();
        if nodes.iter().any(|id| *id < 0)
            || nodes
                .iter()
                .zip(nodes.iter().skip(1))
                .any(|(left, right)| left == right)
        {
            return Err(Error::protocol(
                "invalid or duplicate ListTransactions broker ID",
            ));
        }
        self.cluster.apply_image(&metadata, version);
        Ok(nodes)
    }

    async fn list_transactions_on_broker<S: AsRef<str>>(
        &mut self,
        node: i32,
        query: &ListTransactionsQuery<'_, S>,
        deadline: Instant,
        budget: &mut ListTransactionsBudget,
    ) -> Result<Vec<TransactionListing>> {
        if budget.exhausted {
            return Err(Error::protocol(
                "ListTransactions aggregate response limit exhausted",
            ));
        }
        let mut attempt = 0u32;
        loop {
            if Instant::now() >= deadline {
                return Err(Error::Timeout);
            }
            let result = async {
                self.list_transactions_connect(node, deadline).await?;
                let version = self
                    .negotiated_on(node, LIST_TRANSACTIONS, 0, 2)
                    .ok_or_else(|| {
                        Error::Unsupported(format!(
                            "broker {node} does not support ListTransactions v0-2"
                        ))
                    })?;
                let conn: &mut BrokerConn = if self.targets_bootstrap(node) {
                    &mut self.conn
                } else {
                    self.conns.get_mut(&node).ok_or_else(|| {
                        Error::protocol("missing ListTransactions broker connection")
                    })?
                };
                crate::protocol::admin::ListTransactionsRequest::build_with_pattern(
                    version,
                    query.duration_ms,
                    query.pattern,
                )?;
                let body = conn
                    .roundtrip(
                        LIST_TRANSACTIONS,
                        version,
                        |buf| {
                            encode_list_transactions_states(
                                buf,
                                version,
                                query.states,
                                query.producer_ids,
                                query.duration_ms,
                                query.pattern,
                            )
                        },
                        deadline.saturating_duration_since(Instant::now()),
                    )
                    .await?;
                budget.response_bytes = budget.response_bytes.saturating_add(body.len());
                if budget.response_bytes > 16 * 1024 * 1024 {
                    budget.exhausted = true;
                    return Err(Error::protocol(
                        "ListTransactions response bytes exceed local limit",
                    ));
                }
                validate_list_transactions_body(
                    &body,
                    100_000usize.saturating_sub(budget.listings),
                )?;
                let mut cursor = body.as_ref();
                let response = decode_list_transactions_response(&mut cursor, version)?;
                if !cursor.is_empty() {
                    return Err(Error::protocol("trailing ListTransactions response bytes"));
                }
                if response.error_code != 0 {
                    return Err(Error::broker(
                        response.error_code,
                        format!("ListTransactions broker {node}"),
                    ));
                }
                budget.listings += response.transaction_states.len();
                Ok(response.transaction_states)
            }
            .await;
            match result {
                Err(error) if list_transactions_retryable(&error) && attempt < 7 => {
                    // Loading is a complete broker response. Keep the authenticated
                    // socket and its API ranges while backing off on this broker.
                    if error.broker_code() != Some(error::COORDINATOR_LOAD_IN_PROGRESS) {
                        self.drop_node_conn(node).await;
                    }
                    if matches!(&error, Error::Io(_)) && budget.refreshes < 3 {
                        budget.refreshes += 1;
                        let _ = self.list_transactions_broker_ids(deadline).await?;
                    }
                    self.wait_retry(&mut attempt, deadline).await?;
                }
                other => return other,
            }
        }
    }

    async fn list_transactions_connect(&mut self, node: i32, deadline: Instant) -> Result<()> {
        if self.targets_bootstrap(node) {
            return self.ensure_bootstrap(deadline).await;
        }
        if self.conns.get(&node).is_some_and(|conn| {
            conn.is_closed()
                || conn.idle_expired(self.cfg.connections_max_idle)
                || self
                    .cluster
                    .brokers
                    .get(&node)
                    .is_none_or(|addr| addr != conn.addr())
        }) {
            self.discard_node_conn(node).await;
        }
        if self.conns.contains_key(&node) {
            return Ok(());
        }
        let address =
            self.cluster.brokers.get(&node).cloned().ok_or_else(|| {
                Error::protocol(format!("unknown ListTransactions broker {node}"))
            })?;
        let failures = self.reconnect_fails.get(&node).copied().unwrap_or(0);
        let delay = crate::config::reconnect_backoff_delay(
            self.cfg.reconnect_backoff,
            self.cfg.reconnect_backoff_max,
            failures,
        );
        if !delay.is_zero() {
            let now = Instant::now();
            if now >= deadline {
                return Err(Error::Timeout);
            }
            tokio::time::sleep(delay.min(deadline.saturating_duration_since(now))).await;
        }
        if Instant::now() >= deadline {
            return Err(Error::Timeout);
        }
        match self.open_node_conn_until(&address, deadline).await {
            Ok(connection) => {
                let _ = self.reconnect_fails.remove(&node);
                let _ = self.conns.insert(node, connection);
                Ok(())
            }
            Err(error) => {
                let _ = crate::config::bump_reconnect_fails(&mut self.reconnect_fails, node);
                Err(error)
            }
        }
    }
}
