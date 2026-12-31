//! Producer state codecs: DescribeProducers and AllocateProducerIds.

use std::collections::HashMap;
use std::fmt;

use bytes::{Buf, BufMut, BytesMut};

use super::{write_java_bracket_list, write_java_optional_int, write_java_optional_long};
use crate::error::Result;
use crate::protocol::buf;

/// One active producer in DescribeProducers (api 61, KIP-360).
///
/// Java `ProducerState`. [`Self::coordinator_epoch`] /
/// [`Self::current_txn_start_offset`] are `None` when the wire value is
/// negative (Java `OptionalInt` / `OptionalLong`). [`std::fmt::Display`] is Java
/// `ProducerState.toString`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ActiveProducer {
    /// Producer id, or `-1`.
    pub producer_id: i64,
    /// Producer epoch, or `-1`.
    pub producer_epoch: i32,
    /// Last Produce sequence number.
    pub last_sequence: i32,
    /// Last Produce timestamp (milliseconds).
    pub last_timestamp: i64,
    /// Transaction coordinator epoch.
    pub coordinator_epoch: i32,
    /// Start offset of the current transaction, or `-1`.
    pub current_txn_start_offset: i64,
}

impl ActiveProducer {
    /// Construct [`Self`].
    #[must_use]
    pub fn new(
        producer_id: i64,
        producer_epoch: i32,
        last_sequence: i32,
        last_timestamp: i64,
        coordinator_epoch: i32,
        current_txn_start_offset: i64,
    ) -> Self {
        Self {
            producer_id,
            producer_epoch,
            last_sequence,
            last_timestamp,
            coordinator_epoch,
            current_txn_start_offset,
        }
    }

    /// Java `ProducerState.producerId`.
    #[must_use]
    pub fn producer_id(&self) -> i64 {
        self.producer_id
    }

    /// Java `ProducerState.producerEpoch`.
    #[must_use]
    pub fn producer_epoch(&self) -> i32 {
        self.producer_epoch
    }

    /// Java `ProducerState.lastSequence`.
    #[must_use]
    pub fn last_sequence(&self) -> i32 {
        self.last_sequence
    }

    /// Java `ProducerState.lastTimestamp`.
    #[must_use]
    pub fn last_timestamp(&self) -> i64 {
        self.last_timestamp
    }

    /// Java `ProducerState.coordinatorEpoch` (`None` when the wire value is negative).
    #[must_use]
    pub fn coordinator_epoch(&self) -> Option<i32> {
        (self.coordinator_epoch >= 0).then_some(self.coordinator_epoch)
    }

    /// Java `ProducerState.currentTransactionStartOffset` (`None` when the wire value is negative).
    #[must_use]
    pub fn current_txn_start_offset(&self) -> Option<i64> {
        (self.current_txn_start_offset >= 0).then_some(self.current_txn_start_offset)
    }
}

impl fmt::Display for ActiveProducer {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("ProducerState(producerId=")?;
        write!(f, "{}", self.producer_id)?;
        f.write_str(", producerEpoch=")?;
        write!(f, "{}", self.producer_epoch)?;
        f.write_str(", lastSequence=")?;
        write!(f, "{}", self.last_sequence)?;
        f.write_str(", lastTimestamp=")?;
        write!(f, "{}", self.last_timestamp)?;
        f.write_str(", coordinatorEpoch=")?;
        write_java_optional_int(f, self.coordinator_epoch())?;
        f.write_str(", currentTransactionStartOffset=")?;
        write_java_optional_long(f, self.current_txn_start_offset())?;
        f.write_str(")")
    }
}

/// Per-partition DescribeProducers result. ErrorCode sits here, not
/// at the top of the response body.
///
/// [`Self::error`] is Java `DescribeProducersRequest.getErrorResponse`
/// partition body. [`std::fmt::Display`] is Java
/// `DescribeProducersResult.PartitionProducerState.toString`
/// (`activeProducers` only).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DescribeProducersPartition {
    /// Partition index.
    pub partition_index: i32,
    /// Kafka error code (`0` is success).
    pub error_code: i16,
    /// Broker error message, when present.
    pub error_message: Option<String>,
    /// Active producers on this partition.
    pub active_producers: Vec<ActiveProducer>,
}

impl DescribeProducersPartition {
    /// Construct [`Self`].
    #[must_use]
    pub fn new(
        partition_index: i32,
        error_code: i16,
        error_message: Option<String>,
        active_producers: Vec<ActiveProducer>,
    ) -> Self {
        Self {
            partition_index,
            error_code,
            error_message,
            active_producers,
        }
    }

    /// Java `DescribeProducersRequest.getErrorResponse` partition body.
    ///
    /// Empty `activeProducers`. `errorMessage` is the JSON default (`null`).
    #[must_use]
    pub fn error(partition_index: i32, error_code: i16) -> Self {
        Self::new(partition_index, error_code, None, Vec::new())
    }

    /// Partition index.
    #[must_use]
    pub fn partition_index(&self) -> i32 {
        self.partition_index
    }

    /// Kafka error code (`0` is success).
    #[must_use]
    pub fn error_code(&self) -> i16 {
        self.error_code
    }

    /// Broker error message, when present.
    #[must_use]
    pub fn error_message(&self) -> Option<&str> {
        self.error_message.as_deref()
    }

    /// Java `DescribeProducersResult.PartitionProducerState.activeProducers`.
    #[must_use]
    pub fn active_producers(&self) -> &[ActiveProducer] {
        &self.active_producers
    }
}

impl fmt::Display for DescribeProducersPartition {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("PartitionProducerState(activeProducers=")?;
        write_java_bracket_list(f, &self.active_producers)?;
        f.write_str(")")
    }
}

/// One topic in a DescribeProducers v0 response.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DescribeProducersTopic {
    /// Topic, resource, group, or feature name.
    pub name: String,
    /// Partitions in this topic.
    pub partitions: Vec<DescribeProducersPartition>,
}

impl DescribeProducersTopic {
    /// Construct [`Self`].
    #[must_use]
    pub fn new(name: impl Into<String>, partitions: Vec<DescribeProducersPartition>) -> Self {
        Self {
            name: name.into(),
            partitions,
        }
    }

    /// Topic name.
    #[must_use]
    pub fn name(&self) -> &str {
        self.name.as_str()
    }

    /// Per-partition producer state.
    #[must_use]
    pub fn partitions(&self) -> &[DescribeProducersPartition] {
        &self.partitions
    }
}

/// DescribeProducers v0 response body. There is no top-level ErrorCode
/// after throttle; the first-partition code is later in the body.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DescribeProducersResponse {
    /// DescribeProducers `ThrottleTimeMs` (JSON `0+`). First field.
    /// JSON default is `0`.
    pub throttle_time_ms: i32,
    /// Topics in this request or response.
    pub topics: Vec<DescribeProducersTopic>,
}

impl DescribeProducersResponse {
    /// Construct [`Self`].
    #[must_use]
    pub fn new(topics: Vec<DescribeProducersTopic>) -> Self {
        Self {
            throttle_time_ms: 0,
            topics,
        }
    }

    /// DescribeProducers `ThrottleTimeMs` (JSON `0+`).
    #[must_use]
    pub fn throttle_time_ms(&self) -> i32 {
        self.throttle_time_ms
    }

    /// Per-topic producer state.
    #[must_use]
    pub fn topics(&self) -> &[DescribeProducersTopic] {
        &self.topics
    }

    /// Java `DescribeProducersResponse.errorCounts`.
    ///
    /// Counts partition-level error codes (including `NONE`). There is
    /// no top-level `errorCode`.
    #[must_use]
    pub fn error_counts(&self) -> HashMap<i16, i32> {
        let mut counts = HashMap::new();
        for topic in &self.topics {
            for partition in &topic.partitions {
                let count = counts.entry(partition.error_code).or_insert(0);
                *count += 1;
            }
        }
        counts
    }
}

/// One topic in a DescribeProducers request (Topics array element).
///
/// [`Self::error_result`] is Java `DescribeProducersRequest.getErrorResponse`
/// one topic.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DescribeProducersTopicRequest {
    /// Topic name.
    pub name: String,
    /// Partition indexes to describe.
    pub partition_indexes: Vec<i32>,
}

impl DescribeProducersTopicRequest {
    /// Java `DescribeProducersRequest.getErrorResponse` one topic.
    ///
    /// Each partition is [`DescribeProducersPartition::error`]. Throttle is
    /// the JSON default (`0`) from [`DescribeProducersResponse::new`];
    /// official Java also leaves `throttleTimeMs` at the JSON default
    /// (does not set the argument).
    #[must_use]
    pub fn error_result(&self, error_code: i16) -> DescribeProducersTopic {
        DescribeProducersTopic::new(
            self.name.clone(),
            self.partition_indexes
                .iter()
                .map(|&p| DescribeProducersPartition::error(p, error_code))
                .collect(),
        )
    }
}

/// Java `DescribeProducersRequest` helpers.
///
/// [`Self::add_topic`] is Java `DescribeProducersRequest.Builder.addTopic`.
pub struct DescribeProducersRequest;

impl DescribeProducersRequest {
    /// Java `DescribeProducersRequest.Builder.addTopic`.
    ///
    /// A Topics entry with `Name` and empty `PartitionIndexes` (JSON
    /// default empty array). Java also appends the entry to `data.topics()`
    /// and returns it so the caller can add indexes. Encode still writes
    /// the Topics list independently. This crate speaks 0. This is not
    /// [`DescribeProducersTopicRequest::error_result`].
    #[must_use]
    pub fn add_topic(name: impl Into<String>) -> DescribeProducersTopicRequest {
        DescribeProducersTopicRequest {
            name: name.into(),
            partition_indexes: Vec::new(),
        }
    }
}

/// DescribeProducers v0 (flexible from v0; KIP-360).
///
/// Official Apache JSON (`apiKey: 61`, `validVersions: "0"`,
/// `flexibleVersions: "0+"`, listeners `broker` only) and
/// kafka-protocol 0.18.0 (`DescribeProducersRequest` /
/// `DescribeProducersResponse`, `VERSIONS` min=max=0). This crate
/// targets v0, the only version. Request encode used
/// `features = ["client"]`; response encode used `broker`.
/// Request: compact `Topics` of `{Name, compact PartitionIndexes
/// INT32[], tagged}`, tagged. Response: `ThrottleTimeMs` INT32,
/// compact `Topics` of `{Name, compact Partitions of
/// {PartitionIndex INT32, ErrorCode INT16, compact nullable
/// ErrorMessage, compact ActiveProducers of {ProducerId INT64,
/// ProducerEpoch INT32, LastSequence INT32, LastTimestamp INT64,
/// CoordinatorEpoch INT32, CurrentTxnStartOffset INT64, tagged},
/// tagged}, tagged}`, tagged. **ErrorCode is per-partition**, not
/// top-level. Measured independently on leftover-empty fixture topic
/// `"t"` partition `0`: the first-partition ErrorCode is the INT16
/// at **bytes 12–13**, after throttle, compact topics len, compact
/// name `"t"`, compact partitions len, and PartitionIndex — not
/// bytes 4–5. This is a partition-leader hop, not a controller hop
/// and not a transaction-coordinator hop.
pub fn encode_describe_producers_request(
    buf: &mut BytesMut,
    topic: &str,
    partitions: &[i32],
) -> crate::error::Result<()> {
    buf::put_array_len(buf, true, Some(1))?;
    buf::put_compact_string(buf, Some(topic))?;
    buf::put_array_len(buf, true, Some(partitions.len()))?;
    for partition in partitions {
        buf.put_i32(*partition);
    }
    buf::put_empty_tagged_fields(buf);
    buf::put_empty_tagged_fields(buf);
    Ok(())
}

/// DescribeProducers Topics of N (Java `describeProducers(Collection)`).
pub fn encode_describe_producers_topics_request(
    buf: &mut BytesMut,
    topics: &[DescribeProducersTopicRequest],
) -> crate::error::Result<()> {
    buf::put_array_len(buf, true, Some(topics.len()))?;
    for topic in topics {
        buf::put_compact_string(buf, Some(&topic.name))?;
        let partitions = &topic.partition_indexes;
        buf::put_array_len(buf, true, Some(partitions.len()))?;
        for p in partitions {
            buf.put_i32(*p);
        }
        buf::put_empty_tagged_fields(buf);
    }
    buf::put_empty_tagged_fields(buf);
    Ok(())
}

/// Decode a DescribeProducers request (first topic).
pub fn decode_describe_producers_request<B: Buf>(buf: &mut B) -> Result<(String, Vec<i32>)> {
    let topics = decode_describe_producers_topics_request(buf)?;
    match topics.into_iter().next() {
        Some(t) => Ok((t.name, t.partition_indexes)),
        None => Ok((String::new(), Vec::new())),
    }
}

/// Decode DescribeProducers: every topic plus partition indexes.
pub fn decode_describe_producers_topics_request<B: Buf>(
    buf: &mut B,
) -> Result<Vec<DescribeProducersTopicRequest>> {
    let n = buf::get_array_len(buf, true)?.unwrap_or(0);
    let mut topics = Vec::with_capacity(n);
    for _ in 0..n {
        let name = buf::get_compact_string(buf)?.unwrap_or_default();
        let pn = buf::get_array_len(buf, true)?.unwrap_or(0);
        let mut partition_indexes = Vec::with_capacity(pn);
        for _ in 0..pn {
            partition_indexes.push(buf::get_i32(buf)?);
        }
        buf::skip_tagged_fields(buf)?;
        topics.push(DescribeProducersTopicRequest {
            name,
            partition_indexes,
        });
    }
    buf::skip_tagged_fields(buf)?;
    Ok(topics)
}

/// Encode a DescribeProducers response.
///
/// ThrottleTimeMs is JSON `0+` (`resp.throttle_time_ms`; JSON default
/// `0`). Kafka 4.0 `validVersions` is `"0"`. This crate speaks 0. v1+
/// is not spoken. There is no top-level ErrorCode.
pub fn encode_describe_producers_response(
    buf: &mut BytesMut,
    resp: &DescribeProducersResponse,
) -> crate::error::Result<()> {
    buf.put_i32(resp.throttle_time_ms);
    buf::put_array_len(buf, true, Some(resp.topics.len()))?;
    for topic in &resp.topics {
        buf::put_compact_string(buf, Some(&topic.name))?;
        buf::put_array_len(buf, true, Some(topic.partitions.len()))?;
        for p in &topic.partitions {
            buf.put_i32(p.partition_index);
            buf.put_i16(p.error_code);
            buf::put_compact_string(buf, p.error_message.as_deref())?;
            buf::put_array_len(buf, true, Some(p.active_producers.len()))?;
            for prod in &p.active_producers {
                buf.put_i64(prod.producer_id);
                buf.put_i32(prod.producer_epoch);
                buf.put_i32(prod.last_sequence);
                buf.put_i64(prod.last_timestamp);
                buf.put_i32(prod.coordinator_epoch);
                buf.put_i64(prod.current_txn_start_offset);
                buf::put_empty_tagged_fields(buf);
            }
            buf::put_empty_tagged_fields(buf);
        }
        buf::put_empty_tagged_fields(buf);
    }
    buf::put_empty_tagged_fields(buf);
    Ok(())
}

/// Decode a DescribeProducers response.
///
/// ThrottleTimeMs is JSON `0+` (always on the wire). There is no
/// top-level ErrorCode.
pub fn decode_describe_producers_response<B: Buf>(
    buf: &mut B,
) -> Result<DescribeProducersResponse> {
    let throttle_time_ms = buf::get_i32(buf)?;
    let tn = buf::get_array_len(buf, true)?.unwrap_or(0);
    let mut topics = Vec::with_capacity(tn);
    for _ in 0..tn {
        let name = buf::get_compact_string(buf)?.unwrap_or_default();
        let pn = buf::get_array_len(buf, true)?.unwrap_or(0);
        let mut partitions = Vec::with_capacity(pn);
        for _ in 0..pn {
            let partition_index = buf::get_i32(buf)?;
            let error_code = buf::get_i16(buf)?;
            let error_message = buf::get_compact_string(buf)?;
            let an = buf::get_array_len(buf, true)?.unwrap_or(0);
            let mut active_producers = Vec::with_capacity(an);
            for _ in 0..an {
                let producer_id = buf::get_i64(buf)?;
                let producer_epoch = buf::get_i32(buf)?;
                let last_sequence = buf::get_i32(buf)?;
                let last_timestamp = buf::get_i64(buf)?;
                let coordinator_epoch = buf::get_i32(buf)?;
                let current_txn_start_offset = buf::get_i64(buf)?;
                buf::skip_tagged_fields(buf)?;
                active_producers.push(ActiveProducer {
                    producer_id,
                    producer_epoch,
                    last_sequence,
                    last_timestamp,
                    coordinator_epoch,
                    current_txn_start_offset,
                });
            }
            buf::skip_tagged_fields(buf)?;
            partitions.push(DescribeProducersPartition {
                partition_index,
                error_code,
                error_message,
                active_producers,
            });
        }
        buf::skip_tagged_fields(buf)?;
        topics.push(DescribeProducersTopic { name, partitions });
    }
    buf::skip_tagged_fields(buf)?;
    Ok(DescribeProducersResponse {
        throttle_time_ms,
        topics,
    })
}

/// AllocateProducerIds v0 response (top-level error after throttle).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AllocateProducerIdsResponse {
    /// AllocateProducerIds `ThrottleTimeMs` (JSON `0+`). First field.
    /// JSON default is `0`.
    pub throttle_time_ms: i32,
    /// Kafka error code (`0` is success).
    pub error_code: i16,
    /// First producer id in the allocated block.
    pub producer_id_start: i64,
    /// Number of producer ids in the allocated block.
    pub producer_id_len: i32,
}

impl AllocateProducerIdsResponse {
    /// Construct [`Self`].
    #[must_use]
    pub fn new(error_code: i16, producer_id_start: i64, producer_id_len: i32) -> Self {
        Self {
            throttle_time_ms: 0,
            error_code,
            producer_id_start,
            producer_id_len,
        }
    }

    /// Java `AllocateProducerIdsResponse.errorCounts`.
    ///
    /// Top-level `errorCode` only, including `NONE` (Java
    /// `Collections.singletonMap`). ProducerIdStart / ProducerIdLen are
    /// not counted. This is not InitProducerId / DescribeCluster
    /// `errorCounts`.
    #[must_use]
    pub fn error_counts(&self) -> HashMap<i16, i32> {
        HashMap::from([(self.error_code, 1)])
    }
}

/// Java `AllocateProducerIdsRequest` helpers.
pub struct AllocateProducerIdsRequest;

impl AllocateProducerIdsRequest {
    /// Java `AllocateProducerIdsRequest.getErrorResponse`.
    ///
    /// Sets the top-level `ErrorCode`. ProducerIdStart / ProducerIdLen
    /// stay the JSON default (`0`). Request BrokerId / BrokerEpoch are
    /// not copied. ThrottleTimeMs is JSON `0+` (JSON default `0`;
    /// [`AllocateProducerIdsResponse::new`] fills `0`). Official Java
    /// `getErrorResponse` sets `throttleTimeMs` from the argument.
    /// Java `error()` is `Errors.forCode` only (identity on i16; not
    /// mapped). This is not [`AllocateProducerIdsResponse::error_counts`] /
    /// DescribeDelegationToken `getErrorResponse` / UnregisterBroker
    /// `getErrorResponse`.
    #[must_use]
    pub fn error_response(error_code: i16) -> AllocateProducerIdsResponse {
        AllocateProducerIdsResponse::new(error_code, 0, 0)
    }
}

/// AllocateProducerIds v0 (flexible from v0; KIP-730).
///
/// Official Apache JSON (`apiKey: 67`, `validVersions: "0"`,
/// `flexibleVersions: "0+"`) and kafka-protocol 0.18.0: this crate
/// targets v0, the only version a client encodes (`VERSIONS` min=max=0).
/// v0 is flexible. Request: `BrokerId` INT32, `BrokerEpoch` INT64,
/// tagged. No timeout field. Response: `ThrottleTimeMs` INT32,
/// `ErrorCode` INT16, `ProducerIdStart` INT64, `ProducerIdLen` INT32,
/// tagged. There is a top-level `error_code` — 41 is that INT16 after
/// throttle (bytes 4–5). Fixture broker id/epoch only; not a live
/// cluster PID allocator.
pub fn encode_allocate_producer_ids_request(
    buf: &mut BytesMut,
    broker_id: i32,
    broker_epoch: i64,
) -> crate::error::Result<()> {
    buf.put_i32(broker_id);
    buf.put_i64(broker_epoch);
    buf::put_empty_tagged_fields(buf);
    Ok(())
}

/// Decode an AllocateProducerIds request.
pub fn decode_allocate_producer_ids_request<B: Buf>(buf: &mut B) -> Result<(i32, i64)> {
    let broker_id = buf::get_i32(buf)?;
    let broker_epoch = buf::get_i64(buf)?;
    buf::skip_tagged_fields(buf)?;
    Ok((broker_id, broker_epoch))
}

/// Encode an AllocateProducerIds response.
///
/// ThrottleTimeMs is JSON `0+` (`resp.throttle_time_ms`; JSON default
/// `0`). Kafka 4.0 `validVersions` is `"0"`. This crate speaks 0. v1+
/// is not spoken. Top-level ErrorCode is at bytes 4–5.
pub fn encode_allocate_producer_ids_response(
    buf: &mut BytesMut,
    resp: &AllocateProducerIdsResponse,
) -> crate::error::Result<()> {
    buf.put_i32(resp.throttle_time_ms);
    buf.put_i16(resp.error_code);
    buf.put_i64(resp.producer_id_start);
    buf.put_i32(resp.producer_id_len);
    buf::put_empty_tagged_fields(buf);
    Ok(())
}

/// Decode an AllocateProducerIds response.
///
/// ThrottleTimeMs is JSON `0+` (always on the wire). Top-level ErrorCode
/// is at bytes 4–5.
pub fn decode_allocate_producer_ids_response<B: Buf>(
    buf: &mut B,
) -> Result<AllocateProducerIdsResponse> {
    let throttle_time_ms = buf::get_i32(buf)?;
    let error_code = buf::get_i16(buf)?;
    let producer_id_start = buf::get_i64(buf)?;
    let producer_id_len = buf::get_i32(buf)?;
    buf::skip_tagged_fields(buf)?;
    Ok(AllocateProducerIdsResponse {
        throttle_time_ms,
        error_code,
        producer_id_start,
        producer_id_len,
    })
}

#[cfg(test)]
mod tests;
