//! Produce codec.

use super::api_versions::expect_end;
use super::metadata::{metadata_array_len, metadata_string_len, MetadataResponse};
use super::nodes::{
    decode_top_level_node_endpoints, encode_top_level_node_endpoints, NodeEndpoint,
};
use super::reserve_additional;
use crate::error::{Error, Result};
use crate::protocol::records::RecordBatch;
use crate::protocol::{buf, records};
use bytes::{Buf, BufMut, Bytes, BytesMut};
use std::collections::{HashMap, HashSet};
use std::fmt;

/// One topic in a Produce request.
///
/// [`Self::error_result`] is Java `ProduceRequest.getErrorResponse` one topic.
#[derive(Debug, Clone)]
pub struct ProduceTopicData {
    /// Topic name.
    pub topic: String,
    /// Partition batches.
    pub partitions: Vec<ProducePartitionData>,
}

impl ProduceTopicData {
    /// Java `ProduceRequest.getErrorResponse` one topic.
    ///
    /// Maps each request partition through
    /// [`ProducePartitionResponse::partition_response`]. Java returns null
    /// when `acks` is 0 (whole request). `recordErrors` is the empty array
    /// and `errorMessage` is null (JSON defaults). Throttle on the
    /// response is the JSON default (`0`).
    #[must_use]
    pub fn error_result(&self, error_code: i16) -> Vec<ProducePartitionResponse> {
        self.partitions
            .iter()
            .map(|p| {
                ProducePartitionResponse::partition_response(
                    self.topic.clone(),
                    p.index,
                    error_code,
                )
            })
            .collect()
    }
}

/// One partition in a Produce request.
#[derive(Debug, Clone)]
pub struct ProducePartitionData {
    /// Partition index.
    pub index: i32,
    /// Record batch to produce.
    pub records: RecordBatch,
}

/// One record that caused a Produce batch to be dropped (KIP-467).
///
/// Java `ProduceResponse.RecordError`. [`std::fmt::Display`] is Java
/// `RecordError.toString` (`message=null` when [`Self::message`] is `None`;
/// otherwise the text is single-quoted). Duplicate `batchIndex` values are
/// kept (`ArrayList`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProduceRecordError {
    /// Batch index of the rejected record (Java `RecordError.batchIndex`).
    pub batch_index: i32,
    /// Per-record error text (Java `RecordError.message`; `None` is null).
    pub message: Option<String>,
}

impl ProduceRecordError {
    /// Java `ProduceResponse.RecordError(int, String)`.
    ///
    /// `None` is Java `null`. The one-argument Java constructor is this
    /// with `message` `None`.
    #[must_use]
    pub fn new(batch_index: i32, message: Option<String>) -> Self {
        Self {
            batch_index,
            message,
        }
    }

    /// Java `RecordError.batchIndex`.
    #[must_use]
    pub fn batch_index(&self) -> i32 {
        self.batch_index
    }

    /// Java `RecordError.message` (`None` is Java `null`).
    #[must_use]
    pub fn message(&self) -> Option<&str> {
        self.message.as_deref()
    }
}

impl fmt::Display for ProduceRecordError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("RecordError(batchIndex=")?;
        write!(f, "{}", self.batch_index)?;
        f.write_str(", message=")?;
        match self.message.as_deref() {
            None => f.write_str("null")?,
            Some(message) => {
                f.write_str("'")?;
                f.write_str(message)?;
                f.write_str("'")?;
            }
        }
        f.write_str(")")
    }
}

/// One partition in a Produce response.
///
/// [`Self::INVALID_OFFSET`] is Java `ProduceResponse.INVALID_OFFSET`.
/// [`Self::partition_response`] is Java `ProduceResponse.PartitionResponse(Errors)`
/// (`baseOffset` / `logStartOffset` [`Self::INVALID_OFFSET`], `logAppendTime`
/// [`RecordBatch::NO_TIMESTAMP`], empty `recordErrors`, null `errorMessage`).
/// [`Self::partition_response_with_offsets`] is Java
/// `ProduceResponse.PartitionResponse(Errors, long, long, long)` (empty
/// `recordErrors`, null `errorMessage`; Java `lastOffset` stays
/// [`Self::INVALID_OFFSET`] and is not stored).
/// [`Self::partition_response_with_message`] is Java
/// `ProduceResponse.PartitionResponse(Errors, String)` (same sentinels as
/// [`Self::partition_response`]; empty `recordErrors`; Java `lastOffset`
/// stays [`Self::INVALID_OFFSET`] and is not stored).
/// [`Self::partition_response_with_record_errors`] is Java
/// `ProduceResponse.PartitionResponse(Errors, long, long, long, List)`
/// (`recordErrors` from the argument; null `errorMessage`; Java `lastOffset`
/// stays [`Self::INVALID_OFFSET`] and is not stored).
/// [`Self::partition_response_with_record_errors_and_message`] is Java
/// `ProduceResponse.PartitionResponse(Errors, long, long, long, List, String)`
/// (`recordErrors` and `errorMessage` from the arguments; Java `lastOffset`
/// stays [`Self::INVALID_OFFSET`] and is not stored).
/// [`Self::partition_response_with_current_leader`] is Java
/// `ProduceResponse.PartitionResponse(Errors, long, long, long, List, String, LeaderIdAndEpoch)`
/// (`recordErrors` / `errorMessage` / CurrentLeader from the arguments; Java
/// `lastOffset` stays [`Self::INVALID_OFFSET`] and is not stored). Decode below v2 fills
/// [`RecordBatch::NO_TIMESTAMP`]; decode below v5 fills
/// [`Self::INVALID_OFFSET`]. Decode below v8 fills empty `recordErrors` and
/// null `errorMessage`. Omitted v10+ CurrentLeader fills
/// [`MetadataResponse::NO_LEADER_ID`] /
/// [`RecordBatch::NO_PARTITION_LEADER_EPOCH`] (JSON defaults).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProducePartitionResponse {
    /// Topic name.
    pub topic: String,
    /// Partition index.
    pub partition: i32,
    /// Kafka error code (`0` is success).
    pub error_code: i16,
    /// First offset assigned to the batch, or [`Self::INVALID_OFFSET`].
    pub base_offset: i64,
    /// Log append time, or [`RecordBatch::NO_TIMESTAMP`].
    pub log_append_time_ms: i64,
    /// Log start offset, or [`Self::INVALID_OFFSET`] when omitted below v5.
    pub log_start_offset: i64,
    /// Produce v10+ CurrentLeader `LeaderId`, or
    /// [`MetadataResponse::NO_LEADER_ID`] when omitted (JSON default).
    pub current_leader_id: i32,
    /// Produce v10+ CurrentLeader `LeaderEpoch`, or
    /// [`RecordBatch::NO_PARTITION_LEADER_EPOCH`] when omitted (JSON default).
    pub current_leader_epoch: i32,
    /// Produce v8+ `RecordErrors` (Java `PartitionResponse.recordErrors`).
    /// Empty below v8 and when the broker sends none. Duplicates are kept.
    pub record_errors: Vec<ProduceRecordError>,
    /// Produce v8+ `ErrorMessage` (Java `PartitionResponse.errorMessage`).
    /// `None` is Java `null` (JSON default; omitted below v8).
    pub error_message: Option<String>,
}

impl ProducePartitionResponse {
    /// Java `ProduceResponse.INVALID_OFFSET`.
    pub const INVALID_OFFSET: i64 = -1;

    /// Java `ProduceResponse.PartitionResponse(Errors)`.
    ///
    /// Java calls [`Self::partition_response_with_offsets`] with
    /// [`Self::INVALID_OFFSET`] / [`RecordBatch::NO_TIMESTAMP`] /
    /// [`Self::INVALID_OFFSET`]. CurrentLeader is the Apache JSON default
    /// ([`MetadataResponse::NO_LEADER_ID`] /
    /// [`RecordBatch::NO_PARTITION_LEADER_EPOCH`]). `recordErrors` is empty
    /// and `errorMessage` is null. Java `PartitionResponse` has no topic
    /// name; this type does, so callers pass it.
    #[must_use]
    pub fn partition_response(topic: impl Into<String>, partition: i32, error_code: i16) -> Self {
        Self::partition_response_with_offsets(
            topic,
            partition,
            error_code,
            Self::INVALID_OFFSET,
            RecordBatch::NO_TIMESTAMP,
            Self::INVALID_OFFSET,
        )
    }

    /// Java `ProduceResponse.PartitionResponse(Errors, long, long, long)`.
    ///
    /// Sets `baseOffset` / `logAppendTime` / `logStartOffset` from the
    /// arguments. Java `lastOffset` stays [`Self::INVALID_OFFSET`] and is
    /// not a ProduceResponse field. `recordErrors` is empty and
    /// `errorMessage` is null. CurrentLeader is the Apache JSON default
    /// ([`MetadataResponse::NO_LEADER_ID`] /
    /// [`RecordBatch::NO_PARTITION_LEADER_EPOCH`]). Encode below v5 omits
    /// `logStartOffset`; decode fills [`Self::INVALID_OFFSET`]. Encode
    /// still writes independently. This crate speaks 3–13. This is not
    /// [`Self::partition_response`] / [`ProduceResponse::to_data`] /
    /// [`ProduceRequest::error_response`].
    #[must_use]
    pub fn partition_response_with_offsets(
        topic: impl Into<String>,
        partition: i32,
        error_code: i16,
        base_offset: i64,
        log_append_time_ms: i64,
        log_start_offset: i64,
    ) -> Self {
        Self {
            topic: topic.into(),
            partition,
            error_code,
            base_offset,
            log_append_time_ms,
            log_start_offset,
            current_leader_id: MetadataResponse::NO_LEADER_ID,
            current_leader_epoch: RecordBatch::NO_PARTITION_LEADER_EPOCH,
            record_errors: Vec::new(),
            error_message: None,
        }
    }

    /// Java `ProduceResponse.PartitionResponse(Errors, String)`.
    ///
    /// Same `baseOffset` / `logAppendTime` / `logStartOffset` sentinels as
    /// [`Self::partition_response`]. Java `lastOffset` stays
    /// [`Self::INVALID_OFFSET`] and is not a ProduceResponse field.
    /// `recordErrors` is empty. `errorMessage` is the argument (`None` is
    /// Java `null`). CurrentLeader is the Apache JSON default
    /// ([`MetadataResponse::NO_LEADER_ID`] /
    /// [`RecordBatch::NO_PARTITION_LEADER_EPOCH`]). Encode below v8 omits
    /// `errorMessage`; decode fills `None`. Encode still writes
    /// independently. This crate speaks 3–13. This is not
    /// [`Self::partition_response`] /
    /// [`Self::partition_response_with_offsets`] /
    /// [`ProduceResponse::to_data`] / [`ProduceRequest::error_response`].
    #[must_use]
    pub fn partition_response_with_message(
        topic: impl Into<String>,
        partition: i32,
        error_code: i16,
        error_message: Option<String>,
    ) -> Self {
        let mut part = Self::partition_response(topic, partition, error_code);
        part.error_message = error_message;
        part
    }

    /// Java `ProduceResponse.PartitionResponse(Errors, long, long, long, List)`.
    ///
    /// Sets `baseOffset` / `logAppendTime` / `logStartOffset` /
    /// `recordErrors` from the arguments. Java `lastOffset` stays
    /// [`Self::INVALID_OFFSET`] and is not a ProduceResponse field.
    /// `errorMessage` is null. Duplicate `batchIndex` values are kept
    /// (`ArrayList`). CurrentLeader is the Apache JSON default
    /// ([`MetadataResponse::NO_LEADER_ID`] /
    /// [`RecordBatch::NO_PARTITION_LEADER_EPOCH`]). Encode below v8 omits
    /// `recordErrors`; decode fills empty. Encode still writes
    /// independently. This crate speaks 3–13. This is not
    /// [`Self::partition_response`] /
    /// [`Self::partition_response_with_offsets`] /
    /// [`Self::partition_response_with_message`] /
    /// [`ProduceResponse::to_data`] / [`ProduceRequest::error_response`].
    #[must_use]
    pub fn partition_response_with_record_errors(
        topic: impl Into<String>,
        partition: i32,
        error_code: i16,
        base_offset: i64,
        log_append_time_ms: i64,
        log_start_offset: i64,
        record_errors: Vec<ProduceRecordError>,
    ) -> Self {
        let mut part = Self::partition_response_with_offsets(
            topic,
            partition,
            error_code,
            base_offset,
            log_append_time_ms,
            log_start_offset,
        );
        part.record_errors = record_errors;
        part
    }

    /// Java `ProduceResponse.PartitionResponse(Errors, long, long, long, List, String)`.
    ///
    /// Sets `baseOffset` / `logAppendTime` / `logStartOffset` /
    /// `recordErrors` / `errorMessage` from the arguments. Java
    /// `lastOffset` stays [`Self::INVALID_OFFSET`] and is not a
    /// ProduceResponse field. `None` `errorMessage` is Java `null`.
    /// Duplicate `batchIndex` values are kept (`ArrayList`). CurrentLeader
    /// is the Apache JSON default ([`MetadataResponse::NO_LEADER_ID`] /
    /// [`RecordBatch::NO_PARTITION_LEADER_EPOCH`]). Encode below v8 omits
    /// `recordErrors` and `errorMessage`; decode fills empty / `None`.
    /// Encode still writes independently. This crate speaks 3–13. This is
    /// not [`Self::partition_response`] /
    /// [`Self::partition_response_with_offsets`] /
    /// [`Self::partition_response_with_message`] /
    /// [`Self::partition_response_with_record_errors`] /
    /// [`ProduceResponse::to_data`] / [`ProduceRequest::error_response`].
    #[must_use]
    #[expect(
        clippy::too_many_arguments,
        reason = "Java PartitionResponse six-arg plus topic and partition stored on this type"
    )]
    pub fn partition_response_with_record_errors_and_message(
        topic: impl Into<String>,
        partition: i32,
        error_code: i16,
        base_offset: i64,
        log_append_time_ms: i64,
        log_start_offset: i64,
        record_errors: Vec<ProduceRecordError>,
        error_message: Option<String>,
    ) -> Self {
        let mut part = Self::partition_response_with_record_errors(
            topic,
            partition,
            error_code,
            base_offset,
            log_append_time_ms,
            log_start_offset,
            record_errors,
        );
        part.error_message = error_message;
        part
    }

    /// Java `ProduceResponse.PartitionResponse(Errors, long, long, long, List, String, LeaderIdAndEpoch)`.
    ///
    /// Sets `baseOffset` / `logAppendTime` / `logStartOffset` /
    /// `recordErrors` / `errorMessage` / CurrentLeader from the arguments.
    /// Java `lastOffset` stays [`Self::INVALID_OFFSET`] and is not a
    /// ProduceResponse field (the Java constructor takes `lastOffset`;
    /// this helper does not). `None` `errorMessage` is Java `null`.
    /// Duplicate `batchIndex` values are kept (`ArrayList`). Encode below
    /// v10 omits CurrentLeader; decode fills
    /// [`MetadataResponse::NO_LEADER_ID`] /
    /// [`RecordBatch::NO_PARTITION_LEADER_EPOCH`]. Encode still writes
    /// independently (`current_leader_id` below 0 omits the tag even on
    /// v10+). This crate speaks 3–13. This is not
    /// [`Self::partition_response`] /
    /// [`Self::partition_response_with_offsets`] /
    /// [`Self::partition_response_with_message`] /
    /// [`Self::partition_response_with_record_errors`] /
    /// [`Self::partition_response_with_record_errors_and_message`] /
    /// [`ProduceResponse::to_data`] / [`ProduceRequest::error_response`].
    #[must_use]
    #[expect(
        clippy::too_many_arguments,
        reason = "Java PartitionResponse CurrentLeader constructor plus topic and partition stored on this type"
    )]
    pub fn partition_response_with_current_leader(
        topic: impl Into<String>,
        partition: i32,
        error_code: i16,
        base_offset: i64,
        log_append_time_ms: i64,
        log_start_offset: i64,
        record_errors: Vec<ProduceRecordError>,
        error_message: Option<String>,
        current_leader_id: i32,
        current_leader_epoch: i32,
    ) -> Self {
        let mut part = Self::partition_response_with_record_errors_and_message(
            topic,
            partition,
            error_code,
            base_offset,
            log_append_time_ms,
            log_start_offset,
            record_errors,
            error_message,
        );
        part.current_leader_id = current_leader_id;
        part.current_leader_epoch = current_leader_epoch;
        part
    }
}

/// Java `ProduceRequest` version helpers (KIP-890 transaction V2).
pub struct ProduceRequest;

impl ProduceRequest {
    /// Java `ProduceRequest.LAST_STABLE_VERSION_BEFORE_TRANSACTION_V2`.
    pub const LAST_STABLE_VERSION_BEFORE_TRANSACTION_V2: i16 = 11;

    /// Java `ProduceRequest.isTransactionV2Requested`.
    #[must_use]
    pub const fn is_transaction_v2_requested(version: i16) -> bool {
        version > Self::LAST_STABLE_VERSION_BEFORE_TRANSACTION_V2
    }

    /// Java `ProduceRequest.builder`.
    ///
    /// Oldest allowed version is 3 (Java `ApiKeys.PRODUCE.oldestVersion()`
    /// on Kafka 4.0, matching this crate's spoken floor). Latest is
    /// [`Self::LAST_STABLE_VERSION_BEFORE_TRANSACTION_V2`] when
    /// `use_transaction_v1_version` is true, otherwise 13 (Java
    /// `ApiKeys.PRODUCE.latestVersion()` on the pinned current releases).
    /// The one-argument Java
    /// `builder(data)` is this helper with `false`. Acks, timeout, and
    /// Topics are the caller's values. Encode still writes independently
    /// of this Builder range. This crate speaks 3–13. This is not
    /// [`Self::is_transaction_v2_requested`] / [`Self::build`] /
    /// [`Self::validate_records`].
    #[must_use]
    pub const fn builder(use_transaction_v1_version: bool) -> (i16, i16) {
        if use_transaction_v1_version {
            (3, Self::LAST_STABLE_VERSION_BEFORE_TRANSACTION_V2)
        } else {
            (3, 13)
        }
    }

    /// Java `RequestUtils.hasTransactionalRecords`.
    ///
    /// True when the first batch of any partition is transactional. Later
    /// batches in the same partition are not inspected (Java `RequestUtils.flag`).
    #[must_use]
    pub fn has_transactional_records<I, B>(partitions: I) -> bool
    where
        I: IntoIterator<Item = B>,
        B: AsRef<[RecordBatch]>,
    {
        partitions.into_iter().any(|part| {
            part.as_ref()
                .first()
                .is_some_and(RecordBatch::is_transactional)
        })
    }

    /// Java `ProduceRequest.validateRecords`.
    ///
    /// Empty `batches` is `InvalidRecordException`. Magic other than
    /// [`RecordBatch::MAGIC_VALUE_V2`] is `InvalidRecordException`. `version` below
    /// 7 with ZSTD (Java `CompressionType.ZSTD` id `4`) is
    /// `UnsupportedCompressionTypeException`. More than one batch is
    /// `InvalidRecordException`. Encode still rejects zstd
    /// (`Compression::from_attributes`). This crate speaks 3–13. This is not
    /// [`Self::has_transactional_records`] / [`Self::partition_sizes`] /
    /// [`Self::error_response`] / [`Self::builder`] / `Builder.build`.
    pub fn validate_records(version: i16, batches: &[RecordBatch]) -> Result<()> {
        let mut iter = batches.iter();
        let Some(entry) = iter.next() else {
            return Err(Error::protocol(format!(
                "Produce requests with version {version} must have at least one record batch per partition"
            )));
        };
        if entry.magic() != RecordBatch::MAGIC_VALUE_V2 {
            return Err(Error::protocol(format!(
                "Produce requests with version {version} are only allowed to contain record batches with magic version 2"
            )));
        }
        // Java `CompressionType.ZSTD.id` (`4`). Not a spoken codec.
        if version < 7 && entry.attributes & 0x07 == 4 {
            return Err(Error::Unsupported(format!(
                "Produce requests with version {version} are not allowed to use ZStandard compression"
            )));
        }
        if iter.next().is_some() {
            return Err(Error::protocol(format!(
                "Produce requests with version {version} are only allowed to contain exactly one record batch per partition"
            )));
        }
        Ok(())
    }

    /// Java `ProduceRequest.Builder.build`.
    ///
    /// Calls [`Self::validate_records`] for each partition's records (crate
    /// partitions hold one [`RecordBatch`]). Empty Topics is success. This crate
    /// speaks 3–13. This is not [`Self::validate_records`] /
    /// [`Self::partition_sizes`] / [`Self::error_response`] /
    /// [`Self::has_transactional_records`] / [`Self::builder`].
    pub fn build(version: i16, topics: &[ProduceTopicData]) -> Result<()> {
        for topic in topics {
            for partition in &topic.partitions {
                Self::validate_records(version, std::slice::from_ref(&partition.records))?;
            }
        }
        Ok(())
    }

    /// Java `ProduceRequest.partitionSizes`.
    ///
    /// Each `(topic, partition)` maps to the encoded size of that
    /// partition's records (`RecordBatch::size_in_bytes`). A later
    /// partition with the same pair adds (Java `Map.compute` sums). Java
    /// `int` overflow wraps.
    pub fn partition_sizes(topics: &[ProduceTopicData]) -> Result<HashMap<(String, i32), i32>> {
        let mut scratch: HashMap<&str, HashMap<i32, i32>> = HashMap::new();
        for topic in topics {
            for partition in &topic.partitions {
                let size = partition.records.size_in_bytes()?;
                let parts = scratch.entry(topic.topic.as_str()).or_default();
                let _size = parts
                    .entry(partition.index)
                    .and_modify(|prev| *prev = prev.wrapping_add(size))
                    .or_insert(size);
            }
        }
        let mut sizes = HashMap::new();
        for (topic, parts) in scratch {
            for (index, size) in parts {
                let _prev = sizes.insert((topic.to_owned(), index), size);
            }
        }
        Ok(sizes)
    }

    /// Java `ProduceRequest.getErrorResponse`.
    ///
    /// `acks` `0` is `None` (Java returns null). Otherwise one
    /// [`ProducePartitionResponse::partition_response`] per unique `(topic,
    /// partition)` in `topics` (`partitionSizes` HashMap keys; a later duplicate
    /// pair is omitted). Contrast [`ProduceTopicData::error_result`], which keeps
    /// every request partition. Order is first-seen (Java `HashMap.forEach` order
    /// is unspecified). Convenience encode still writes `0`.
    #[must_use]
    pub fn error_response(
        acks: i16,
        topics: &[ProduceTopicData],
        error_code: i16,
    ) -> Option<Vec<ProducePartitionResponse>> {
        if acks == 0 {
            return None;
        }
        let mut order: Vec<(String, i32)> = Vec::new();
        let mut seen: HashMap<&str, HashSet<i32>> = HashMap::new();
        for topic in topics {
            if !seen.contains_key(topic.topic.as_str()) {
                let _ = seen.insert(topic.topic.as_str(), HashSet::new());
            }
            let Some(parts) = seen.get_mut(topic.topic.as_str()) else {
                continue;
            };
            for partition in &topic.partitions {
                if !parts.insert(partition.index) {
                    continue;
                }
                order.push((topic.topic.clone(), partition.index));
            }
        }
        Some(
            order
                .into_iter()
                .map(|(topic, partition)| {
                    ProducePartitionResponse::partition_response(topic, partition, error_code)
                })
                .collect(),
        )
    }

    /// Java `ProduceRequest.errorCounts(Throwable)`.
    ///
    /// Singleton map of `error_code` to the number of unique
    /// `(topic, partition)` keys in `partitionSizes` (a later duplicate
    /// pair is one key; Java `int` wrap). Empty Topics is
    /// `{error_code: 0}`, not an empty map. Distinct from
    /// [`Self::error_response`], which is `None` when `acks` is `0`; this
    /// count does not look at acks. Distinct from
    /// [`ProduceResponse::error_counts`], which counts partition error
    /// codes on a response.
    #[must_use]
    pub fn error_counts(topics: &[ProduceTopicData], error_code: i16) -> HashMap<i16, i32> {
        let mut seen: HashMap<&str, HashSet<i32>> = HashMap::new();
        let mut n = 0i32;
        for topic in topics {
            if !seen.contains_key(topic.topic.as_str()) {
                let _ = seen.insert(topic.topic.as_str(), HashSet::new());
            }
            let Some(parts) = seen.get_mut(topic.topic.as_str()) else {
                continue;
            };
            for partition in &topic.partitions {
                if parts.insert(partition.index) {
                    n = n.wrapping_add(1);
                }
            }
        }
        HashMap::from([(error_code, n)])
    }
}

/// Java `ProduceResponse` helpers.
pub struct ProduceResponse;

impl ProduceResponse {
    /// Java `ProduceResponse.shouldClientThrottle`.
    #[must_use]
    pub const fn should_client_throttle(version: i16) -> bool {
        version >= 6
    }

    /// Java `ProduceResponse.errorCounts`.
    ///
    /// Counts partition-level error codes (including `NONE`).
    #[must_use]
    pub fn error_counts(partitions: &[ProducePartitionResponse]) -> HashMap<i16, i32> {
        let mut counts = HashMap::new();
        for partition in partitions {
            let count = counts.entry(partition.error_code).or_insert(0);
            *count += 1;
        }
        counts
    }

    /// Java `ProduceResponse.toData` Responses grouping.
    ///
    /// Groups flat partition bodies by name. A later entry for the same
    /// topic appends (Java `find` then `partitionResponses().add`),
    /// including when another topic sits in between. Duplicate partitions
    /// for the same pair are kept (`ArrayList`). Topic order is first-seen.
    /// `errorMessage` and `recordErrors` on each body are cloned with the
    /// partition (Java copies them in `toData`). Java `lastOffset` is not
    /// a ProduceResponse field and is not stored. ThrottleTimeMs is crate
    /// encode ([`encode_produce_response_with_throttle`]; convenience
    /// encode still writes `0`). NodeEndpoints stay with crate encode
    /// (empty unless [`encode_produce_response_with_endpoints`]).
    #[must_use]
    pub fn to_data(
        partitions: &[ProducePartitionResponse],
    ) -> Vec<(String, Vec<ProducePartitionResponse>)> {
        let mut topics: Vec<(String, Vec<ProducePartitionResponse>)> =
            Vec::with_capacity(partitions.len());
        let mut slots: HashMap<String, usize> = HashMap::with_capacity(partitions.len());
        for partition in partitions {
            if let Some(&slot) = slots.get(partition.topic.as_str()) {
                if let Some((_, parts)) = topics.get_mut(slot) {
                    parts.push(partition.clone());
                }
                continue;
            }
            let slot = topics.len();
            let _previous = slots.insert(partition.topic.clone(), slot);
            topics.push((partition.topic.clone(), vec![partition.clone()]));
        }
        topics
    }
}

/// `true` when Produce `version` is flexible (v9+).
///
/// v3–v8 are classic. v9–v12 are compact arrays/strings/bytes plus tagged
/// fields (Apache JSON `flexibleVersions: "9+"`). v10+ adds partition
/// CurrentLeader tagged field 0 and top-level NodeEndpoints tagged field 0
/// (KIP-951). v11 is TRANSACTION_ABORTABLE
/// (same layout as v10). v12 is the same layout (KIP-890 Part 2
/// transaction V2: Produce also does AddPartitionsToTxn). Kafka 4.0
/// removed v0–v2. This crate speaks 3–13; v13 requires explicit identity-aware helpers.
fn produce_flexible(version: i16) -> Result<bool> {
    match version {
        3..=8 => Ok(false),
        9..=13 => Ok(true),
        other => Err(Error::protocol(format!(
            "Produce version {other} is not implemented"
        ))),
    }
}

fn decode_current_leader(value: &[u8]) -> Result<(i32, i32)> {
    let mut cur = value;
    let leader_id = buf::get_i32(&mut cur)?;
    let leader_epoch = buf::get_i32(&mut cur)?;
    buf::skip_tagged_fields(&mut cur)?;
    expect_end(&cur, "CurrentLeader")?;
    Ok((leader_id, leader_epoch))
}

fn encode_produce_partition_tags(
    buf: &mut BytesMut,
    version: i16,
    current_leader_id: i32,
    current_leader_epoch: i32,
) -> Result<()> {
    if version >= 10 && current_leader_id >= 0 {
        // Tag 0 payload is leader id, leader epoch, and empty nested tags.
        buf::put_unsigned_varint(buf, 1);
        buf::put_unsigned_varint(buf, 0);
        buf::put_unsigned_varint(buf, 9);
        buf.put_i32(current_leader_id);
        buf.put_i32(current_leader_epoch);
        buf::put_empty_tagged_fields(buf);
        Ok(())
    } else {
        buf::put_empty_tagged_fields(buf);
        Ok(())
    }
}

fn decode_produce_partition_tags<B: Buf>(buf: &mut B, version: i16) -> Result<(i32, i32)> {
    let mut current_leader_id = MetadataResponse::NO_LEADER_ID;
    let mut current_leader_epoch = RecordBatch::NO_PARTITION_LEADER_EPOCH;
    buf::visit_tagged_fields(buf, |tag, value| {
        if version >= 10 && tag == 0 {
            (current_leader_id, current_leader_epoch) = decode_current_leader(value)?;
        }
        Ok(())
    })?;
    Ok((current_leader_id, current_leader_epoch))
}

/// Encode Produce v3–v8 (classic) or v9–v12 (flexible).
pub fn encode_produce_request(
    buf: &mut BytesMut,
    version: i16,
    transactional_id: Option<&str>,
    acks: i16,
    timeout_ms: i32,
    topics: &[ProduceTopicData],
) -> Result<()> {
    encode_produce_request_fields(
        buf,
        version,
        transactional_id,
        acks,
        timeout_ms,
        topics,
        None,
    )
}

/// Encode Produce v13 using explicitly resolved nonzero topic IDs.
///
/// Names remain local public metadata; only UUIDs are transmitted. A missing,
/// zero or ambiguous identity fails before encoding. v3-v12 callers retain
/// [`encode_produce_request`].
pub fn encode_produce_request_with_topic_ids(
    buf: &mut BytesMut,
    transactional_id: Option<&str>,
    acks: i16,
    timeout_ms: i32,
    topics: &[ProduceTopicData],
    topic_ids: &[(String, [u8; 16])],
) -> Result<()> {
    encode_produce_request_fields(
        buf,
        13,
        transactional_id,
        acks,
        timeout_ms,
        topics,
        Some(topic_ids),
    )
}

fn produce_topic_id(topic: &str, identities: &[(String, [u8; 16])]) -> Result<[u8; 16]> {
    let mut found = identities.iter().filter(|(name, _)| name == topic);
    let id = found
        .next()
        .map(|(_, id)| *id)
        .ok_or_else(|| Error::Unsupported(format!("Produce v13 missing topic ID for {topic}")))?;
    if id == [0; 16]
        || found.next().is_some()
        || identities
            .iter()
            .any(|(name, other)| name != topic && *other == id)
    {
        return Err(Error::protocol(format!(
            "Produce v13 invalid or ambiguous topic ID for {topic}"
        )));
    }
    Ok(id)
}

fn encode_produce_request_fields(
    buf: &mut BytesMut,
    version: i16,
    transactional_id: Option<&str>,
    acks: i16,
    timeout_ms: i32,
    topics: &[ProduceTopicData],
    topic_ids: Option<&[(String, [u8; 16])]>,
) -> Result<()> {
    if version == 13 {
        let identities = topic_ids
            .ok_or_else(|| Error::Unsupported("Produce v13 requires explicit topic IDs".into()))?;
        for topic in topics {
            let _ = produce_topic_id(&topic.topic, identities)?;
        }
    }
    let flexible = produce_flexible(version)?;
    let body_start = buf.len();
    let plan = produce_request_plan(version, flexible, transactional_id, topics)?;
    let needed = body_start.saturating_add(plan.len);
    if buf.capacity() < needed {
        buf.reserve(needed - buf.len());
    }
    let mut staged = plan.staged.into_iter();
    if version >= 3 {
        buf::put_string(buf, flexible, transactional_id)?;
    }
    buf.put_i16(acks);
    buf.put_i32(timeout_ms);
    buf::put_array_len(buf, flexible, Some(topics.len()))?;
    for topic in topics {
        if version <= 12 {
            buf::put_string(buf, flexible, Some(&topic.topic))?;
        } else {
            let id = produce_topic_id(&topic.topic, topic_ids.unwrap_or(&[]))?;
            buf.extend_from_slice(&id);
        }
        buf::put_array_len(buf, flexible, Some(topic.partitions.len()))?;
        for part in &topic.partitions {
            buf.put_i32(part.index);
            let ready = staged.next().flatten();
            let batch_len = match ready.as_ref() {
                Some(ready) => ready.len(),
                None => produce_uncompressed_batch_len(&part.records)?,
            };
            let mark = buf.len();
            let written = write_produce_batch(buf, flexible, &part.records, batch_len, ready);
            if let Err(error) = written {
                buf.truncate(mark);
                return Err(error);
            }
        }
        if flexible {
            buf::put_empty_tagged_fields(buf);
        }
    }
    if flexible {
        buf::put_empty_tagged_fields(buf);
    }
    debug_assert_eq!(buf.len().saturating_sub(body_start), plan.len);
    Ok(())
}

struct ProduceRequestPlan {
    len: usize,
    /// Parallel to every partition when any batch is compressed. `None` means
    /// the batch is uncompressed and is encoded directly into the request.
    staged: Vec<Option<BytesMut>>,
}

fn produce_batch_header(batch: &RecordBatch) -> Result<records::BatchHeader> {
    Ok(records::BatchHeader {
        base_offset: batch.base_offset,
        partition_leader_epoch: batch.partition_leader_epoch,
        attributes: batch.attributes,
        base_timestamp: batch.base_timestamp,
        max_timestamp: batch.max_timestamp,
        producer_id: batch.producer_id,
        producer_epoch: batch.producer_epoch,
        base_sequence: batch.base_sequence,
        count: buf::i32_from_usize(batch.records.len())?,
    })
}

fn produce_uncompressed_batch_len(batch: &RecordBatch) -> Result<usize> {
    records::uncompressed_batch_len(
        &produce_batch_header(batch)?,
        batch.records.iter().map(records::EncodeRecord::from_record),
    )
}

fn produce_batch_is_compressed(batch: &RecordBatch) -> Result<bool> {
    Ok(!matches!(
        records::Compression::from_attributes(batch.attributes)?,
        records::Compression::None
    ))
}

fn produce_request_plan(
    version: i16,
    flexible: bool,
    transactional_id: Option<&str>,
    topics: &[ProduceTopicData],
) -> Result<ProduceRequestPlan> {
    let compressed = topics.iter().any(|topic| {
        topic
            .partitions
            .iter()
            .any(|part| produce_batch_is_compressed(&part.records).unwrap_or(true))
    });
    let mut staged = Vec::new();
    let mut total = if version >= 3 {
        metadata_string_len(flexible, transactional_id)?
    } else {
        0
    };
    total = add_produce_len(total, 6)?;
    total = add_produce_len(total, metadata_array_len(flexible, Some(topics.len()))?)?;
    for topic in topics {
        if version <= 12 {
            total = add_produce_len(total, metadata_string_len(flexible, Some(&topic.topic))?)?;
        } else {
            total = add_produce_len(total, 16)?;
        }
        total = add_produce_len(
            total,
            metadata_array_len(flexible, Some(topic.partitions.len()))?,
        )?;
        for part in &topic.partitions {
            total = plan_produce_partition(total, flexible, compressed, part, &mut staged)?;
        }
        if flexible {
            total = add_produce_len(total, buf::unsigned_varint_size(0))?;
        }
    }
    if flexible {
        total = add_produce_len(total, buf::unsigned_varint_size(0))?;
    }
    Ok(ProduceRequestPlan { len: total, staged })
}

fn write_produce_batch(
    buf: &mut BytesMut,
    flexible: bool,
    batch: &RecordBatch,
    batch_len: usize,
    ready: Option<BytesMut>,
) -> Result<()> {
    if flexible {
        let compact = buf::u32_from_usize(batch_len)?
            .checked_add(1)
            .ok_or_else(|| Error::protocol("compact bytes overflow"))?;
        buf::put_unsigned_varint(buf, compact);
    } else {
        buf.put_i32(buf::i32_from_usize(batch_len)?);
    }
    write_produce_batch_bytes(buf, batch, batch_len, ready)?;
    if flexible {
        buf::put_empty_tagged_fields(buf);
    }
    Ok(())
}

fn write_produce_batch_bytes(
    buf: &mut BytesMut,
    batch: &RecordBatch,
    batch_len: usize,
    ready: Option<BytesMut>,
) -> Result<()> {
    let start = buf.len();
    if let Some(ready) = ready {
        buf.extend_from_slice(&ready);
    } else {
        records::encode_record_batch(buf, batch)?;
    }
    if buf.len().saturating_sub(start) != batch_len {
        return Err(Error::protocol("produce batch length mismatch"));
    }
    Ok(())
}

/// Decode Produce: `(transactional_id, acks, timeout_ms, topics)`.
pub fn decode_produce_request<B: Buf>(
    buf: &mut B,
    version: i16,
) -> Result<(Option<String>, i16, i32, Vec<ProduceTopicData>)> {
    if version == 13 {
        return Err(Error::Unsupported(
            "Produce v13 requires the identity-aware decoder".into(),
        ));
    }
    let (transactional_id, acks, timeout_ms, topics, _) =
        decode_produce_request_fields(buf, version)?;
    Ok((transactional_id, acks, timeout_ms, topics))
}

/// Decoded Produce request: transactional ID, acks, timeout, topics, and raw IDs.
/// Identity-aware decoding returns one ID per topic; name-based versions return
/// an empty ID vector.
pub type DecodedProduceRequestWithTopicIds = (
    Option<String>,
    i16,
    i32,
    Vec<ProduceTopicData>,
    Vec<[u8; 16]>,
);

/// Decode Produce v13, returning one raw UUID per topic in the same order.
///
/// Topic names in the returned structs are empty because v13 omits names.
/// Resolve IDs from a request snapshot, never mutable latest metadata. Zero
/// IDs remain visible as invalid runtime identities; no name is fabricated.
pub fn decode_produce_request_with_topic_ids<B: Buf>(
    buf: &mut B,
) -> Result<DecodedProduceRequestWithTopicIds> {
    decode_produce_request_fields(buf, 13)
}

fn decode_produce_request_fields<B: Buf>(
    buf: &mut B,
    version: i16,
) -> Result<DecodedProduceRequestWithTopicIds> {
    let flexible = produce_flexible(version)?;
    let transactional_id = if version >= 3 {
        buf::get_string(buf, flexible)?
    } else {
        None
    };
    let acks = buf::get_i16(buf)?;
    let timeout_ms = buf::get_i32(buf)?;
    let topic_count = buf::get_array_len(buf, flexible)?.unwrap_or(0);
    let mut topics = Vec::with_capacity(topic_count);
    let mut identities = Vec::new();
    for _ in 0..topic_count {
        let topic = if version <= 12 {
            buf::get_string(buf, flexible)?.unwrap_or_default()
        } else {
            identities.push(buf::get_uuid(buf)?);
            String::new()
        };
        let part_count = buf::get_array_len(buf, flexible)?.unwrap_or(0);
        let mut partitions = Vec::with_capacity(part_count);
        for _ in 0..part_count {
            let index = buf::get_i32(buf)?;
            let rec_bytes = buf::get_bytes(buf, flexible)?.unwrap_or_default();
            let mut rec_buf = &rec_bytes[..];
            let records = if rec_buf.is_empty() {
                RecordBatch::from_records(vec![])
            } else {
                records::decode_record_batch(&mut rec_buf)?
            };
            if flexible {
                buf::skip_tagged_fields(buf)?;
            }
            partitions.push(ProducePartitionData { index, records });
        }
        if flexible {
            buf::skip_tagged_fields(buf)?;
        }
        topics.push(ProduceTopicData { topic, partitions });
    }
    if flexible {
        buf::skip_tagged_fields(buf)?;
    }
    Ok((transactional_id, acks, timeout_ms, topics, identities))
}

/// Produce v8+ `RecordErrors` (`BatchIndexAndErrorMessage`). Flexible
/// versions write empty tagged fields on each nested struct.
fn encode_produce_record_errors(
    buf: &mut BytesMut,
    flexible: bool,
    errors: &[ProduceRecordError],
) -> Result<()> {
    buf::put_array_len(buf, flexible, Some(errors.len()))?;
    for err in errors {
        buf.put_i32(err.batch_index);
        buf::put_string(buf, flexible, err.message.as_deref())?;
        if flexible {
            buf::put_empty_tagged_fields(buf);
        }
    }
    Ok(())
}

fn decode_produce_record_errors<B: Buf>(
    buf: &mut B,
    flexible: bool,
) -> Result<Vec<ProduceRecordError>> {
    let n = buf::get_array_len(buf, flexible)?.unwrap_or(0);
    let mut errors = Vec::with_capacity(n);
    for _ in 0..n {
        let batch_index = buf::get_i32(buf)?;
        let message = buf::get_string(buf, flexible)?;
        if flexible {
            buf::skip_tagged_fields(buf)?;
        }
        errors.push(ProduceRecordError {
            batch_index,
            message,
        });
    }
    Ok(errors)
}

/// Encode Produce: one response per partition (mock broker).
///
/// ThrottleTimeMs is the JSON default (`0`) on v1+ (JSON `1+`).
pub fn encode_produce_response(
    buf: &mut BytesMut,
    version: i16,
    parts: &[ProducePartitionResponse],
) -> crate::error::Result<()> {
    encode_produce_response_with_endpoints(buf, version, parts, &[])
}

/// Encode Produce v3–v12 with ThrottleTimeMs.
///
/// ThrottleTimeMs is JSON `1+`: written after Responses on every spoken version
/// (this name-based helper supports 3–12). v3–v8 are classic. v9–v12 are
/// flexible. v13 requires explicit topic IDs. Convenience encode still writes
/// `0`. There is no top-level ErrorCode. NodeEndpoints stay empty (use
/// [`encode_produce_response_with_endpoints`]).
pub fn encode_produce_response_with_throttle(
    buf: &mut BytesMut,
    version: i16,
    parts: &[ProducePartitionResponse],
    throttle_time_ms: i32,
) -> crate::error::Result<()> {
    encode_produce_response_fields(buf, version, parts, &[], throttle_time_ms)
}

/// Encode Produce plus top-level NodeEndpoints (v10+ tagged field 0).
///
/// ThrottleTimeMs is the JSON default (`0`).
pub fn encode_produce_response_with_endpoints(
    buf: &mut BytesMut,
    version: i16,
    parts: &[ProducePartitionResponse],
    endpoints: &[NodeEndpoint],
) -> crate::error::Result<()> {
    encode_produce_response_fields(buf, version, parts, endpoints, 0)
}

fn encode_produce_response_fields(
    buf: &mut BytesMut,
    version: i16,
    parts: &[ProducePartitionResponse],
    endpoints: &[NodeEndpoint],
    throttle_time_ms: i32,
) -> crate::error::Result<()> {
    encode_produce_response_id_fields(buf, version, parts, endpoints, throttle_time_ms, None)
}

/// Encode Produce v13 responses with explicit nonzero topic IDs.
/// Existing response structs retain local names and their public layouts.
pub fn encode_produce_response_with_topic_ids(
    buf: &mut BytesMut,
    parts: &[ProducePartitionResponse],
    endpoints: &[NodeEndpoint],
    throttle_time_ms: i32,
    topic_ids: &[(String, [u8; 16])],
) -> Result<()> {
    encode_produce_response_id_fields(buf, 13, parts, endpoints, throttle_time_ms, Some(topic_ids))
}

fn produce_response_groups(
    parts: &[ProducePartitionResponse],
) -> (Vec<&str>, HashMap<&str, Vec<usize>>) {
    let mut order = Vec::new();
    let mut slots: HashMap<&str, Vec<usize>> = HashMap::new();
    for (index, part) in parts.iter().enumerate() {
        if let Some(group) = slots.get_mut(part.topic.as_str()) {
            group.push(index);
            continue;
        }
        let _ = slots.insert(part.topic.as_str(), vec![index]);
        order.push(part.topic.as_str());
    }
    (order, slots)
}

fn encode_produce_response_id_fields(
    buf: &mut BytesMut,
    version: i16,
    parts: &[ProducePartitionResponse],
    endpoints: &[NodeEndpoint],
    throttle_time_ms: i32,
    topic_ids: Option<&[(String, [u8; 16])]>,
) -> Result<()> {
    // Group by topic, preserving first-seen order. The name stays borrowed
    // from the partition list. v13 checks each name once before any byte
    // is written.
    let (order, slots) = produce_response_groups(parts);
    let mut checked_ids: HashMap<&str, [u8; 16]> = HashMap::new();
    if version == 13 {
        let identities = topic_ids
            .ok_or_else(|| Error::Unsupported("Produce v13 requires explicit topic IDs".into()))?;
        for topic in &order {
            let id = produce_topic_id(topic, identities)?;
            let _ = checked_ids.insert(topic, id);
        }
    }
    let flexible = produce_flexible(version)?;
    buf::put_array_len(buf, flexible, Some(order.len()))?;
    for topic in &order {
        if version <= 12 {
            buf::put_string(buf, flexible, Some(topic))?;
        } else if let Some(id) = checked_ids.get(topic) {
            buf.extend_from_slice(id);
        } else {
            let id = produce_topic_id(topic, topic_ids.unwrap_or(&[]))?;
            buf.extend_from_slice(&id);
        }
        let grouped = slots.get(topic).map(Vec::as_slice).unwrap_or(&[]);
        buf::put_array_len(buf, flexible, Some(grouped.len()))?;
        for index in grouped {
            let Some(part) = parts.get(*index) else {
                continue;
            };
            write_produce_response_partition(buf, version, flexible, part)?;
        }
        if flexible {
            buf::put_empty_tagged_fields(buf);
        }
    }
    if version >= 1 {
        buf.put_i32(throttle_time_ms);
    }
    if flexible {
        encode_top_level_node_endpoints(buf, version >= 10, endpoints)?;
    }
    Ok(())
}

fn plan_produce_partition(
    mut total: usize,
    flexible: bool,
    compressed: bool,
    part: &ProducePartitionData,
    staged: &mut Vec<Option<BytesMut>>,
) -> Result<usize> {
    total = add_produce_len(total, 4)?;
    let (batch_len, encoded) = if produce_batch_is_compressed(&part.records)? {
        let mut encoded = BytesMut::new();
        records::encode_record_batch(&mut encoded, &part.records)?;
        let batch_len = encoded.len();
        (batch_len, Some(encoded))
    } else {
        (produce_uncompressed_batch_len(&part.records)?, None)
    };
    if compressed {
        staged.push(encoded);
    }
    let prefix = if flexible {
        let compact = buf::u32_from_usize(batch_len)?
            .checked_add(1)
            .ok_or_else(|| Error::protocol("compact bytes overflow"))?;
        buf::unsigned_varint_size(compact)
    } else {
        let _len = buf::i32_from_usize(batch_len)?;
        4
    };
    total = add_produce_len(total, prefix)?;
    total = add_produce_len(total, batch_len)?;
    if flexible {
        total = add_produce_len(total, buf::unsigned_varint_size(0))?;
    }
    Ok(total)
}

fn write_produce_response_partition(
    buf: &mut BytesMut,
    version: i16,
    flexible: bool,
    part: &ProducePartitionResponse,
) -> Result<()> {
    buf.put_i32(part.partition);
    buf.put_i16(part.error_code);
    buf.put_i64(part.base_offset);
    if version >= 2 {
        buf.put_i64(part.log_append_time_ms);
    }
    if version >= 5 {
        buf.put_i64(part.log_start_offset);
    }
    if version >= 8 {
        encode_produce_record_errors(buf, flexible, &part.record_errors)?;
        buf::put_string(buf, flexible, part.error_message.as_deref())?;
    }
    if flexible {
        encode_produce_partition_tags(
            buf,
            version,
            part.current_leader_id,
            part.current_leader_epoch,
        )?;
    }
    Ok(())
}

fn add_produce_len(total: usize, next: usize) -> Result<usize> {
    total
        .checked_add(next)
        .ok_or_else(|| Error::protocol("produce response size overflow"))
}

/// Decode Produce into per-partition results, v10+ NodeEndpoints, and
/// ThrottleTimeMs.
///
/// Returns `(partitions, node_endpoints, throttle_time_ms)`.
/// ThrottleTimeMs is JSON `1+`; the name-based helper supports 3–12 so the field is
/// always on the wire. Versions below 2 fill [`RecordBatch::NO_TIMESTAMP`].
/// Versions below 5 fill [`ProducePartitionResponse::INVALID_OFFSET`] for
/// log start.
pub fn decode_produce_response<B: Buf>(
    buf: &mut B,
    version: i16,
) -> Result<(Vec<ProducePartitionResponse>, Vec<NodeEndpoint>, i32)> {
    if version == 13 {
        return Err(Error::Unsupported(
            "Produce v13 requires the identity-aware decoder".into(),
        ));
    }
    let (parts, endpoints, throttle, _) = decode_produce_response_fields(buf, version)?;
    Ok((parts, endpoints, throttle))
}

/// Decoded Produce response: partitions, endpoints, throttle, and raw IDs.
/// Identity-aware decoding returns one ID per partition result; name-based
/// versions return an empty ID vector.
pub type DecodedProduceResponseWithTopicIds = (
    Vec<ProducePartitionResponse>,
    Vec<NodeEndpoint>,
    i32,
    Vec<[u8; 16]>,
);

/// Decode Produce v13 results and one raw UUID per partition result.
/// Topic names are absent on the wire; callers must resolve each UUID through
/// the snapshot retained with the corresponding request before acknowledging.
pub fn decode_produce_response_with_topic_ids<B: Buf>(
    buf: &mut B,
) -> Result<DecodedProduceResponseWithTopicIds> {
    decode_produce_response_fields(buf, 13)
}

fn decode_produce_response_fields<B: Buf>(
    buf: &mut B,
    version: i16,
) -> Result<DecodedProduceResponseWithTopicIds> {
    let flexible = produce_flexible(version)?;
    let topic_count = buf::get_array_len(buf, flexible)?.unwrap_or(0);
    let mut out = Vec::new();
    let mut identities = Vec::new();
    for _ in 0..topic_count {
        let mut topic_id = [0; 16];
        let mut topic = if version <= 12 {
            buf::get_string(buf, flexible)?.unwrap_or_default()
        } else {
            topic_id = buf::get_uuid(buf)?;
            String::new()
        };
        let part_count = buf::get_array_len(buf, flexible)?.unwrap_or(0);
        reserve_additional(&mut out, part_count)?;
        if version >= 13 {
            reserve_additional(&mut identities, part_count)?;
        }
        for index in 0..part_count {
            let partition = buf::get_i32(buf)?;
            let error_code = buf::get_i16(buf)?;
            let base_offset = buf::get_i64(buf)?;
            let log_append_time_ms = if version >= 2 {
                buf::get_i64(buf)?
            } else {
                RecordBatch::NO_TIMESTAMP
            };
            let log_start_offset = if version >= 5 {
                buf::get_i64(buf)?
            } else {
                ProducePartitionResponse::INVALID_OFFSET
            };
            let (record_errors, error_message) = if version >= 8 {
                (
                    decode_produce_record_errors(buf, flexible)?,
                    buf::get_string(buf, flexible)?,
                )
            } else {
                (Vec::new(), None)
            };
            let (current_leader_id, current_leader_epoch) = if flexible {
                decode_produce_partition_tags(buf, version)?
            } else {
                (
                    MetadataResponse::NO_LEADER_ID,
                    RecordBatch::NO_PARTITION_LEADER_EPOCH,
                )
            };
            if version >= 13 {
                identities.push(topic_id);
            }
            let name = if index.saturating_add(1) == part_count {
                std::mem::take(&mut topic)
            } else {
                topic.clone()
            };
            out.push(ProducePartitionResponse {
                topic: name,
                partition,
                error_code,
                base_offset,
                log_append_time_ms,
                log_start_offset,
                current_leader_id,
                current_leader_epoch,
                record_errors,
                error_message,
            });
        }
        if flexible {
            buf::skip_tagged_fields(buf)?;
        }
    }
    let throttle_time_ms = if version >= 1 { buf::get_i32(buf)? } else { 0 };
    let endpoints = if flexible {
        decode_top_level_node_endpoints(buf, version >= 10)?
    } else {
        Vec::new()
    };
    Ok((out, endpoints, throttle_time_ms, identities))
}

/// One Produce partition result whose topic bytes still point at the response.
///
/// The ack path matches these bytes to the request instead of allocating a
/// topic `String` per partition.
pub(crate) struct ProduceAck {
    /// Topic name bytes. Empty for Produce v13, which carries [`Self::topic_id`].
    pub topic: Bytes,
    /// Produce v13 topic id. Zeros on name-based versions.
    pub topic_id: [u8; 16],
    /// Partition index.
    pub partition: i32,
    /// Kafka error code (`0` is success).
    pub error_code: i16,
    /// First offset assigned to the batch.
    pub base_offset: i64,
    /// Log append time, or [`RecordBatch::NO_TIMESTAMP`] below v2.
    pub log_append_time_ms: i64,
    /// Produce v10+ CurrentLeader id, or [`MetadataResponse::NO_LEADER_ID`].
    pub current_leader_id: i32,
    /// Produce v10+ CurrentLeader epoch, or [`RecordBatch::NO_PARTITION_LEADER_EPOCH`].
    pub current_leader_epoch: i32,
}

fn take_produce_topic_bytes(buf: &mut Bytes, flexible: bool) -> Result<Bytes> {
    if flexible {
        let n = buf::get_unsigned_varint(buf)?;
        if n == 0 {
            return Ok(Bytes::new());
        }
        let len = buf::usize_from_u32(n - 1)?;
        buf::need(buf, len)?;
        return Ok(buf.split_to(len));
    }
    buf::need(buf, 2)?;
    let len = buf.get_i16();
    if len < 0 {
        return Ok(Bytes::new());
    }
    let len = buf::usize_from_i16(len)?;
    buf::need(buf, len)?;
    Ok(buf.split_to(len))
}

/// Decode Produce v3–v13 partition results without copying topic names.
///
/// Name-based versions keep each topic as a slice of `buf`. v13 leaves
/// [`ProduceAck::topic`] empty and fills [`ProduceAck::topic_id`]. Record
/// errors and error messages are skipped after they are validated. The
/// numeric fields match [`decode_produce_response`].
///
/// `acks` is cleared first. A caller that passes the previous response's
/// list keeps that allocation when the next response fits.
pub(crate) fn decode_produce_acks_into(
    buf: &mut Bytes,
    version: i16,
    acks: &mut Vec<ProduceAck>,
) -> Result<(Vec<NodeEndpoint>, i32)> {
    acks.clear();
    let flexible = produce_flexible(version)?;
    let topic_count = buf::get_array_len(buf, flexible)?.unwrap_or(0);
    for _ in 0..topic_count {
        let mut topic_id = [0; 16];
        let mut topic = if version <= 12 {
            take_produce_topic_bytes(buf, flexible)?
        } else {
            topic_id = buf::get_uuid(buf)?;
            Bytes::new()
        };
        let part_count = buf::get_array_len(buf, flexible)?.unwrap_or(0);
        reserve_additional(acks, part_count)?;
        {
            let mut pull = ProduceAckPull {
                buf,
                version,
                flexible,
                topic: &mut topic,
                topic_id,
                part_count,
                acks,
            };
            pull_produce_acks(&mut pull, 0, part_count)?;
        }
        if flexible {
            buf::skip_tagged_fields(buf)?;
        }
    }
    let throttle_time_ms = if version >= 1 { buf::get_i32(buf)? } else { 0 };
    let endpoints = if flexible {
        decode_top_level_node_endpoints(buf, version >= 10)?
    } else {
        Vec::new()
    };
    Ok((endpoints, throttle_time_ms))
}

struct ProduceAckPull<'a> {
    buf: &'a mut Bytes,
    version: i16,
    flexible: bool,
    topic: &'a mut Bytes,
    topic_id: [u8; 16],
    part_count: usize,
    acks: &'a mut Vec<ProduceAck>,
}

fn pull_produce_acks(pull: &mut ProduceAckPull<'_>, start: usize, end: usize) -> Result<()> {
    for index in start..end {
        let partition = buf::get_i32(pull.buf)?;
        let error_code = buf::get_i16(pull.buf)?;
        let base_offset = buf::get_i64(pull.buf)?;
        let log_append_time_ms = if pull.version >= 2 {
            buf::get_i64(pull.buf)?
        } else {
            RecordBatch::NO_TIMESTAMP
        };
        if pull.version >= 5 {
            let _log_start_offset = buf::get_i64(pull.buf)?;
        }
        if pull.version >= 8 {
            let _record_errors = decode_produce_record_errors(pull.buf, pull.flexible)?;
            let _error_message = buf::get_string(pull.buf, pull.flexible)?;
        }
        let (current_leader_id, current_leader_epoch) = if pull.flexible {
            decode_produce_partition_tags(pull.buf, pull.version)?
        } else {
            (
                MetadataResponse::NO_LEADER_ID,
                RecordBatch::NO_PARTITION_LEADER_EPOCH,
            )
        };
        let name = if index.saturating_add(1) == pull.part_count {
            std::mem::take(pull.topic)
        } else {
            pull.topic.clone()
        };
        pull.acks.push(ProduceAck {
            topic: name,
            topic_id: pull.topic_id,
            partition,
            error_code,
            base_offset,
            log_append_time_ms,
            current_leader_id,
            current_leader_epoch,
        });
    }
    Ok(())
}

#[cfg(test)]
mod tests;
