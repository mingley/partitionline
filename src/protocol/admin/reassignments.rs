//! Replica move codecs: AlterPartitionReassignments and ListPartitionReassignments.

use std::collections::HashMap;

use bytes::{Buf, BufMut, BytesMut};

use crate::error::Result;
use crate::protocol::buf;

/// One partition in AlterPartitionReassignments v0 (flexible).
///
/// [`Self::error_result`] is Java `AlterPartitionReassignmentsRequest.getErrorResponse`
/// one partition (`PartitionIndex` / `ErrorCode`; `ErrorMessage` stays
/// the JSON default, null).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReassignablePartition {
    /// Partition index.
    pub partition_index: i32,
    /// Replica broker ids, or `None` to cancel the reassignment.
    pub replicas: Option<Vec<i32>>,
}

impl ReassignablePartition {
    /// Partition `partition_index` with optional target replicas (`None`
    /// cancels).
    #[must_use]
    pub fn new(partition_index: i32, replicas: Option<Vec<i32>>) -> Self {
        Self {
            partition_index,
            replicas,
        }
    }

    /// Partition index.
    #[must_use]
    pub fn partition_index(&self) -> i32 {
        self.partition_index
    }

    /// Target replicas, or `None` to cancel.
    #[must_use]
    pub fn replicas(&self) -> Option<&[i32]> {
        self.replicas.as_deref()
    }

    /// Java `AlterPartitionReassignmentsRequest.getErrorResponse` one
    /// partition.
    ///
    /// Sets `PartitionIndex` and `ErrorCode`. `ErrorMessage` is the JSON
    /// default (null); official Java also sets the English `Errors.message`
    /// string.
    #[must_use]
    pub fn error_result(&self, error_code: i16) -> ReassignmentPartitionResult {
        ReassignmentPartitionResult::error(self.partition_index, error_code)
    }
}

/// One topic in AlterPartitionReassignments v0.
///
/// [`Self::error_result`] is Java `AlterPartitionReassignmentsRequest.getErrorResponse`
/// one topic.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReassignableTopic {
    /// Topic, resource, group, or feature name.
    pub name: String,
    /// Partitions in this topic.
    pub partitions: Vec<ReassignablePartition>,
}

impl ReassignableTopic {
    /// Topic `name` plus partitions.
    #[must_use]
    pub fn new(name: impl Into<String>, partitions: Vec<ReassignablePartition>) -> Self {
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

    /// Partitions in this topic.
    #[must_use]
    pub fn partitions(&self) -> &[ReassignablePartition] {
        &self.partitions
    }

    /// Java `AlterPartitionReassignmentsRequest.getErrorResponse` one topic.
    ///
    /// Each partition is [`ReassignablePartition::error_result`].
    #[must_use]
    pub fn error_result(&self, error_code: i16) -> ReassignmentTopicResult {
        ReassignmentTopicResult::new(
            self.name.clone(),
            self.partitions
                .iter()
                .map(|p| p.error_result(error_code))
                .collect(),
        )
    }
}

/// Per-partition result of AlterPartitionReassignments.
///
/// [`Self::error`] is Java `AlterPartitionReassignmentsRequest.getErrorResponse`
/// partition body (`ErrorMessage` stays the JSON default, null).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReassignmentPartitionResult {
    /// Partition index.
    pub partition_index: i32,
    /// Kafka error code (`0` is success).
    pub error_code: i16,
    /// Broker error message, when present.
    pub error_message: Option<String>,
}

impl ReassignmentPartitionResult {
    /// Java `AlterPartitionReassignmentsRequest.getErrorResponse` partition
    /// body.
    ///
    /// Sets `PartitionIndex` and `ErrorCode`. `ErrorMessage` is the JSON
    /// default (null); official Java also sets the English `Errors.message`
    /// string.
    #[must_use]
    pub fn error(partition_index: i32, error_code: i16) -> Self {
        Self {
            partition_index,
            error_code,
            error_message: None,
        }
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
}

/// Per-topic result of AlterPartitionReassignments.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReassignmentTopicResult {
    /// Topic, resource, group, or feature name.
    pub name: String,
    /// Partitions in this topic.
    pub partitions: Vec<ReassignmentPartitionResult>,
}

impl ReassignmentTopicResult {
    /// Topic `name` plus partition results.
    #[must_use]
    pub fn new(name: impl Into<String>, partitions: Vec<ReassignmentPartitionResult>) -> Self {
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

    /// Partition results.
    #[must_use]
    pub fn partitions(&self) -> &[ReassignmentPartitionResult] {
        &self.partitions
    }
}

/// AlterPartitionReassignments v0 response (top-level error after throttle).
///
/// [`Self::error`] is Java `AlterPartitionReassignmentsRequest.getErrorResponse`
/// (`ErrorMessage` stays the JSON default, null). ThrottleTimeMs is JSON
/// `0+` ([`Self::throttle_time_ms`]; [`Self::new`] / [`Self::error`] fill
/// `0`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AlterPartitionReassignmentsResponse {
    /// AlterPartitionReassignments `ThrottleTimeMs` (JSON `0+`). First
    /// field. JSON default is `0`.
    pub throttle_time_ms: i32,
    /// Kafka error code (`0` is success).
    pub error_code: i16,
    /// Broker error message, when present.
    pub error_message: Option<String>,
    /// Per-item results.
    pub results: Vec<ReassignmentTopicResult>,
}

impl AlterPartitionReassignmentsResponse {
    /// Construct [`Self`].
    #[must_use]
    pub fn new(
        error_code: i16,
        error_message: Option<String>,
        results: Vec<ReassignmentTopicResult>,
    ) -> Self {
        Self {
            throttle_time_ms: 0,
            error_code,
            error_message,
            results,
        }
    }

    /// Java `AlterPartitionReassignmentsRequest.getErrorResponse`.
    ///
    /// Copies each request topic through [`ReassignableTopic::error_result`].
    /// Top-level and per-partition `ErrorMessage` stay the JSON default
    /// (null); official Java also sets the English `Errors.message`
    /// string. Throttle is the JSON default (`0`) from [`Self::new`];
    /// official Java also sets `throttleTimeMs` from the argument.
    /// [`encode_alter_partition_reassignments_response`] writes
    /// `resp.throttle_time_ms`.
    #[must_use]
    pub fn error(error_code: i16, topics: &[ReassignableTopic]) -> Self {
        Self::new(
            error_code,
            None,
            topics.iter().map(|t| t.error_result(error_code)).collect(),
        )
    }

    /// AlterPartitionReassignments `ThrottleTimeMs` (JSON `0+`).
    #[must_use]
    pub fn throttle_time_ms(&self) -> i32 {
        self.throttle_time_ms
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

    /// Per-topic results.
    #[must_use]
    pub fn results(&self) -> &[ReassignmentTopicResult] {
        &self.results
    }

    /// Java `AlterPartitionReassignmentsResponse.shouldClientThrottle`.
    #[must_use]
    pub const fn should_client_throttle(_version: i16) -> bool {
        true
    }

    /// Java `AlterPartitionReassignmentsResponse.errorCounts`.
    ///
    /// Counts the top-level `errorCode` (including `NONE`) plus each
    /// partition-level code (including `NONE`).
    #[must_use]
    pub fn error_counts(&self) -> HashMap<i16, i32> {
        let mut counts = HashMap::new();
        let count = counts.entry(self.error_code).or_insert(0);
        *count += 1;
        for topic in &self.results {
            for partition in &topic.partitions {
                let count = counts.entry(partition.error_code).or_insert(0);
                *count += 1;
            }
        }
        counts
    }
}

fn put_compact_nullable_i32_array(
    buf: &mut BytesMut,
    items: Option<&[i32]>,
) -> crate::error::Result<()> {
    match items {
        None => buf::put_array_len(buf, true, None)?,
        Some(items) => {
            buf::put_array_len(buf, true, Some(items.len()))?;
            for v in items {
                buf.put_i32(*v);
            }
        }
    }
    Ok(())
}

fn get_compact_nullable_i32_array<B: Buf>(buf: &mut B) -> Result<Option<Vec<i32>>> {
    let Some(n) = buf::get_array_len(buf, true)? else {
        return Ok(None);
    };
    let mut out = Vec::with_capacity(n);
    for _ in 0..n {
        out.push(buf::get_i32(buf)?);
    }
    Ok(Some(out))
}

/// Maximum partitions or topics in a reassignment request or response.
pub const MAX_REASSIGNMENT_PARTITIONS: usize = 10_000;

/// Maximum total replica IDs in a reassignment request.
pub const MAX_REASSIGNMENT_REPLICAS: usize = 100_000;

const MAX_REASSIGNMENT_BODY_BYTES: usize = 16 * 1024 * 1024;

/// Complete AlterPartitionReassignments v0–v1 request.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AlterPartitionReassignmentsRequestData {
    /// Broker-side request timeout in milliseconds.
    pub timeout_ms: i32,
    /// Whether target replica lists may change a partition's replication factor.
    /// Version0 can represent only `true`.
    pub allow_replication_factor_change: bool,
    /// Topic and partition assignments; null replica lists cancel a move.
    pub topics: Vec<ReassignableTopic>,
}

impl Default for AlterPartitionReassignmentsRequestData {
    fn default() -> Self {
        Self {
            timeout_ms: 60_000,
            allow_replication_factor_change: true,
            topics: Vec::new(),
        }
    }
}

/// Complete response, including the policy field added in version1.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AlterPartitionReassignmentsResponseData {
    /// Throttle, top-level error and per-partition result tree.
    pub response: AlterPartitionReassignmentsResponse,
    /// Policy reported by the broker; version0 has the default `true`.
    pub allow_replication_factor_change: bool,
}

fn reassignment_version(version: i16) -> Result<()> {
    if !(0..=1).contains(&version) {
        return Err(crate::Error::Unsupported(format!(
            "AlterPartitionReassignments version {version}"
        )));
    }
    Ok(())
}

fn validate_reassignment_topics(topics: &[ReassignableTopic]) -> Result<()> {
    if topics.len() > MAX_REASSIGNMENT_PARTITIONS {
        return Err(crate::Error::protocol("too many reassignment topics"));
    }
    let mut partitions = 0usize;
    let mut replicas = 0usize;
    for topic in topics {
        if topic.name.len() > 249 {
            return Err(crate::Error::protocol(
                "reassignment topic name exceeds 249 bytes",
            ));
        }
        let parts = &topic.partitions;
        partitions = partitions.saturating_add(parts.len());
        if partitions > MAX_REASSIGNMENT_PARTITIONS {
            return Err(crate::Error::protocol("too many reassignment partitions"));
        }
        for partition in parts {
            replicas =
                replicas.saturating_add(partition.replicas.as_deref().map_or(0, <[i32]>::len));
            if replicas > MAX_REASSIGNMENT_REPLICAS {
                return Err(crate::Error::protocol("too many reassignment replica IDs"));
            }
        }
    }
    Ok(())
}

pub(crate) fn encode_alter_partition_reassignments_request_fields(
    buf: &mut BytesMut,
    version: i16,
    timeout_ms: i32,
    allow: bool,
    topics: &[ReassignableTopic],
) -> Result<()> {
    reassignment_version(version)?;
    if version == 0 && !allow {
        return Err(crate::Error::Unsupported(
            "AllowReplicationFactorChange=false requires AlterPartitionReassignments v1".into(),
        ));
    }
    validate_reassignment_topics(topics)?;
    buf.put_i32(timeout_ms);
    if version >= 1 {
        buf.put_u8(u8::from(allow));
    }
    buf::put_array_len(buf, true, Some(topics.len()))?;
    for topic in topics {
        buf::put_compact_string(buf, Some(&topic.name))?;
        let parts = &topic.partitions;
        buf::put_array_len(buf, true, Some(parts.len()))?;
        for partition in parts {
            buf.put_i32(partition.partition_index);
            put_compact_nullable_i32_array(buf, partition.replicas.as_deref())?;
            buf::put_empty_tagged_fields(buf);
        }
        buf::put_empty_tagged_fields(buf);
    }
    buf::put_empty_tagged_fields(buf);
    Ok(())
}

/// Encode all fields for v0 or v1; reject an unrepresentable policy before output.
pub fn encode_alter_partition_reassignments_request_data(
    buf: &mut BytesMut,
    version: i16,
    request: &AlterPartitionReassignmentsRequestData,
) -> Result<()> {
    encode_alter_partition_reassignments_request_fields(
        buf,
        version,
        request.timeout_ms,
        request.allow_replication_factor_change,
        &request.topics,
    )
}

/// AlterPartitionReassignments v0 with the default `true` policy.
pub fn encode_alter_partition_reassignments_request(
    buf: &mut BytesMut,
    timeout_ms: i32,
    topics: &[ReassignableTopic],
) -> crate::error::Result<()> {
    encode_alter_partition_reassignments_request_fields(buf, 0, timeout_ms, true, topics)
}

fn reassignment_count<B: Buf>(input: &mut B, remaining: &mut usize) -> Result<usize> {
    let count = buf::get_array_len(input, true)?
        .ok_or_else(|| crate::Error::protocol("null required reassignment array"))?;
    if count > *remaining {
        return Err(crate::Error::protocol(
            "reassignment array exceeds local limit",
        ));
    }
    *remaining -= count;
    Ok(count)
}

fn reassignment_bool<B: Buf>(input: &mut B) -> Result<bool> {
    match buf::get_i8(input)? {
        0 => Ok(false),
        1 => Ok(true),
        _ => Err(crate::Error::protocol(
            "invalid reassignment policy boolean",
        )),
    }
}

fn reassignment_name<B: Buf>(input: &mut B) -> Result<String> {
    let name = buf::get_compact_string(input)?
        .ok_or_else(|| crate::Error::protocol("null reassignment topic name"))?;
    if name.len() > 249 {
        return Err(crate::Error::protocol(
            "reassignment topic name exceeds 249 bytes",
        ));
    }
    Ok(name)
}

/// Decode a complete bounded version0–1 request; default the absent v0 policy to `true`.
pub fn decode_alter_partition_reassignments_request_data<B: Buf>(
    buf: &mut B,
    version: i16,
) -> Result<AlterPartitionReassignmentsRequestData> {
    reassignment_version(version)?;
    if buf.remaining() > MAX_REASSIGNMENT_BODY_BYTES {
        return Err(crate::Error::protocol(
            "reassignment request body exceeds16MiB",
        ));
    }
    let timeout_ms = buf::get_i32(buf)?;
    let allow_replication_factor_change = version == 0 || reassignment_bool(buf)?;
    let mut topic_budget = MAX_REASSIGNMENT_PARTITIONS;
    let n = reassignment_count(buf, &mut topic_budget)?;
    let mut topics = Vec::with_capacity(n);
    let mut partition_budget = MAX_REASSIGNMENT_PARTITIONS;
    let mut replica_budget = MAX_REASSIGNMENT_REPLICAS;
    for _ in 0..n {
        let name = reassignment_name(buf)?;
        let pn = reassignment_count(buf, &mut partition_budget)?;
        let mut partitions = Vec::with_capacity(pn);
        for _ in 0..pn {
            let partition_index = buf::get_i32(buf)?;
            let replicas = match buf::get_array_len(buf, true)? {
                None => None,
                Some(count) => {
                    if count > replica_budget {
                        return Err(crate::Error::protocol("too many reassignment replica IDs"));
                    }
                    replica_budget -= count;
                    let mut replicas = Vec::with_capacity(count);
                    for _ in 0..count {
                        replicas.push(buf::get_i32(buf)?);
                    }
                    Some(replicas)
                }
            };
            buf::skip_tagged_fields(buf)?;
            partitions.push(ReassignablePartition {
                partition_index,
                replicas,
            });
        }
        buf::skip_tagged_fields(buf)?;
        topics.push(ReassignableTopic { name, partitions });
    }
    buf::skip_tagged_fields(buf)?;
    if buf.has_remaining() {
        return Err(crate::Error::protocol(
            "trailing reassignment request bytes",
        ));
    }
    Ok(AlterPartitionReassignmentsRequestData {
        timeout_ms,
        allow_replication_factor_change,
        topics,
    })
}

/// Decode the version0 request with its default policy.
pub fn decode_alter_partition_reassignments_request<B: Buf>(
    buf: &mut B,
) -> Result<(i32, Vec<ReassignableTopic>)> {
    let request = decode_alter_partition_reassignments_request_data(buf, 0)?;
    Ok((request.timeout_ms, request.topics))
}

fn encode_reassignment_response_fields(
    buf: &mut BytesMut,
    version: i16,
    allow: bool,
    resp: &AlterPartitionReassignmentsResponse,
) -> crate::error::Result<()> {
    reassignment_version(version)?;
    let mut partitions = 0usize;
    let mut bytes = 16usize.saturating_add(resp.error_message.as_ref().map_or(0, String::len));
    if resp.results.len() > MAX_REASSIGNMENT_PARTITIONS {
        return Err(crate::Error::protocol(
            "too many reassignment response topics",
        ));
    }
    for topic in &resp.results {
        if topic.name.len() > 249 {
            return Err(crate::Error::protocol(
                "reassignment topic name exceeds 249 bytes",
            ));
        }
        partitions = partitions.saturating_add(topic.partitions.len());
        if partitions > MAX_REASSIGNMENT_PARTITIONS {
            return Err(crate::Error::protocol(
                "too many reassignment response partitions",
            ));
        }
        bytes = bytes.saturating_add(topic.name.len()).saturating_add(16);
        for partition in &topic.partitions {
            bytes = bytes
                .saturating_add(16)
                .saturating_add(partition.error_message.as_ref().map_or(0, String::len));
        }
    }
    if bytes > MAX_REASSIGNMENT_BODY_BYTES {
        return Err(crate::Error::protocol(
            "reassignment response body exceeds16MiB",
        ));
    }
    buf.put_i32(resp.throttle_time_ms);
    if version >= 1 {
        buf.put_u8(u8::from(allow));
    }
    buf.put_i16(resp.error_code);
    buf::put_compact_string(buf, resp.error_message.as_deref())?;
    buf::put_array_len(buf, true, Some(resp.results.len()))?;
    for t in &resp.results {
        buf::put_compact_string(buf, Some(&t.name))?;
        buf::put_array_len(buf, true, Some(t.partitions.len()))?;
        for p in &t.partitions {
            buf.put_i32(p.partition_index);
            buf.put_i16(p.error_code);
            buf::put_compact_string(buf, p.error_message.as_deref())?;
            buf::put_empty_tagged_fields(buf);
        }
        buf::put_empty_tagged_fields(buf);
    }
    buf::put_empty_tagged_fields(buf);
    Ok(())
}

/// Encode a complete version0–1 response; v0 omits its ignorable policy field.
pub fn encode_alter_partition_reassignments_response_data(
    buf: &mut BytesMut,
    version: i16,
    response: &AlterPartitionReassignmentsResponseData,
) -> Result<()> {
    encode_reassignment_response_fields(
        buf,
        version,
        response.allow_replication_factor_change,
        &response.response,
    )
}

/// Encode the version0 response.
pub fn encode_alter_partition_reassignments_response(
    buf: &mut BytesMut,
    response: &AlterPartitionReassignmentsResponse,
) -> Result<()> {
    encode_reassignment_response_fields(buf, 0, true, response)
}

/// Decode the complete bounded result tree and the version1 policy field.
pub fn decode_alter_partition_reassignments_response_data<B: Buf>(
    buf: &mut B,
    version: i16,
) -> Result<AlterPartitionReassignmentsResponseData> {
    reassignment_version(version)?;
    if buf.remaining() > MAX_REASSIGNMENT_BODY_BYTES {
        return Err(crate::Error::protocol(
            "reassignment response body exceeds16MiB",
        ));
    }
    let throttle_time_ms = buf::get_i32(buf)?;
    let allow_replication_factor_change = version == 0 || reassignment_bool(buf)?;
    let error_code = buf::get_i16(buf)?;
    let error_message = buf::get_compact_string(buf)?;
    let mut topic_budget = MAX_REASSIGNMENT_PARTITIONS;
    let n = reassignment_count(buf, &mut topic_budget)?;
    let mut results = Vec::with_capacity(n);
    let mut partition_budget = MAX_REASSIGNMENT_PARTITIONS;
    for _ in 0..n {
        let name = reassignment_name(buf)?;
        let pn = reassignment_count(buf, &mut partition_budget)?;
        let mut partitions = Vec::with_capacity(pn);
        for _ in 0..pn {
            let partition_index = buf::get_i32(buf)?;
            let part_err = buf::get_i16(buf)?;
            let part_msg = buf::get_compact_string(buf)?;
            buf::skip_tagged_fields(buf)?;
            partitions.push(ReassignmentPartitionResult {
                partition_index,
                error_code: part_err,
                error_message: part_msg,
            });
        }
        buf::skip_tagged_fields(buf)?;
        results.push(ReassignmentTopicResult { name, partitions });
    }
    buf::skip_tagged_fields(buf)?;
    if buf.has_remaining() {
        return Err(crate::Error::protocol(
            "trailing reassignment response bytes",
        ));
    }
    Ok(AlterPartitionReassignmentsResponseData {
        allow_replication_factor_change,
        response: AlterPartitionReassignmentsResponse {
            throttle_time_ms,
            error_code,
            error_message,
            results,
        },
    })
}

/// Decode the version0 response with its absent policy default.
pub fn decode_alter_partition_reassignments_response<B: Buf>(
    buf: &mut B,
) -> Result<AlterPartitionReassignmentsResponse> {
    Ok(decode_alter_partition_reassignments_response_data(buf, 0)?.response)
}

/// One topic in ListPartitionReassignments v0 (flexible; topics nullable).
///
/// [`Self::error_result`] is Java `ListPartitionReassignmentsRequest.getErrorResponse`
/// one topic (copy `Name` and each `PartitionIndex`; replica lists stay
/// JSON default empty).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ListReassignmentTopic {
    /// Topic, resource, group, or feature name.
    pub name: String,
    /// Partition indexes.
    pub partition_indexes: Vec<i32>,
}

impl ListReassignmentTopic {
    /// Topic `name` plus partition indexes.
    #[must_use]
    pub fn new(name: impl Into<String>, partition_indexes: Vec<i32>) -> Self {
        Self {
            name: name.into(),
            partition_indexes,
        }
    }

    /// Topic name.
    #[must_use]
    pub fn name(&self) -> &str {
        self.name.as_str()
    }

    /// Partition indexes.
    #[must_use]
    pub fn partition_indexes(&self) -> &[i32] {
        &self.partition_indexes
    }

    /// Java `ListPartitionReassignmentsRequest.getErrorResponse` one topic.
    ///
    /// Each partition is [`OngoingPartitionReassignment::new`]. Replica
    /// lists stay JSON default empty. Official Java also sets a
    /// top-level English `ErrorMessage`; this helper fills only the
    /// nested Topics body.
    #[must_use]
    pub fn error_result(&self) -> OngoingTopicReassignment {
        OngoingTopicReassignment::new(
            self.name.clone(),
            self.partition_indexes
                .iter()
                .copied()
                .map(OngoingPartitionReassignment::new)
                .collect(),
        )
    }
}

/// One ongoing partition reassignment in the List response.
///
/// [`Self::new`] is Java `new OngoingPartitionReassignment().setPartitionIndex`
/// (replica lists stay JSON default empty).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OngoingPartitionReassignment {
    /// Partition index.
    pub partition_index: i32,
    /// Replica broker ids.
    pub replicas: Vec<i32>,
    /// Replicas being added.
    pub adding_replicas: Vec<i32>,
    /// Replicas being removed.
    pub removing_replicas: Vec<i32>,
}

impl OngoingPartitionReassignment {
    /// Java `new OngoingPartitionReassignment().setPartitionIndex`.
    ///
    /// Replica lists are the JSON defaults (empty).
    #[must_use]
    pub fn new(partition_index: i32) -> Self {
        Self {
            partition_index,
            replicas: Vec::new(),
            adding_replicas: Vec::new(),
            removing_replicas: Vec::new(),
        }
    }

    /// Partition index.
    #[must_use]
    pub fn partition_index(&self) -> i32 {
        self.partition_index
    }

    /// Current replica set (JSON default empty).
    #[must_use]
    pub fn replicas(&self) -> &[i32] {
        &self.replicas
    }

    /// Replicas being added (JSON default empty).
    #[must_use]
    pub fn adding_replicas(&self) -> &[i32] {
        &self.adding_replicas
    }

    /// Replicas being removed (JSON default empty).
    #[must_use]
    pub fn removing_replicas(&self) -> &[i32] {
        &self.removing_replicas
    }
}

/// One topic in ListPartitionReassignments response.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OngoingTopicReassignment {
    /// Topic, resource, group, or feature name.
    pub name: String,
    /// Partitions in this topic.
    pub partitions: Vec<OngoingPartitionReassignment>,
}

impl OngoingTopicReassignment {
    /// Topic `name` plus partition bodies.
    #[must_use]
    pub fn new(name: impl Into<String>, partitions: Vec<OngoingPartitionReassignment>) -> Self {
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

    /// Partitions in this topic.
    #[must_use]
    pub fn partitions(&self) -> &[OngoingPartitionReassignment] {
        &self.partitions
    }
}

/// ListPartitionReassignments v0 response (top-level error after throttle).
///
/// [`Self::error`] is Java `ListPartitionReassignmentsRequest.getErrorResponse`
/// (`ErrorMessage` stays the JSON default, null). ThrottleTimeMs is JSON
/// `0+` ([`Self::throttle_time_ms`]; [`Self::new`] / [`Self::error`] fill
/// `0`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ListPartitionReassignmentsResponse {
    /// ListPartitionReassignments `ThrottleTimeMs` (JSON `0+`). First
    /// field. JSON default is `0`.
    pub throttle_time_ms: i32,
    /// Kafka error code (`0` is success).
    pub error_code: i16,
    /// Broker error message, when present.
    pub error_message: Option<String>,
    /// Topics in this request or response.
    pub topics: Vec<OngoingTopicReassignment>,
}

impl ListPartitionReassignmentsResponse {
    /// Construct [`Self`].
    #[must_use]
    pub fn new(
        error_code: i16,
        error_message: Option<String>,
        topics: Vec<OngoingTopicReassignment>,
    ) -> Self {
        Self {
            throttle_time_ms: 0,
            error_code,
            error_message,
            topics,
        }
    }

    /// Java `ListPartitionReassignmentsRequest.getErrorResponse`.
    ///
    /// Copies each request topic through [`ListReassignmentTopic::error_result`].
    /// Null request Topics becomes an empty Topics list. `ErrorMessage` is
    /// the JSON default (null); official Java also sets the English
    /// `Errors.message` string. Throttle is the JSON default (`0`) from
    /// [`Self::new`]; official Java also sets `throttleTimeMs` from the
    /// argument. [`encode_list_partition_reassignments_response`] writes
    /// `resp.throttle_time_ms`.
    #[must_use]
    pub fn error(error_code: i16, topics: Option<&[ListReassignmentTopic]>) -> Self {
        Self::new(
            error_code,
            None,
            topics
                .unwrap_or(&[])
                .iter()
                .map(ListReassignmentTopic::error_result)
                .collect(),
        )
    }

    /// ListPartitionReassignments `ThrottleTimeMs` (JSON `0+`).
    #[must_use]
    pub fn throttle_time_ms(&self) -> i32 {
        self.throttle_time_ms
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

    /// Topics in this response.
    #[must_use]
    pub fn topics(&self) -> &[OngoingTopicReassignment] {
        &self.topics
    }

    /// Java `ListPartitionReassignmentsResponse.shouldClientThrottle`.
    #[must_use]
    pub const fn should_client_throttle(_version: i16) -> bool {
        true
    }

    /// Java `ListPartitionReassignmentsResponse.errorCounts`.
    ///
    /// Top-level `errorCode` only, including `NONE` (Java
    /// `Collections.singletonMap`). Topics / partitions are not counted.
    /// This is not [`Self::error`] (Java `getErrorResponse`) /
    /// AlterPartitionReassignments `errorCounts`.
    #[must_use]
    pub fn error_counts(&self) -> HashMap<i16, i32> {
        HashMap::from([(self.error_code, 1)])
    }
}

fn put_compact_i32_array(buf: &mut BytesMut, items: &[i32]) -> crate::error::Result<()> {
    put_compact_nullable_i32_array(buf, Some(items))
}

fn get_compact_i32_array<B: Buf>(buf: &mut B) -> Result<Vec<i32>> {
    Ok(get_compact_nullable_i32_array(buf)?.unwrap_or_default())
}

/// ListPartitionReassignments v0 (flexible from v0; KIP-455).
///
/// `topics = None` lists every ongoing reassignment.
pub fn encode_list_partition_reassignments_request(
    buf: &mut BytesMut,
    timeout_ms: i32,
    topics: Option<&[ListReassignmentTopic]>,
) -> crate::error::Result<()> {
    buf.put_i32(timeout_ms);
    match topics {
        None => buf::put_array_len(buf, true, None)?,
        Some(topics) => {
            buf::put_array_len(buf, true, Some(topics.len()))?;
            for topic in topics {
                buf::put_compact_string(buf, Some(&topic.name))?;
                put_compact_i32_array(buf, &topic.partition_indexes)?;
                buf::put_empty_tagged_fields(buf);
            }
        }
    }
    buf::put_empty_tagged_fields(buf);
    Ok(())
}

/// Decode a ListPartitionReassignments request.
pub fn decode_list_partition_reassignments_request<B: Buf>(
    buf: &mut B,
) -> Result<(i32, Option<Vec<ListReassignmentTopic>>)> {
    let timeout_ms = buf::get_i32(buf)?;
    let topics = match buf::get_array_len(buf, true)? {
        None => None,
        Some(n) => {
            let mut topics = Vec::with_capacity(n);
            for _ in 0..n {
                let name = buf::get_compact_string(buf)?.unwrap_or_default();
                let partition_indexes = get_compact_i32_array(buf)?;
                buf::skip_tagged_fields(buf)?;
                topics.push(ListReassignmentTopic {
                    name,
                    partition_indexes,
                });
            }
            Some(topics)
        }
    };
    buf::skip_tagged_fields(buf)?;
    Ok((timeout_ms, topics))
}

/// Encode a ListPartitionReassignments response.
pub fn encode_list_partition_reassignments_response(
    buf: &mut BytesMut,
    resp: &ListPartitionReassignmentsResponse,
) -> crate::error::Result<()> {
    buf.put_i32(resp.throttle_time_ms);
    buf.put_i16(resp.error_code);
    buf::put_compact_string(buf, resp.error_message.as_deref())?;
    buf::put_array_len(buf, true, Some(resp.topics.len()))?;
    for t in &resp.topics {
        buf::put_compact_string(buf, Some(&t.name))?;
        buf::put_array_len(buf, true, Some(t.partitions.len()))?;
        for p in &t.partitions {
            buf.put_i32(p.partition_index);
            put_compact_i32_array(buf, &p.replicas)?;
            put_compact_i32_array(buf, &p.adding_replicas)?;
            put_compact_i32_array(buf, &p.removing_replicas)?;
            buf::put_empty_tagged_fields(buf);
        }
        buf::put_empty_tagged_fields(buf);
    }
    buf::put_empty_tagged_fields(buf);
    Ok(())
}

/// Decode a ListPartitionReassignments response.
pub fn decode_list_partition_reassignments_response<B: Buf>(
    buf: &mut B,
) -> Result<ListPartitionReassignmentsResponse> {
    let throttle_time_ms = buf::get_i32(buf)?;
    let error_code = buf::get_i16(buf)?;
    let error_message = buf::get_compact_string(buf)?;
    let n = buf::get_array_len(buf, true)?.unwrap_or(0);
    let mut topics = Vec::with_capacity(n);
    for _ in 0..n {
        let name = buf::get_compact_string(buf)?.unwrap_or_default();
        let pn = buf::get_array_len(buf, true)?.unwrap_or(0);
        let mut partitions = Vec::with_capacity(pn);
        for _ in 0..pn {
            let partition_index = buf::get_i32(buf)?;
            let replicas = get_compact_i32_array(buf)?;
            let adding_replicas = get_compact_i32_array(buf)?;
            let removing_replicas = get_compact_i32_array(buf)?;
            buf::skip_tagged_fields(buf)?;
            partitions.push(OngoingPartitionReassignment {
                partition_index,
                replicas,
                adding_replicas,
                removing_replicas,
            });
        }
        buf::skip_tagged_fields(buf)?;
        topics.push(OngoingTopicReassignment { name, partitions });
    }
    buf::skip_tagged_fields(buf)?;
    Ok(ListPartitionReassignmentsResponse {
        throttle_time_ms,
        error_code,
        error_message,
        topics,
    })
}

#[cfg(test)]
mod tests;
