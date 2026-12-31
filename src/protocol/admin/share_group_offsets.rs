//! Share group offset codecs: describe, alter and delete.

use std::collections::HashMap;

use bytes::{Buf, BufMut, BytesMut};

use crate::error::{Error, Result};
use crate::protocol::buf;

/// One requested topic in DescribeShareGroupOffsets (api 90).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DescribeShareGroupOffsetsTopic {
    /// Topic name.
    pub topic_name: String,
    /// Partitions in this topic.
    pub partitions: Vec<i32>,
}

impl DescribeShareGroupOffsetsTopic {
    /// Construct [`Self`].
    pub fn new(topic_name: impl Into<String>, partitions: Vec<i32>) -> Self {
        Self {
            topic_name: topic_name.into(),
            partitions,
        }
    }

    /// Topic name.
    #[must_use]
    pub fn topic_name(&self) -> &str {
        self.topic_name.as_str()
    }

    /// Partition indexes to describe (`[]` is none of this topic).
    #[must_use]
    pub fn partitions(&self) -> &[i32] {
        &self.partitions
    }
}

/// One requested group in DescribeShareGroupOffsets (api 90) v0.
///
/// `topics = None` is official nullable Topics (all topic-partitions).
/// kafka-protocol 0.18.0 `Default` is `Some([])`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DescribeShareGroupOffsetsGroup {
    /// Kafka `group.id`.
    pub group_id: String,
    /// Topics in this request or response.
    pub topics: Option<Vec<DescribeShareGroupOffsetsTopic>>,
}

impl DescribeShareGroupOffsetsGroup {
    /// Construct [`Self`] with empty Topics (`Some([])`, not null).
    ///
    /// Official nullable Topics `None` lists every topic-partition; use
    /// [`Self::all`].
    pub fn new(group_id: impl Into<String>) -> Self {
        Self {
            group_id: group_id.into(),
            topics: Some(Vec::new()),
        }
    }

    /// Official nullable Topics `None` (list every topic-partition).
    ///
    /// Kafka 4.1 `ListShareGroupOffsetsSpec` with a null `topicPartitions`
    /// collection. Kafka 4.0 `Admin.java` omits this RPC.
    #[must_use]
    pub fn all(group_id: impl Into<String>) -> Self {
        Self {
            group_id: group_id.into(),
            topics: None,
        }
    }

    /// Kafka `group.id`.
    #[must_use]
    pub fn group_id(&self) -> &str {
        self.group_id.as_str()
    }

    /// Requested topics (`None` is official null Topics).
    #[must_use]
    pub fn topics(&self) -> Option<&[DescribeShareGroupOffsetsTopic]> {
        self.topics.as_deref()
    }
}

/// One partition in a described share-group offsets topic.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DescribedShareGroupOffsetsPartition {
    /// Partition index.
    pub partition_index: i32,
    /// Start offset.
    pub start_offset: i64,
    /// Leader epoch, or `-1`.
    pub leader_epoch: i32,
    /// Kafka error code (`0` is success).
    pub error_code: i16,
    /// Broker error message, when present.
    pub error_message: Option<String>,
}

impl DescribedShareGroupOffsetsPartition {
    /// Partition index.
    #[must_use]
    pub fn partition_index(&self) -> i32 {
        self.partition_index
    }

    /// Start offset.
    #[must_use]
    pub fn start_offset(&self) -> i64 {
        self.start_offset
    }

    /// Leader epoch, or `-1`.
    #[must_use]
    pub fn leader_epoch(&self) -> i32 {
        self.leader_epoch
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

/// One topic in a described share-group offsets group.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DescribedShareGroupOffsetsTopic {
    /// Topic name.
    pub topic_name: String,
    /// Topic id (UUID), or zeros.
    pub topic_id: [u8; 16],
    /// Partitions in this topic.
    pub partitions: Vec<DescribedShareGroupOffsetsPartition>,
}

impl DescribedShareGroupOffsetsTopic {
    /// Topic name.
    #[must_use]
    pub fn topic_name(&self) -> &str {
        self.topic_name.as_str()
    }

    /// Topic id (UUID), or zeros.
    #[must_use]
    pub fn topic_id(&self) -> [u8; 16] {
        self.topic_id
    }

    /// Per-partition offsets.
    #[must_use]
    pub fn partitions(&self) -> &[DescribedShareGroupOffsetsPartition] {
        &self.partitions
    }
}

/// One described group in DescribeShareGroupOffsets (api 90) v0.
///
/// Group-level ErrorCode sits here after GroupId and Topics, not at the
/// top of the response body and not on the first partition.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DescribedShareGroupOffsets {
    /// Kafka `group.id`.
    pub group_id: String,
    /// Topics in this request or response.
    pub topics: Vec<DescribedShareGroupOffsetsTopic>,
    /// Kafka error code (`0` is success).
    pub error_code: i16,
    /// Broker error message, when present.
    pub error_message: Option<String>,
}

impl DescribedShareGroupOffsets {
    /// Construct [`Self`].
    pub fn new(group_id: impl Into<String>, error_code: i16) -> Self {
        Self {
            group_id: group_id.into(),
            topics: Vec::new(),
            error_code,
            error_message: None,
        }
    }

    /// Kafka `group.id`.
    #[must_use]
    pub fn group_id(&self) -> &str {
        self.group_id.as_str()
    }

    /// Topics in this response.
    #[must_use]
    pub fn topics(&self) -> &[DescribedShareGroupOffsetsTopic] {
        &self.topics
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

/// Java `DescribeShareGroupOffsetsResponse` helpers.
pub struct DescribeShareGroupOffsetsResponse;

impl DescribeShareGroupOffsetsResponse {
    /// Java `DescribeShareGroupOffsetsResponse.errorCounts`.
    ///
    /// Counts group-level codes only when they are not `NONE`, last-wins
    /// on duplicate `groupId` (Java `HashMap.put`). Every partition
    /// `errorCode` is counted, including `NONE`. There is no top-level
    /// `errorCode`. Java `DescribeShareGroupOffsetsResponse` has no
    /// `error()` helper. This is not [`Self::has_group_error`] /
    /// AlterShareGroupOffsets / DeleteShareGroupOffsets /
    /// ShareGroupDescribe / OffsetFetch `errorCounts`.
    #[must_use]
    pub fn error_counts(groups: &[DescribedShareGroupOffsets]) -> HashMap<i16, i32> {
        let mut group_level = HashMap::new();
        for group in groups {
            if group.error_code != 0 {
                let _ = group_level.insert(group.group_id.as_str(), group.error_code);
            }
        }
        let mut counts = HashMap::new();
        for code in group_level.values() {
            let count = counts.entry(*code).or_insert(0);
            *count += 1;
        }
        for group in groups {
            for topic in &group.topics {
                for partition in &topic.partitions {
                    let count = counts.entry(partition.error_code).or_insert(0);
                    *count += 1;
                }
            }
        }
        counts
    }

    /// Java `DescribeShareGroupOffsetsResponse.hasGroupError`.
    ///
    /// `true` when any matching `groupId` has a non-`NONE` group-level
    /// `errorCode`. Java fills `groupLevelErrors` only when
    /// `errorCode() != NONE` (`HashMap.put` last-wins the exception;
    /// `NONE` does not put, so an earlier non-`NONE` still counts).
    /// Partition-level codes are ignored. A missing `groupId` is
    /// `false`. Java `groupError` returns `Throwable` (not mapped).
    /// Java `getErrorDescribedGroup` is
    /// [`DescribeShareGroupOffsetsRequest::error_described_group`].
    /// This is not [`Self::error_counts`] / getErrorResponse.
    #[must_use]
    pub fn has_group_error(groups: &[DescribedShareGroupOffsets], group_id: &str) -> bool {
        groups
            .iter()
            .any(|group| group.group_id == group_id && group.error_code != 0)
    }
}

/// Java `DescribeShareGroupOffsetsRequest` helpers.
pub struct DescribeShareGroupOffsetsRequest;

impl DescribeShareGroupOffsetsRequest {
    /// Java `DescribeShareGroupOffsetsRequest.getErrorResponse`.
    ///
    /// Copies group ids. Topics stay empty. Group-level `ErrorCode` is
    /// the argument. `ErrorMessage` stays the JSON default (`null`).
    /// Official Java sets `exception.getMessage()`, except
    /// `UNKNOWN_SERVER_ERROR` which uses the English `Errors.message`.
    /// Request Topics are not copied. ThrottleTimeMs is JSON `0+`
    /// (JSON default `0`; convenience encode writes `0`). Official Java
    /// `getErrorResponse` sets `throttleTimeMs` from the argument. This
    /// is not [`DescribeShareGroupOffsetsResponse::error_counts`] /
    /// [`DescribeShareGroupOffsetsResponse::has_group_error`] /
    /// [`Self::error_described_group`] / ListTransactions
    /// `getErrorResponse`.
    #[must_use]
    pub fn error_response<I>(group_ids: I, error_code: i16) -> Vec<DescribedShareGroupOffsets>
    where
        I: IntoIterator,
        I::Item: Into<String>,
    {
        group_ids
            .into_iter()
            .map(|id| DescribedShareGroupOffsets::new(id, error_code))
            .collect()
    }

    /// Java `DescribeShareGroupOffsetsRequest.getErrorDescribedGroup`.
    ///
    /// One group: GroupId + ErrorCode. Topics stay empty.
    /// `ErrorMessage` stays the JSON default (`null`). Official Java
    /// sets `error.message()` (English `Errors.message`). This is not
    /// [`Self::error_response`] /
    /// [`DescribeShareGroupOffsetsResponse::has_group_error`] /
    /// DescribeGroups / ConsumerGroupDescribe / ShareGroupDescribe
    /// `getErrorDescribedGroupList`.
    #[must_use]
    pub fn error_described_group(
        group_id: impl Into<String>,
        error_code: i16,
    ) -> DescribedShareGroupOffsets {
        DescribedShareGroupOffsets::new(group_id, error_code)
    }
}

trait ShareOffsetsRequestTopic {
    fn share_offsets_topic_name(&self) -> &str;
    fn share_offsets_partitions(&self) -> &[i32];
}

impl ShareOffsetsRequestTopic for DescribeShareGroupOffsetsTopic {
    fn share_offsets_topic_name(&self) -> &str {
        &self.topic_name
    }

    fn share_offsets_partitions(&self) -> &[i32] {
        &self.partitions
    }
}

trait ShareOffsetsRequestGroup {
    type Topic: ShareOffsetsRequestTopic;
    fn share_offsets_group_id(&self) -> &str;
    fn share_offsets_topics(&self) -> Option<&[Self::Topic]>;
}

impl ShareOffsetsRequestGroup for DescribeShareGroupOffsetsGroup {
    type Topic = DescribeShareGroupOffsetsTopic;

    fn share_offsets_group_id(&self) -> &str {
        &self.group_id
    }

    fn share_offsets_topics(&self) -> Option<&[Self::Topic]> {
        self.topics.as_deref()
    }
}

impl ShareOffsetsRequestGroup for &DescribeShareGroupOffsetsGroup {
    type Topic = DescribeShareGroupOffsetsTopic;

    fn share_offsets_group_id(&self) -> &str {
        &self.group_id
    }

    fn share_offsets_topics(&self) -> Option<&[Self::Topic]> {
        self.topics.as_deref()
    }
}

/// DescribeShareGroupOffsets v0 (flexible from v0; KIP-932).
///
/// Official Apache JSON (`apiKey: 90`, request `listeners: ["broker"]`,
/// `validVersions: "0-1"`, `flexibleVersions: "0+"`) and kafka-protocol
/// 0.18.0 (`DescribeShareGroupOffsetsRequest` /
/// `DescribeShareGroupOffsetsResponse`, `VERSIONS` min=0 max=0). The
/// versionless helpers preserve the independently pinned v0 shape.
/// Apache 4.2.1/4.3.1 v1 adds `Lag` INT64 (KIP-1226), retained by the
/// versioned helpers and typed results. Request encode used
/// `features = ["client"]`; response encode used `broker`.
/// Official listed errors (`DescribeShareGroupOffsetsResponse.json`):
/// `GROUP_AUTHORIZATION_FAILED`, `TOPIC_AUTHORIZATION_FAILED`,
/// `NOT_COORDINATOR` (16), `COORDINATOR_NOT_AVAILABLE`,
/// `COORDINATOR_LOAD_IN_PROGRESS`, `GROUP_ID_NOT_FOUND`,
/// `INVALID_REQUEST`, `UNKNOWN_SERVER_ERROR`.
/// Request: compact `Groups` of `{GroupId, compact nullable Topics of
/// {TopicName, compact Partitions INT32[], tagged}, tagged}`, tagged.
/// Response: `ThrottleTimeMs` INT32, compact `Groups` of `{GroupId,
/// compact Topics of {TopicName, TopicId UUID, compact Partitions of
/// {PartitionIndex INT32, StartOffset INT64, LeaderEpoch INT32,
/// ErrorCode INT16, compact nullable ErrorMessage, tagged}, tagged},
/// ErrorCode INT16, compact nullable ErrorMessage, tagged}`, tagged.
/// **Group-level ErrorCode is per-group**, after GroupId and Topics —
/// not a top-level code after throttle and not the first-partition
/// code. Measured independently from kafka-protocol 0.18.0 (`broker`
/// encodes the response) on leftover-empty fixture group `"g"`
/// (empty Topics): the first-group ErrorCode is the INT16 at
/// **bytes 8–9**, after throttle, the compact groups length, compact
/// GroupId `"g"`, and the compact empty Topics length — not bytes
/// 4–5 (ListGroups / DescribeClientQuotas top-level), 5–6
/// (ShareGroupDescribe / DescribeGroups first-group first field),
/// 7–8 (DeleteGroups after GroupId), or 12–13 (DescribeProducers
/// first partition). First-partition ErrorCode, when a leftover-empty
/// topic `"t"` partition `0` is present, is at **byte 43** and is not
/// the hop code. Official Java `ListShareGroupOffsetsHandler` (the
/// AdminClient handler for this RPC; there is no class named
/// `DescribeShareGroupOffsetsHandler`) looks up
/// `CoordinatorType.GROUP` (`FindCoordinator` `key_type=0`). Official
/// FindCoordinator JSON names SHARE (`key_type=2`) for the
/// share-state key `"groupId:topicId:partition"` (v6), which this
/// API does not use. Because `NOT_COORDINATOR` (16) is listed, this
/// is a share-group coordinator hop (group coordinator), not a
/// controller hop and not a partition-leader hop.
pub fn encode_describe_share_group_offsets_request(
    buf: &mut BytesMut,
    groups: &[DescribeShareGroupOffsetsGroup],
) -> crate::error::Result<()> {
    encode_share_offsets_request_groups(buf, groups)
}

fn encode_share_offsets_request_groups<G: ShareOffsetsRequestGroup>(
    buf: &mut BytesMut,
    groups: &[G],
) -> crate::error::Result<()> {
    buf::put_array_len(buf, true, Some(groups.len()))?;
    for group in groups {
        buf::put_compact_string(buf, Some(group.share_offsets_group_id()))?;
        let topics = group.share_offsets_topics();
        buf::put_array_len(buf, true, topics.map(<[_]>::len))?;
        if let Some(topics) = topics {
            for topic in topics {
                buf::put_compact_string(buf, Some(topic.share_offsets_topic_name()))?;
                let partitions = topic.share_offsets_partitions();
                buf::put_array_len(buf, true, Some(partitions.len()))?;
                for partition in partitions {
                    buf.put_i32(*partition);
                }
                buf::put_empty_tagged_fields(buf);
            }
        }
        buf::put_empty_tagged_fields(buf);
    }
    buf::put_empty_tagged_fields(buf);
    Ok(())
}

/// Decode a DescribeShareGroupOffsets request.
pub fn decode_describe_share_group_offsets_request<B: Buf>(
    buf: &mut B,
) -> Result<Vec<DescribeShareGroupOffsetsGroup>> {
    let n = share_offsets_array_len(buf)?;
    share_offsets_count(buf, n, 3)?;
    let mut groups = Vec::with_capacity(n);
    for _ in 0..n {
        let group_id = share_offsets_name(buf)?;
        let topics = match buf::get_array_len(buf, true)? {
            None => None,
            Some(tn) => {
                share_offsets_count(buf, tn, 3)?;
                let mut topics = Vec::with_capacity(tn);
                for _ in 0..tn {
                    let topic_name = share_offsets_name(buf)?;
                    let pn = share_offsets_array_len(buf)?;
                    share_offsets_count(buf, pn, 4)?;
                    let mut partitions = Vec::with_capacity(pn);
                    for _ in 0..pn {
                        partitions.push(buf::get_i32(buf)?);
                    }
                    buf::skip_tagged_fields(buf)?;
                    topics.push(DescribeShareGroupOffsetsTopic {
                        topic_name,
                        partitions,
                    });
                }
                Some(topics)
            }
        };
        buf::skip_tagged_fields(buf)?;
        groups.push(DescribeShareGroupOffsetsGroup { group_id, topics });
    }
    buf::skip_tagged_fields(buf)?;
    Ok(groups)
}

/// Encode a DescribeShareGroupOffsets response.
///
/// ThrottleTimeMs is the JSON default (`0`) (JSON `0+`). This crate
/// speaks v0 only.
pub fn encode_describe_share_group_offsets_response(
    buf: &mut BytesMut,
    groups: &[DescribedShareGroupOffsets],
) -> crate::error::Result<()> {
    encode_describe_share_group_offsets_response_with_throttle(buf, groups, 0)
}

/// Encode DescribeShareGroupOffsets v0 with ThrottleTimeMs.
///
/// ThrottleTimeMs is JSON `0+`. Kafka 4.1 `validVersions` is `"0"`.
/// Versioned helpers expose v1 `Lag` (KIP-1226); this legacy helper encodes v0.
pub fn encode_describe_share_group_offsets_response_with_throttle(
    buf: &mut BytesMut,
    groups: &[DescribedShareGroupOffsets],
    throttle_time_ms: i32,
) -> crate::error::Result<()> {
    buf.put_i32(throttle_time_ms);
    buf::put_array_len(buf, true, Some(groups.len()))?;
    for g in groups {
        buf::put_compact_string(buf, Some(&g.group_id))?;
        buf::put_array_len(buf, true, Some(g.topics.len()))?;
        for t in &g.topics {
            buf::put_compact_string(buf, Some(&t.topic_name))?;
            buf.extend_from_slice(&t.topic_id);
            buf::put_array_len(buf, true, Some(t.partitions.len()))?;
            for p in &t.partitions {
                buf.put_i32(p.partition_index);
                buf.put_i64(p.start_offset);
                buf.put_i32(p.leader_epoch);
                buf.put_i16(p.error_code);
                buf::put_compact_string(buf, p.error_message.as_deref())?;
                buf::put_empty_tagged_fields(buf);
            }
            buf::put_empty_tagged_fields(buf);
        }
        buf.put_i16(g.error_code);
        buf::put_compact_string(buf, g.error_message.as_deref())?;
        buf::put_empty_tagged_fields(buf);
    }
    buf::put_empty_tagged_fields(buf);
    Ok(())
}

/// Decode a DescribeShareGroupOffsets response.
///
/// Returns `(groups, throttle_time_ms)`. ThrottleTimeMs is JSON `0+`
/// (always on the wire).
pub fn decode_describe_share_group_offsets_response<B: Buf>(
    buf: &mut B,
) -> Result<(Vec<DescribedShareGroupOffsets>, i32)> {
    let (groups, throttle) = decode_describe_share_group_offsets_response_versioned(buf, 0)?;
    Ok((
        groups
            .into_iter()
            .map(DescribedShareGroupOffsetsWithLag::into_legacy)
            .collect(),
        throttle,
    ))
}

/// A share-offset partition retaining the version1 raw lag field.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DescribedShareGroupOffsetsPartitionWithLag {
    /// Existing version0 partition fields.
    pub partition: DescribedShareGroupOffsetsPartition,
    /// Raw signed Lag; version0 has the schema default minus one.
    pub raw_lag: i64,
}

impl DescribedShareGroupOffsetsPartitionWithLag {
    /// Official Java interpretation: negative is absent, nonnegative present.
    #[must_use]
    pub const fn lag(&self) -> Option<i64> {
        if self.raw_lag < 0 {
            None
        } else {
            Some(self.raw_lag)
        }
    }
}

/// A topic in the typed versioned share-offset result.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DescribedShareGroupOffsetsTopicWithLag {
    /// Topic name.
    pub topic_name: String,
    /// Topic UUID.
    pub topic_id: [u8; 16],
    /// Partition results retaining raw lag values and errors.
    pub partitions: Vec<DescribedShareGroupOffsetsPartitionWithLag>,
}

/// A described group retaining version1 lag values (KIP-1226).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DescribedShareGroupOffsetsWithLag {
    /// Group id.
    pub group_id: String,
    /// Topic results.
    pub topics: Vec<DescribedShareGroupOffsetsTopicWithLag>,
    /// Group-level Kafka error code, after topics in the wire schema.
    pub error_code: i16,
    /// Group-level error message.
    pub error_message: Option<String>,
}

impl DescribedShareGroupOffsetsWithLag {
    /// Explicit projection to the unchanged legacy public result shape.
    #[must_use]
    pub fn into_legacy(self) -> DescribedShareGroupOffsets {
        DescribedShareGroupOffsets {
            group_id: self.group_id,
            topics: self
                .topics
                .into_iter()
                .map(|topic| DescribedShareGroupOffsetsTopic {
                    topic_name: topic.topic_name,
                    topic_id: topic.topic_id,
                    partitions: topic
                        .partitions
                        .into_iter()
                        .map(|value| value.partition)
                        .collect(),
                })
                .collect(),
            error_code: self.error_code,
            error_message: self.error_message,
        }
    }
}

fn share_offsets_version(version: i16) -> Result<()> {
    if version != 0 && version != 1 {
        return Err(Error::protocol(
            "DescribeShareGroupOffsets supports versions0/1",
        ));
    }
    Ok(())
}

fn share_offsets_array_len<B: Buf>(buf: &mut B) -> Result<usize> {
    buf::get_array_len(buf, true)?
        .ok_or_else(|| Error::protocol("DescribeShareGroupOffsets nonnullable array is null"))
}

fn share_offsets_name<B: Buf>(buf: &mut B) -> Result<String> {
    buf::get_compact_string(buf)?
        .ok_or_else(|| Error::protocol("DescribeShareGroupOffsets nonnullable name is null"))
}

fn share_offsets_count<B: Buf>(buf: &B, count: usize, minimum: usize) -> Result<()> {
    if count
        .checked_mul(minimum)
        .is_none_or(|bytes| bytes > buf.remaining())
    {
        return Err(Error::protocol(
            "DescribeShareGroupOffsets count exceeds remaining input",
        ));
    }
    Ok(())
}

/// Encode version0/1 requests; both versions have the same body schema.
pub fn encode_describe_share_group_offsets_request_versioned(
    buf: &mut BytesMut,
    version: i16,
    groups: &[DescribeShareGroupOffsetsGroup],
) -> Result<()> {
    share_offsets_version(version)?;
    encode_describe_share_group_offsets_request(buf, groups)
}

/// Encode DescribeShareGroupOffsets v0–v1 from groups the caller already owns.
pub(crate) fn encode_describe_share_group_offsets_request_refs(
    buf: &mut BytesMut,
    version: i16,
    groups: &[&DescribeShareGroupOffsetsGroup],
) -> Result<()> {
    share_offsets_version(version)?;
    encode_share_offsets_request_groups(buf, groups)
}

/// Encode a typed share-offset response at version0/1 with exact raw lag.
///
/// Version0 omits the ignorable lag; existing versionless helpers stay intact.
pub fn encode_describe_share_group_offsets_response_versioned(
    buf: &mut BytesMut,
    version: i16,
    groups: &[DescribedShareGroupOffsetsWithLag],
    throttle_time_ms: i32,
) -> Result<()> {
    share_offsets_version(version)?;
    buf.put_i32(throttle_time_ms);
    buf::put_array_len(buf, true, Some(groups.len()))?;
    for group in groups {
        buf::put_compact_string(buf, Some(&group.group_id))?;
        buf::put_array_len(buf, true, Some(group.topics.len()))?;
        for topic in &group.topics {
            buf::put_compact_string(buf, Some(&topic.topic_name))?;
            buf.extend_from_slice(&topic.topic_id);
            buf::put_array_len(buf, true, Some(topic.partitions.len()))?;
            for value in &topic.partitions {
                let partition = &value.partition;
                buf.put_i32(partition.partition_index);
                buf.put_i64(partition.start_offset);
                buf.put_i32(partition.leader_epoch);
                if version >= 1 {
                    buf.put_i64(value.raw_lag);
                }
                buf.put_i16(partition.error_code);
                buf::put_compact_string(buf, partition.error_message.as_deref())?;
                buf::put_empty_tagged_fields(buf);
            }
            buf::put_empty_tagged_fields(buf);
        }
        buf.put_i16(group.error_code);
        buf::put_compact_string(buf, group.error_message.as_deref())?;
        buf::put_empty_tagged_fields(buf);
    }
    buf::put_empty_tagged_fields(buf);
    Ok(())
}

/// Decode version0/1 without losing lag or misreading it as an error code.
///
/// Counts are checked against minimum remaining wire bytes before allocation.
pub fn decode_describe_share_group_offsets_response_versioned<B: Buf>(
    buf: &mut B,
    version: i16,
) -> Result<(Vec<DescribedShareGroupOffsetsWithLag>, i32)> {
    share_offsets_version(version)?;
    let throttle_time_ms = buf::get_i32(buf)?;
    let n = share_offsets_array_len(buf)?;
    share_offsets_count(buf, n, 6)?;
    let mut groups = Vec::with_capacity(n);
    for _ in 0..n {
        let group_id = share_offsets_name(buf)?;
        let tn = share_offsets_array_len(buf)?;
        share_offsets_count(buf, tn, 19)?;
        let mut topics = Vec::with_capacity(tn);
        for _ in 0..tn {
            let topic_name = share_offsets_name(buf)?;
            let topic_id = buf::get_uuid(buf)?;
            let pn = share_offsets_array_len(buf)?;
            share_offsets_count(buf, pn, if version >= 1 { 28 } else { 20 })?;
            let mut partitions = Vec::with_capacity(pn);
            for _ in 0..pn {
                let partition_index = buf::get_i32(buf)?;
                let start_offset = buf::get_i64(buf)?;
                let leader_epoch = buf::get_i32(buf)?;
                let raw_lag = if version >= 1 { buf::get_i64(buf)? } else { -1 };
                let error_code = buf::get_i16(buf)?;
                let error_message = buf::get_compact_string(buf)?;
                buf::skip_tagged_fields(buf)?;
                partitions.push(DescribedShareGroupOffsetsPartitionWithLag {
                    partition: DescribedShareGroupOffsetsPartition {
                        partition_index,
                        start_offset,
                        leader_epoch,
                        error_code,
                        error_message,
                    },
                    raw_lag,
                });
            }
            buf::skip_tagged_fields(buf)?;
            topics.push(DescribedShareGroupOffsetsTopicWithLag {
                topic_name,
                topic_id,
                partitions,
            });
        }
        let error_code = buf::get_i16(buf)?;
        let error_message = buf::get_compact_string(buf)?;
        buf::skip_tagged_fields(buf)?;
        groups.push(DescribedShareGroupOffsetsWithLag {
            group_id,
            topics,
            error_code,
            error_message,
        });
    }
    buf::skip_tagged_fields(buf)?;
    Ok((groups, throttle_time_ms))
}

/// One requested partition in AlterShareGroupOffsets (api 91).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AlterShareGroupOffsetsPartition {
    /// Partition index.
    pub partition_index: i32,
    /// Start offset.
    pub start_offset: i64,
}

impl AlterShareGroupOffsetsPartition {
    /// Construct [`Self`].
    pub fn new(partition_index: i32, start_offset: i64) -> Self {
        Self {
            partition_index,
            start_offset,
        }
    }

    /// Partition index.
    #[must_use]
    pub fn partition_index(&self) -> i32 {
        self.partition_index
    }

    /// Start offset.
    #[must_use]
    pub fn start_offset(&self) -> i64 {
        self.start_offset
    }
}

/// One requested topic in AlterShareGroupOffsets (api 91) v0.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AlterShareGroupOffsetsTopic {
    /// Topic name.
    pub topic_name: String,
    /// Partitions in this topic.
    pub partitions: Vec<AlterShareGroupOffsetsPartition>,
}

impl AlterShareGroupOffsetsTopic {
    /// Construct [`Self`].
    pub fn new(
        topic_name: impl Into<String>,
        partitions: Vec<AlterShareGroupOffsetsPartition>,
    ) -> Self {
        Self {
            topic_name: topic_name.into(),
            partitions,
        }
    }

    /// Topic name.
    #[must_use]
    pub fn topic_name(&self) -> &str {
        self.topic_name.as_str()
    }

    /// Partitions to alter.
    #[must_use]
    pub fn partitions(&self) -> &[AlterShareGroupOffsetsPartition] {
        &self.partitions
    }
}

/// One partition in an altered share-group offsets topic.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AlteredShareGroupOffsetsPartition {
    /// Partition index.
    pub partition_index: i32,
    /// Kafka error code (`0` is success).
    pub error_code: i16,
    /// Broker error message, when present.
    pub error_message: Option<String>,
}

impl AlteredShareGroupOffsetsPartition {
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

/// One topic in an AlterShareGroupOffsets (api 91) v0 response.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AlteredShareGroupOffsetsTopic {
    /// Topic name.
    pub topic_name: String,
    /// Topic id (UUID), or zeros.
    pub topic_id: [u8; 16],
    /// Partitions in this topic.
    pub partitions: Vec<AlteredShareGroupOffsetsPartition>,
}

impl AlteredShareGroupOffsetsTopic {
    /// Topic name.
    #[must_use]
    pub fn topic_name(&self) -> &str {
        self.topic_name.as_str()
    }

    /// Topic id (UUID), or zeros.
    #[must_use]
    pub fn topic_id(&self) -> [u8; 16] {
        self.topic_id
    }

    /// Per-partition results.
    #[must_use]
    pub fn partitions(&self) -> &[AlteredShareGroupOffsetsPartition] {
        &self.partitions
    }
}

/// AlterShareGroupOffsets (api 91) v0 response body.
///
/// **ErrorCode is top-level**, after throttle — not a first-group field
/// and not the first-partition code. This API has a single GroupId on
/// the request and no Groups array on the response.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AlteredShareGroupOffsets {
    /// AlterShareGroupOffsets `ThrottleTimeMs` (JSON `0+`). JSON default is `0`.
    pub throttle_time_ms: i32,
    /// Kafka error code (`0` is success).
    pub error_code: i16,
    /// Broker error message, when present.
    pub error_message: Option<String>,
    /// Topics in this request or response.
    pub topics: Vec<AlteredShareGroupOffsetsTopic>,
}

impl AlteredShareGroupOffsets {
    /// Construct [`Self`].
    pub fn new(error_code: i16) -> Self {
        Self {
            throttle_time_ms: 0,
            error_code,
            error_message: None,
            topics: Vec::new(),
        }
    }

    /// AlterShareGroupOffsets `ThrottleTimeMs` (JSON `0+`).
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
    pub fn topics(&self) -> &[AlteredShareGroupOffsetsTopic] {
        &self.topics
    }

    /// Java `AlterShareGroupOffsetsResponse.errorCounts`.
    ///
    /// Counts the top-level `errorCode` (including `NONE`) plus each
    /// partition-level code (including `NONE`). Topics have no
    /// `errorCode`. Java `AlterShareGroupOffsetsResponse` has no
    /// `error()` helper. This is not DeleteShareGroupOffsets /
    /// DescribeShareGroupOffsets / ShareAcknowledge /
    /// AlterPartitionReassignments `errorCounts`.
    #[must_use]
    pub fn error_counts(&self) -> HashMap<i16, i32> {
        let mut counts = HashMap::new();
        let count = counts.entry(self.error_code).or_insert(0);
        *count += 1;
        for topic in &self.topics {
            for partition in &topic.partitions {
                let count = counts.entry(partition.error_code).or_insert(0);
                *count += 1;
            }
        }
        counts
    }
}

/// Java `AlterShareGroupOffsetsRequest` helpers.
pub struct AlterShareGroupOffsetsRequest;

impl AlterShareGroupOffsetsRequest {
    /// Java `AlterShareGroupOffsetsRequest.getErrorResponse`.
    ///
    /// Sets the top-level `ErrorCode`. Responses stay empty. Request
    /// GroupId / Topics are not copied. `ErrorMessage` stays the JSON
    /// default (`null`). Official Java also sets the English
    /// `Errors.message` string. ThrottleTimeMs is JSON `0+` (JSON
    /// default `0`; [`AlteredShareGroupOffsets::new`] fills `0`).
    /// Official Java `getErrorResponse` sets `throttleTimeMs` from the
    /// argument. This is not [`AlteredShareGroupOffsets::error_counts`]
    /// / DescribeShareGroupOffsets `getErrorResponse` /
    /// DeleteShareGroupOffsets `getErrorResponse`.
    #[must_use]
    pub fn error_response(error_code: i16) -> AlteredShareGroupOffsets {
        AlteredShareGroupOffsets::new(error_code)
    }
}

/// AlterShareGroupOffsets v0 (flexible from v0; KIP-932).
///
/// Official Apache JSON (`apiKey: 91`, request `listeners: ["broker"]`,
/// `validVersions: "0"`, `flexibleVersions: "0+"`) and kafka-protocol
/// 0.18.0 (`AlterShareGroupOffsetsRequest` /
/// `AlterShareGroupOffsetsResponse`, `VERSIONS` min=0 max=0). This
/// crate targets v0, the version a client encodes (`VERSIONS.max`).
/// Request encode used `features = ["client"]`; response encode used
/// `broker`. Official listed errors
/// (`AlterShareGroupOffsetsResponse.json`):
/// `GROUP_AUTHORIZATION_FAILED`, `TOPIC_AUTHORIZATION_FAILED`,
/// `NOT_COORDINATOR` (16), `COORDINATOR_NOT_AVAILABLE`,
/// `COORDINATOR_LOAD_IN_PROGRESS`, `GROUP_ID_NOT_FOUND`,
/// `NON_EMPTY_GROUP`, `KAFKA_STORAGE_ERROR`, `INVALID_REQUEST`,
/// `UNKNOWN_SERVER_ERROR`.
/// Request: compact `GroupId`, compact `Topics` of `{TopicName,
/// compact Partitions of {PartitionIndex INT32, StartOffset INT64,
/// tagged}, tagged}`, tagged.
/// Response: `ThrottleTimeMs` INT32, `ErrorCode` INT16, compact
/// nullable `ErrorMessage`, compact `Responses` of `{TopicName,
/// TopicId UUID, compact Partitions of {PartitionIndex INT32,
/// ErrorCode INT16, compact nullable ErrorMessage, tagged}, tagged}`,
/// tagged.
/// **ErrorCode is top-level**, after throttle — not a first-group
/// field and not the first-partition code. Measured independently
/// from kafka-protocol 0.18.0 (`broker` encodes the response) on
/// leftover-empty fixture group `"g"` (empty Responses): the
/// top-level ErrorCode is the INT16 at **bytes 4–5**, after throttle
/// — not bytes 5–6 (ShareGroupDescribe / DescribeGroups first-group
/// first field), 7–8 (DeleteGroups after GroupId), 8–9
/// (DescribeShareGroupOffsets first-group after GroupId and Topics),
/// or 12–13 (DescribeProducers first partition). The leftover-empty
/// body is 9 bytes, so those later offsets are not present. First-
/// partition ErrorCode, when a leftover-empty topic `"t"` partition
/// `0` is present, is at **bytes 31–32** and is not the hop code.
/// Official Java `AlterShareGroupOffsetsHandler` looks up
/// `CoordinatorType.GROUP` (`FindCoordinator` `key_type=0`). Official
/// FindCoordinator JSON names SHARE (`key_type=2`) for the
/// share-state key `"groupId:topicId:partition"` (v6), which this
/// API does not use. Because `NOT_COORDINATOR` (16) is listed, this
/// is a share-group coordinator hop (group coordinator), not a
/// controller hop and not a partition-leader hop.
pub fn encode_alter_share_group_offsets_request(
    buf: &mut BytesMut,
    group_id: &str,
    topics: &[AlterShareGroupOffsetsTopic],
) -> crate::error::Result<()> {
    buf::put_compact_string(buf, Some(group_id))?;
    buf::put_array_len(buf, true, Some(topics.len()))?;
    for t in topics {
        buf::put_compact_string(buf, Some(&t.topic_name))?;
        buf::put_array_len(buf, true, Some(t.partitions.len()))?;
        for p in &t.partitions {
            buf.put_i32(p.partition_index);
            buf.put_i64(p.start_offset);
            buf::put_empty_tagged_fields(buf);
        }
        buf::put_empty_tagged_fields(buf);
    }
    buf::put_empty_tagged_fields(buf);
    Ok(())
}

/// Decode an AlterShareGroupOffsets request.
pub fn decode_alter_share_group_offsets_request<B: Buf>(
    buf: &mut B,
) -> Result<(String, Vec<AlterShareGroupOffsetsTopic>)> {
    let group_id = buf::get_compact_string(buf)?.unwrap_or_default();
    let n = buf::get_array_len(buf, true)?.unwrap_or(0);
    let mut topics = Vec::with_capacity(n);
    for _ in 0..n {
        let topic_name = buf::get_compact_string(buf)?.unwrap_or_default();
        let pn = buf::get_array_len(buf, true)?.unwrap_or(0);
        let mut partitions = Vec::with_capacity(pn);
        for _ in 0..pn {
            let partition_index = buf::get_i32(buf)?;
            let start_offset = buf::get_i64(buf)?;
            buf::skip_tagged_fields(buf)?;
            partitions.push(AlterShareGroupOffsetsPartition {
                partition_index,
                start_offset,
            });
        }
        buf::skip_tagged_fields(buf)?;
        topics.push(AlterShareGroupOffsetsTopic {
            topic_name,
            partitions,
        });
    }
    buf::skip_tagged_fields(buf)?;
    Ok((group_id, topics))
}

/// Encode an AlterShareGroupOffsets response.
///
/// ThrottleTimeMs is JSON `0+` (from [`AlteredShareGroupOffsets::throttle_time_ms`];
/// JSON default `0`).
pub fn encode_alter_share_group_offsets_response(
    buf: &mut BytesMut,
    resp: &AlteredShareGroupOffsets,
) -> crate::error::Result<()> {
    buf.put_i32(resp.throttle_time_ms);
    buf.put_i16(resp.error_code);
    buf::put_compact_string(buf, resp.error_message.as_deref())?;
    buf::put_array_len(buf, true, Some(resp.topics.len()))?;
    for t in &resp.topics {
        buf::put_compact_string(buf, Some(&t.topic_name))?;
        buf.extend_from_slice(&t.topic_id);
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

/// Decode an AlterShareGroupOffsets response.
///
/// ThrottleTimeMs is JSON `0+` (always on the wire).
pub fn decode_alter_share_group_offsets_response<B: Buf>(
    buf: &mut B,
) -> Result<AlteredShareGroupOffsets> {
    let throttle_time_ms = buf::get_i32(buf)?;
    let error_code = buf::get_i16(buf)?;
    let error_message = buf::get_compact_string(buf)?;
    let n = buf::get_array_len(buf, true)?.unwrap_or(0);
    let mut topics = Vec::with_capacity(n);
    for _ in 0..n {
        let topic_name = buf::get_compact_string(buf)?.unwrap_or_default();
        let topic_id = buf::get_uuid(buf)?;
        let pn = buf::get_array_len(buf, true)?.unwrap_or(0);
        let mut partitions = Vec::with_capacity(pn);
        for _ in 0..pn {
            let partition_index = buf::get_i32(buf)?;
            let error_code = buf::get_i16(buf)?;
            let error_message = buf::get_compact_string(buf)?;
            buf::skip_tagged_fields(buf)?;
            partitions.push(AlteredShareGroupOffsetsPartition {
                partition_index,
                error_code,
                error_message,
            });
        }
        buf::skip_tagged_fields(buf)?;
        topics.push(AlteredShareGroupOffsetsTopic {
            topic_name,
            topic_id,
            partitions,
        });
    }
    buf::skip_tagged_fields(buf)?;
    Ok(AlteredShareGroupOffsets {
        throttle_time_ms,
        error_code,
        error_message,
        topics,
    })
}

/// One requested topic in DeleteShareGroupOffsets (api 92).
///
/// Official request topics are topic names only — no partitions.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DeleteShareGroupOffsetsTopic {
    /// Topic name.
    pub topic_name: String,
}

impl DeleteShareGroupOffsetsTopic {
    /// Construct [`Self`].
    pub fn new(topic_name: impl Into<String>) -> Self {
        Self {
            topic_name: topic_name.into(),
        }
    }

    /// Topic name.
    #[must_use]
    pub fn topic_name(&self) -> &str {
        self.topic_name.as_str()
    }
}

/// One topic in a DeleteShareGroupOffsets (api 92) v0 response.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DeletedShareGroupOffsetsTopic {
    /// Topic name.
    pub topic_name: String,
    /// Topic id (UUID), or zeros.
    pub topic_id: [u8; 16],
    /// Kafka error code (`0` is success).
    pub error_code: i16,
    /// Broker error message, when present.
    pub error_message: Option<String>,
}

impl DeletedShareGroupOffsetsTopic {
    /// Topic name.
    #[must_use]
    pub fn topic_name(&self) -> &str {
        self.topic_name.as_str()
    }

    /// Topic id (UUID), or zeros.
    #[must_use]
    pub fn topic_id(&self) -> [u8; 16] {
        self.topic_id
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

/// DeleteShareGroupOffsets (api 92) v0 response body.
///
/// **ErrorCode is top-level**, after throttle — not a first-group field
/// and not the first-topic code. This API has a single GroupId on the
/// request and no Groups array on the response. Official request topics
/// have no partitions; the response ErrorCode after TopicName/TopicId
/// is topic-level, not partition-level.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DeletedShareGroupOffsets {
    /// DeleteShareGroupOffsets `ThrottleTimeMs` (JSON `0+`). JSON default is `0`.
    pub throttle_time_ms: i32,
    /// Kafka error code (`0` is success).
    pub error_code: i16,
    /// Broker error message, when present.
    pub error_message: Option<String>,
    /// Topics in this request or response.
    pub topics: Vec<DeletedShareGroupOffsetsTopic>,
}

impl DeletedShareGroupOffsets {
    /// Construct [`Self`].
    pub fn new(error_code: i16) -> Self {
        Self {
            throttle_time_ms: 0,
            error_code,
            error_message: None,
            topics: Vec::new(),
        }
    }

    /// DeleteShareGroupOffsets `ThrottleTimeMs` (JSON `0+`).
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
    pub fn topics(&self) -> &[DeletedShareGroupOffsetsTopic] {
        &self.topics
    }

    /// Java `DeleteShareGroupOffsetsResponse.errorCounts`.
    ///
    /// Counts the top-level `errorCode` (including `NONE`) plus each
    /// topic-level code (including `NONE`). There is no partition
    /// `errorCode`. Java `DeleteShareGroupOffsetsResponse` has no
    /// `error()` helper. This is not AlterShareGroupOffsets /
    /// DescribeShareGroupOffsets / OffsetDelete / DeleteTopics
    /// `errorCounts`.
    #[must_use]
    pub fn error_counts(&self) -> HashMap<i16, i32> {
        let mut counts = HashMap::new();
        let count = counts.entry(self.error_code).or_insert(0);
        *count += 1;
        for topic in &self.topics {
            let count = counts.entry(topic.error_code).or_insert(0);
            *count += 1;
        }
        counts
    }
}

/// Java `DeleteShareGroupOffsetsRequest` helpers.
pub struct DeleteShareGroupOffsetsRequest;

impl DeleteShareGroupOffsetsRequest {
    /// Java `DeleteShareGroupOffsetsRequest.getErrorResponse`.
    ///
    /// Sets the top-level `ErrorCode`. Responses stay empty. Request
    /// GroupId / Topics are not copied. `ErrorMessage` stays the JSON
    /// default (`null`). Official Java also sets the English
    /// `Errors.message` string. ThrottleTimeMs is JSON `0+` (JSON
    /// default `0`; [`DeletedShareGroupOffsets::new`] fills `0`).
    /// Official Java `getErrorResponse` sets `throttleTimeMs` from the
    /// argument. This is not [`DeletedShareGroupOffsets::error_counts`]
    /// / `getErrorDeleteResponseData` / AlterShareGroupOffsets
    /// `getErrorResponse`.
    #[must_use]
    pub fn error_response(error_code: i16) -> DeletedShareGroupOffsets {
        DeletedShareGroupOffsets::new(error_code)
    }
}

/// DeleteShareGroupOffsets v0 (flexible from v0; KIP-932).
///
/// Official Apache JSON (`apiKey: 92`, request `listeners: ["broker"]`,
/// `validVersions: "0"`, `flexibleVersions: "0+"`) and kafka-protocol
/// 0.18.0 (`DeleteShareGroupOffsetsRequest` /
/// `DeleteShareGroupOffsetsResponse`, `VERSIONS` min=0 max=0). This
/// crate targets v0, the version a client encodes (`VERSIONS.max`).
/// Request encode used `features = ["client"]`; response encode used
/// `broker`. Official listed errors
/// (`DeleteShareGroupOffsetsResponse.json`):
/// `GROUP_AUTHORIZATION_FAILED`, `TOPIC_AUTHORIZATION_FAILED`,
/// `NOT_COORDINATOR` (16), `COORDINATOR_NOT_AVAILABLE`,
/// `COORDINATOR_LOAD_IN_PROGRESS`, `GROUP_ID_NOT_FOUND`,
/// `NON_EMPTY_GROUP`, `KAFKA_STORAGE_ERROR`, `INVALID_REQUEST`,
/// `UNKNOWN_SERVER_ERROR`, `UNKNOWN_TOPIC_OR_PARTITION`.
/// Request: compact `GroupId`, compact `Topics` of `{TopicName,
/// tagged}`, tagged. No partitions on the request.
/// Response: `ThrottleTimeMs` INT32, `ErrorCode` INT16, compact
/// nullable `ErrorMessage`, compact `Responses` of `{TopicName,
/// TopicId UUID, ErrorCode INT16, compact nullable ErrorMessage,
/// tagged}`, tagged.
/// **ErrorCode is top-level**, after throttle — not a first-group
/// field and not the first-topic code. Measured independently
/// from kafka-protocol 0.18.0 (`broker` encodes the response) on
/// leftover-empty fixture group `"g"` (empty Responses): the
/// top-level ErrorCode is the INT16 at **bytes 4–5**, after throttle
/// — not bytes 5–6 (ShareGroupDescribe / DescribeGroups first-group
/// first field), 7–8 (DeleteGroups after GroupId), 8–9
/// (DescribeShareGroupOffsets first-group after GroupId and Topics),
/// or 12–13 (DescribeProducers first partition). The leftover-empty
/// body is 9 bytes, so those later offsets are not present. First-
/// topic ErrorCode, when a leftover-empty topic `"t"` is present, is
/// at **bytes 26–27** and is not the hop code. This API has no
/// first-partition ErrorCode (official request topics are names only).
/// Official Java `DeleteShareGroupOffsetsHandler` looks up
/// `CoordinatorType.GROUP` (`FindCoordinator` `key_type=0`). Official
/// FindCoordinator JSON names SHARE (`key_type=2`) for the
/// share-state key `"groupId:topicId:partition"` (v6), which this
/// API does not use. Because `NOT_COORDINATOR` (16) is listed, this
/// is a share-group coordinator hop (group coordinator), not a
/// controller hop and not a partition-leader hop.
pub fn encode_delete_share_group_offsets_request(
    buf: &mut BytesMut,
    group_id: &str,
    topics: &[DeleteShareGroupOffsetsTopic],
) -> crate::error::Result<()> {
    buf::put_compact_string(buf, Some(group_id))?;
    buf::put_array_len(buf, true, Some(topics.len()))?;
    for t in topics {
        buf::put_compact_string(buf, Some(&t.topic_name))?;
        buf::put_empty_tagged_fields(buf);
    }
    buf::put_empty_tagged_fields(buf);
    Ok(())
}

/// Decode a DeleteShareGroupOffsets request.
pub fn decode_delete_share_group_offsets_request<B: Buf>(
    buf: &mut B,
) -> Result<(String, Vec<DeleteShareGroupOffsetsTopic>)> {
    let group_id = buf::get_compact_string(buf)?.unwrap_or_default();
    let n = buf::get_array_len(buf, true)?.unwrap_or(0);
    let mut topics = Vec::with_capacity(n);
    for _ in 0..n {
        let topic_name = buf::get_compact_string(buf)?.unwrap_or_default();
        buf::skip_tagged_fields(buf)?;
        topics.push(DeleteShareGroupOffsetsTopic { topic_name });
    }
    buf::skip_tagged_fields(buf)?;
    Ok((group_id, topics))
}

/// Encode a DeleteShareGroupOffsets response.
///
/// ThrottleTimeMs is JSON `0+` (from [`DeletedShareGroupOffsets::throttle_time_ms`];
/// JSON default `0`).
pub fn encode_delete_share_group_offsets_response(
    buf: &mut BytesMut,
    resp: &DeletedShareGroupOffsets,
) -> crate::error::Result<()> {
    buf.put_i32(resp.throttle_time_ms);
    buf.put_i16(resp.error_code);
    buf::put_compact_string(buf, resp.error_message.as_deref())?;
    buf::put_array_len(buf, true, Some(resp.topics.len()))?;
    for t in &resp.topics {
        buf::put_compact_string(buf, Some(&t.topic_name))?;
        buf.extend_from_slice(&t.topic_id);
        buf.put_i16(t.error_code);
        buf::put_compact_string(buf, t.error_message.as_deref())?;
        buf::put_empty_tagged_fields(buf);
    }
    buf::put_empty_tagged_fields(buf);
    Ok(())
}

/// Decode a DeleteShareGroupOffsets response.
///
/// ThrottleTimeMs is JSON `0+` (always on the wire).
pub fn decode_delete_share_group_offsets_response<B: Buf>(
    buf: &mut B,
) -> Result<DeletedShareGroupOffsets> {
    let throttle_time_ms = buf::get_i32(buf)?;
    let error_code = buf::get_i16(buf)?;
    let error_message = buf::get_compact_string(buf)?;
    let n = buf::get_array_len(buf, true)?.unwrap_or(0);
    let mut topics = Vec::with_capacity(n);
    for _ in 0..n {
        let topic_name = buf::get_compact_string(buf)?.unwrap_or_default();
        let topic_id = buf::get_uuid(buf)?;
        let error_code = buf::get_i16(buf)?;
        let error_message = buf::get_compact_string(buf)?;
        buf::skip_tagged_fields(buf)?;
        topics.push(DeletedShareGroupOffsetsTopic {
            topic_name,
            topic_id,
            error_code,
            error_message,
        });
    }
    buf::skip_tagged_fields(buf)?;
    Ok(DeletedShareGroupOffsets {
        throttle_time_ms,
        error_code,
        error_message,
        topics,
    })
}

#[cfg(test)]
mod tests;
