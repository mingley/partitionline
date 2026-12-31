//! OffsetCommit codec.

use super::offset_fetch::FetchedOffset;
use super::{merge_named_topics, remember_topic};
use crate::error::{Error, Result};
use crate::protocol::buf;
use crate::protocol::records::RecordBatch;
use bytes::{Buf, BufMut, BytesMut};
use std::collections::HashMap;

/// One partition in OffsetCommit v2–v9 / OffsetFetch v5.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OffsetPartition {
    /// Partition index.
    pub partition: i32,
    /// Committed offset.
    pub offset: i64,
    /// Leader epoch, or [`RecordBatch::NO_PARTITION_LEADER_EPOCH`].
    pub leader_epoch: i32,
    /// Commit metadata string ([`FetchedOffset::NO_METADATA`] when empty).
    pub metadata: String,
}

impl OffsetPartition {
    /// Offset and partition with unknown epoch and
    /// [`FetchedOffset::NO_METADATA`].
    #[must_use]
    pub fn new(partition: i32, offset: i64) -> Self {
        Self {
            partition,
            offset,
            leader_epoch: RecordBatch::NO_PARTITION_LEADER_EPOCH,
            metadata: FetchedOffset::NO_METADATA.into(),
        }
    }
}

/// Topic + partitions for OffsetCommit v2–v9.
///
/// [`Self::error_result`] is Java `OffsetCommitRequest.getErrorResponse` one
/// topic.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OffsetTopic {
    /// Topic name.
    pub topic: String,
    /// Partitions to commit.
    pub partitions: Vec<OffsetPartition>,
}

impl OffsetTopic {
    /// Java `OffsetCommitRequest.getErrorResponse` one topic.
    ///
    /// Copies `Name` and each `PartitionIndex`. Nested body is
    /// PartitionIndex + ErrorCode (no English message). Committed
    /// offset / metadata / leader epoch stay on the request. Throttle
    /// on the response is the JSON default (`0`).
    #[must_use]
    pub fn error_result(&self, error_code: i16) -> OffsetCommitResponseTopic {
        OffsetCommitResponseTopic {
            topic: self.topic.clone(),
            partitions: self
                .partitions
                .iter()
                .map(|p| OffsetCommitResponsePartition::error(p.partition, error_code))
                .collect(),
        }
    }

    /// Java `OffsetCommitRequest.getErrorResponse` Topics.
    ///
    /// Maps each request topic through [`Self::error_result`].
    #[must_use]
    pub fn error_results(topics: &[Self], error_code: i16) -> Vec<OffsetCommitResponseTopic> {
        topics
            .iter()
            .map(|topic| topic.error_result(error_code))
            .collect()
    }
}

/// One partition in an OffsetCommit v2–v9 response.
///
/// [`Self::error`] is Java `OffsetCommitRequest.getErrorResponse` partition
/// body (PartitionIndex + ErrorCode).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OffsetCommitResponsePartition {
    /// Partition index.
    pub partition: i32,
    /// Kafka error code (`0` is success).
    pub error_code: i16,
}

impl OffsetCommitResponsePartition {
    /// Java `OffsetCommitRequest.getErrorResponse` partition body.
    ///
    /// Sets `PartitionIndex` and `ErrorCode`. The nested body has no
    /// error message field.
    #[must_use]
    pub fn error(partition: i32, error_code: i16) -> Self {
        Self {
            partition,
            error_code,
        }
    }

    /// Java `OffsetCommitResponsePartition.partitionIndex`.
    #[must_use]
    pub fn partition(&self) -> i32 {
        self.partition
    }

    /// Per-partition error code (`0` is success).
    #[must_use]
    pub fn error_code(&self) -> i16 {
        self.error_code
    }
}

/// One topic in an OffsetCommit v2–v9 response.
///
/// [`OffsetTopic::error_result`] is Java
/// `OffsetCommitRequest.getErrorResponse` one topic.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OffsetCommitResponseTopic {
    /// Topic name (Java `Name`).
    pub topic: String,
    /// Per-partition results.
    pub partitions: Vec<OffsetCommitResponsePartition>,
}

impl OffsetCommitResponseTopic {
    /// Java `OffsetCommitResponseTopic.name`.
    #[must_use]
    pub fn topic(&self) -> &str {
        self.topic.as_str()
    }

    /// Java `OffsetCommitResponseTopic.partitions`.
    #[must_use]
    pub fn partitions(&self) -> &[OffsetCommitResponsePartition] {
        &self.partitions
    }
}

/// `true` when OffsetCommit `version` is flexible (v8+).
///
/// v2–v7 are classic. v8–v9 are compact strings/arrays plus tagged fields on
/// partitions / topics / top-level (Apache JSON `flexibleVersions: "8+"`). v5
/// drops retention. v6 CommittedLeaderEpoch. v7 GroupInstanceId. v9 is KIP-848
/// error codes with the same layout as v8. This crate speaks 2–9. v0–v1 and
/// v10+ are not spoken.
fn offset_commit_flexible(version: i16) -> Result<bool> {
    match version {
        2..=7 => Ok(false),
        8..=9 => Ok(true),
        other => Err(Error::protocol(format!(
            "OffsetCommit version {other} is not implemented"
        ))),
    }
}

/// Java `OffsetCommitRequest.DEFAULT_GENERATION_ID`.
pub const DEFAULT_GENERATION_ID: i32 = -1;

/// Java `OffsetCommitRequest.DEFAULT_MEMBER_ID`.
pub const DEFAULT_MEMBER_ID: &str = "";

/// Java `OffsetCommitRequest.DEFAULT_RETENTION_TIME` (v2–v4 RetentionTimeMs).
pub const DEFAULT_RETENTION_TIME: i64 = -1;

/// Java `OffsetCommitRequest` helpers.
pub struct OffsetCommitRequest;

impl OffsetCommitRequest {
    /// Java `OffsetCommitRequest.offsets`.
    ///
    /// Each `(topic, partition)` maps to that committed offset. A later
    /// partition overwrites an earlier one for the same pair (Java
    /// `HashMap.put`).
    #[must_use]
    pub fn offsets(topics: &[OffsetTopic]) -> HashMap<(String, i32), i64> {
        let mut scratch: HashMap<&str, HashMap<i32, i64>> = HashMap::new();
        for topic in topics {
            let parts = scratch.entry(topic.topic.as_str()).or_default();
            for partition in &topic.partitions {
                let _prev = parts.insert(partition.partition, partition.offset);
            }
        }
        let mut offsets = HashMap::new();
        for (topic, parts) in scratch {
            for (partition, offset) in parts {
                let _prev = offsets.insert((topic.to_owned(), partition), offset);
            }
        }
        offsets
    }

    /// Java `OffsetCommitRequest.Builder.build`.
    ///
    /// A present `group.instance.id` below v7 is
    /// `UnsupportedVersionException` (Java `!= null`, so empty is still
    /// present). Encode still omits the field on those versions; this is
    /// the Builder check.
    pub fn build(version: i16, group_instance_id: Option<&str>) -> Result<()> {
        if group_instance_id.is_some() && version < 7 {
            return Err(Error::Unsupported(format!(
                "The broker offset commit protocol version {version} does not support usage of config group.instance.id."
            )));
        }
        Ok(())
    }

    /// Java `OffsetCommitRequest.getErrorResponse`.
    ///
    /// Each topic name and partition index is written from the caller
    /// with `error_code` (Java `getErrorResponse(data, error)`). Committed
    /// offsets, metadata, and leader epochs are not written.
    /// ThrottleTimeMs is written on v3+ from `throttle_time_ms`. Below v3
    /// the field is omitted even when that value is non-zero. Decode fills
    /// `0`.
    pub fn error_response(
        buf: &mut BytesMut,
        version: i16,
        topics: &[OffsetTopic],
        error_code: i16,
        throttle_time_ms: i32,
    ) -> crate::error::Result<()> {
        encode_offset_commit_error_response(buf, version, topics, error_code, throttle_time_ms)
    }
}

/// Java `OffsetCommitResponse` helpers.
pub struct OffsetCommitResponse;

impl OffsetCommitResponse {
    /// Java `OffsetCommitResponse.shouldClientThrottle`.
    #[must_use]
    pub const fn should_client_throttle(version: i16) -> bool {
        version >= 4
    }

    /// Java `OffsetCommitResponse.errorCounts`.
    ///
    /// Counts partition-level error codes (including `NONE`).
    #[must_use]
    pub fn error_counts(topics: &[OffsetCommitResponseTopic]) -> HashMap<i16, i32> {
        let mut counts = HashMap::new();
        for topic in topics {
            for partition in &topic.partitions {
                let count = counts.entry(partition.error_code).or_insert(0);
                *count += 1;
            }
        }
        counts
    }

    /// Java `OffsetCommitResponse(int, Map)` Topics.
    ///
    /// Groups `(topic, partition, error)` by name. A later entry for the
    /// same topic appends (Java `HashMap.getOrDefault` then
    /// `partitions().add`). Topic order is first-seen (Java
    /// `HashMap.values` order is unspecified). The Java map key is
    /// `TopicPartition`; grouping uses only the name. Duplicate
    /// partitions for the same pair are kept (`ArrayList`). Throttle is
    /// the JSON default (`0`) on v3+ (omitted on v2).
    /// [`Self::encode_from_errors`] writes the Java `requestThrottleMs`
    /// argument.
    #[must_use]
    pub fn from_errors<'a, I>(response_data: I) -> Vec<OffsetCommitResponseTopic>
    where
        I: IntoIterator<Item = (&'a str, i32, i16)>,
    {
        let mut groups: Vec<(String, Vec<OffsetCommitResponsePartition>)> = Vec::new();
        let mut slots = HashMap::new();
        for (topic, partition, error_code) in response_data {
            remember_topic(
                &mut groups,
                &mut slots,
                topic,
                OffsetCommitResponsePartition {
                    partition,
                    error_code,
                },
            );
        }
        groups
            .into_iter()
            .map(|(topic, partitions)| OffsetCommitResponseTopic { topic, partitions })
            .collect()
    }

    /// Java `OffsetCommitResponse(int, Map)` encode.
    ///
    /// Topics are grouped from the caller's names. A topic that owns
    /// several partitions is written once. ThrottleTimeMs is written on
    /// v3+ from `throttle_time_ms`. Below v3 the field is omitted even
    /// when that value is non-zero. Decode fills `0`. Convenience
    /// [`encode_offset_commit_topics_response`] still writes throttle
    /// `0`. This crate speaks 2–9. This is not [`Self::from_errors`] /
    /// [`Self::add_partition`] / [`Self::merge`] / getErrorResponse.
    pub fn encode_from_errors<'a, I>(
        buf: &mut BytesMut,
        version: i16,
        response_data: I,
        throttle_time_ms: i32,
    ) -> crate::error::Result<()>
    where
        I: IntoIterator<Item = (&'a str, i32, i16)>,
    {
        let flexible = offset_commit_flexible(version)?;
        let mut groups: Vec<(&str, Vec<(i32, i16)>)> = Vec::new();
        let mut slots: HashMap<&str, usize> = HashMap::new();
        for (topic, partition, error_code) in response_data {
            if let Some(&slot) = slots.get(topic) {
                if let Some((_, parts)) = groups.get_mut(slot) {
                    parts.push((partition, error_code));
                    continue;
                }
            }
            let slot = groups.len();
            let _ = slots.insert(topic, slot);
            groups.push((topic, vec![(partition, error_code)]));
        }
        if version >= 3 {
            buf.put_i32(throttle_time_ms);
        }
        buf::put_array_len(buf, flexible, Some(groups.len()))?;
        for (topic, parts) in &groups {
            buf::put_string(buf, flexible, Some(topic))?;
            buf::put_array_len(buf, flexible, Some(parts.len()))?;
            for (partition, error_code) in parts {
                buf.put_i32(*partition);
                buf.put_i16(*error_code);
                if flexible {
                    buf::put_empty_tagged_fields(buf);
                }
            }
            if flexible {
                buf::put_empty_tagged_fields(buf);
            }
        }
        if flexible {
            buf::put_empty_tagged_fields(buf);
        }
        Ok(())
    }

    /// Java `OffsetCommitResponse.Builder.addPartition`.
    ///
    /// Finds or creates the topic by name (first-seen order) and appends
    /// a partition (`ArrayList`; duplicates are kept). Same-name later
    /// calls append to that topic even when another topic sits between.
    /// [`Self::from_errors`] is a batch of this helper. Encode still
    /// writes independently. This crate speaks 2–9. This is not
    /// [`Self::from_errors`] / [`Self::encode_from_errors`] /
    /// [`Self::merge`] / getErrorResponse.
    #[must_use]
    pub fn add_partition(
        topics: &[OffsetCommitResponseTopic],
        topic_name: &str,
        partition_index: i32,
        error_code: i16,
    ) -> Vec<OffsetCommitResponseTopic> {
        let mut out = topics.to_vec();
        if let Some(existing) = out.iter_mut().find(|topic| topic.topic == topic_name) {
            existing
                .partitions
                .push(OffsetCommitResponsePartition::error(
                    partition_index,
                    error_code,
                ));
        } else {
            out.push(OffsetCommitResponseTopic {
                topic: topic_name.to_string(),
                partitions: vec![OffsetCommitResponsePartition::error(
                    partition_index,
                    error_code,
                )],
            });
        }
        out
    }

    /// Java `OffsetCommitResponse.Builder.addPartitions`.
    ///
    /// Finds or creates the topic by name (first-seen order), then
    /// appends each partition with a shared error code (`ArrayList`;
    /// duplicates are kept). An empty partition list still creates the
    /// topic (Java `getOrCreateTopic` before `forEach`). `partitions`
    /// is Java `List` after the partition-index function. Encode still
    /// writes independently. This crate speaks 2–9. This is not
    /// [`Self::add_partition`] / [`Self::from_errors`] / [`Self::merge`].
    #[must_use]
    pub fn add_partitions(
        topics: &[OffsetCommitResponseTopic],
        topic_name: &str,
        partitions: &[i32],
        error_code: i16,
    ) -> Vec<OffsetCommitResponseTopic> {
        let mut out = topics.to_vec();
        let added = partitions.iter().copied().map(|partition_index| {
            OffsetCommitResponsePartition::error(partition_index, error_code)
        });
        if let Some(existing) = out.iter_mut().find(|topic| topic.topic == topic_name) {
            existing.partitions.extend(added);
        } else {
            out.push(OffsetCommitResponseTopic {
                topic: topic_name.to_string(),
                partitions: added.collect(),
            });
        }
        out
    }

    /// Java `OffsetCommitResponse.Builder.merge`.
    ///
    /// If `current` has no topics, the result is `new_topics`. Otherwise
    /// new topics are appended and partitions of an existing topic are
    /// appended to that topic. Java does not check for overlapping
    /// partitions. Topic order is first-seen.
    #[must_use]
    pub fn merge(
        current: &[OffsetCommitResponseTopic],
        new_topics: &[OffsetCommitResponseTopic],
    ) -> Vec<OffsetCommitResponseTopic> {
        merge_named_topics(
            current,
            new_topics,
            |topic| topic.topic.as_str(),
            |existing, new_topic| {
                existing
                    .partitions
                    .extend(new_topic.partitions.iter().cloned());
            },
        )
    }
}

/// Encode OffsetCommit v2–v9.
///
/// Kafka 4.0 JSON: `validVersions: "2-9"`, `flexibleVersions: "8+"`.
/// v2–v4 send `retention_time_ms` after MemberId. v5 omits retention even
/// when the body has a non-default value; decode fills
/// [`DEFAULT_RETENTION_TIME`]. v6 CommittedLeaderEpoch. v7
/// GroupInstanceId. Below v7 GroupInstanceId is omitted even when the
/// body has an instance id; decode fills `None`. v8 flexible. v9 matches
/// v8. GenerationIdOrMemberEpoch is JSON `1+` (INT32 after GroupId;
/// decode returns it last; JSON default `-1`). This crate speaks 2–9.
/// v0–v1 and v10+ are not spoken.
#[expect(
    clippy::too_many_arguments,
    reason = "OffsetCommit request body needs version, group, generation, member, instance, retention, and topics together"
)]
pub fn encode_offset_commit_request(
    buf: &mut BytesMut,
    version: i16,
    group_id: &str,
    generation_id: i32,
    member_id: &str,
    group_instance_id: Option<&str>,
    retention_time_ms: i64,
    topics: &[OffsetTopic],
) -> crate::error::Result<()> {
    let flexible = offset_commit_flexible(version)?;
    buf::put_string(buf, flexible, Some(group_id))?;
    buf.put_i32(generation_id);
    buf::put_string(buf, flexible, Some(member_id))?;
    if version >= 7 {
        buf::put_string(buf, flexible, group_instance_id)?;
    }
    if (2..=4).contains(&version) {
        buf.put_i64(retention_time_ms);
    }
    buf::put_array_len(buf, flexible, Some(topics.len()))?;
    for topic in topics {
        buf::put_string(buf, flexible, Some(&topic.topic))?;
        let partitions = &topic.partitions;
        buf::put_array_len(buf, flexible, Some(partitions.len()))?;
        for partition in partitions {
            buf.put_i32(partition.partition);
            buf.put_i64(partition.offset);
            if version >= 6 {
                buf.put_i32(partition.leader_epoch);
            }
            let metadata = partition.metadata.as_str();
            let meta = if metadata.is_empty() {
                None
            } else {
                Some(metadata)
            };
            buf::put_string(buf, flexible, meta)?;
            if flexible {
                buf::put_empty_tagged_fields(buf);
            }
        }
        if flexible {
            buf::put_empty_tagged_fields(buf);
        }
    }
    if flexible {
        buf::put_empty_tagged_fields(buf);
    }
    Ok(())
}

/// Decode OffsetCommit: `(group_id, member_id, topics, retention_time_ms,
/// group_instance_id, generation_id)`.
///
/// GenerationIdOrMemberEpoch is JSON `1+` (always on the wire for spoken
/// versions; last). Decode below v6 fills
/// [`RecordBatch::NO_PARTITION_LEADER_EPOCH`] for omitted
/// `CommittedLeaderEpoch`. RetentionTimeMs is omitted outside v2–v4;
/// decode fills [`DEFAULT_RETENTION_TIME`]. Below v7 GroupInstanceId is
/// omitted; decode fills `None`.
#[expect(
    clippy::type_complexity,
    reason = "OffsetCommit decode returns group, member, topics, retention, instance, and generation together"
)]
pub fn decode_offset_commit_request<B: Buf>(
    buf: &mut B,
    version: i16,
) -> Result<(String, String, Vec<OffsetTopic>, i64, Option<String>, i32)> {
    let flexible = offset_commit_flexible(version)?;
    let group = buf::get_string(buf, flexible)?.unwrap_or_default();
    let generation_id = buf::get_i32(buf)?;
    let member = buf::get_string(buf, flexible)?.unwrap_or_default();
    let inst = if version >= 7 {
        buf::get_string(buf, flexible)?
    } else {
        None
    };
    let retention_time_ms = if (2..=4).contains(&version) {
        buf::get_i64(buf)?
    } else {
        DEFAULT_RETENTION_TIME
    };
    let tn = buf::get_array_len(buf, flexible)?.unwrap_or(0);
    let mut topics = Vec::with_capacity(tn);
    for _ in 0..tn {
        let topic = buf::get_string(buf, flexible)?.unwrap_or_default();
        let pn = buf::get_array_len(buf, flexible)?.unwrap_or(0);
        let mut partitions = Vec::with_capacity(pn);
        for _ in 0..pn {
            let partition = buf::get_i32(buf)?;
            let offset = buf::get_i64(buf)?;
            let leader_epoch = if version >= 6 {
                buf::get_i32(buf)?
            } else {
                RecordBatch::NO_PARTITION_LEADER_EPOCH
            };
            let metadata = buf::get_string(buf, flexible)?.unwrap_or_default();
            if flexible {
                buf::skip_tagged_fields(buf)?;
            }
            partitions.push(OffsetPartition {
                partition,
                offset,
                leader_epoch,
                metadata,
            });
        }
        if flexible {
            buf::skip_tagged_fields(buf)?;
        }
        topics.push(OffsetTopic { topic, partitions });
    }
    if flexible {
        buf::skip_tagged_fields(buf)?;
    }
    Ok((
        group,
        member,
        topics,
        retention_time_ms,
        inst,
        generation_id,
    ))
}

/// Encode OffsetCommit v2–v9. Throttle is `0` on v3+.
///
/// Applies `error` on every request partition. Topic names and partition
/// indexes are written from the caller. Throttle is `0` on v3+.
pub fn encode_offset_commit_response(
    buf: &mut BytesMut,
    version: i16,
    topics: &[OffsetTopic],
    error: i16,
) -> crate::error::Result<()> {
    encode_offset_commit_error_response(buf, version, topics, error, 0)
}

/// Encode OffsetCommit v2–v9 from response Topics.
///
/// Throttle is the JSON default (`0`) on v3+. Nested body is
/// PartitionIndex + ErrorCode.
pub fn encode_offset_commit_topics_response(
    buf: &mut BytesMut,
    version: i16,
    topics: &[OffsetCommitResponseTopic],
) -> crate::error::Result<()> {
    encode_offset_commit_topics_response_with_throttle(buf, version, topics, 0)
}

/// Encode OffsetCommit v2–v9 with ThrottleTimeMs.
///
/// Below v3 ThrottleTimeMs is omitted even when the body has a non-zero
/// value. Decode fills `0`. Nested body is PartitionIndex + ErrorCode.
/// v8+ is flexible.
pub fn encode_offset_commit_topics_response_with_throttle(
    buf: &mut BytesMut,
    version: i16,
    topics: &[OffsetCommitResponseTopic],
    throttle_time_ms: i32,
) -> crate::error::Result<()> {
    let flexible = offset_commit_flexible(version)?;
    if version >= 3 {
        buf.put_i32(throttle_time_ms);
    }
    buf::put_array_len(buf, flexible, Some(topics.len()))?;
    for t in topics {
        buf::put_string(buf, flexible, Some(&t.topic))?;
        buf::put_array_len(buf, flexible, Some(t.partitions.len()))?;
        for p in &t.partitions {
            buf.put_i32(p.partition);
            buf.put_i16(p.error_code);
            if flexible {
                buf::put_empty_tagged_fields(buf);
            }
        }
        if flexible {
            buf::put_empty_tagged_fields(buf);
        }
    }
    if flexible {
        buf::put_empty_tagged_fields(buf);
    }
    Ok(())
}

/// OffsetCommit error body written from the request topics.
///
/// The bytes match [`OffsetTopic::error_result`]: partition index and
/// error code. Offsets, metadata, and leader epochs are omitted.
fn encode_offset_commit_error_response(
    buf: &mut BytesMut,
    version: i16,
    topics: &[OffsetTopic],
    error_code: i16,
    throttle_time_ms: i32,
) -> Result<()> {
    let flexible = offset_commit_flexible(version)?;
    if version >= 3 {
        buf.put_i32(throttle_time_ms);
    }
    buf::put_array_len(buf, flexible, Some(topics.len()))?;
    for topic in topics {
        write_offset_commit_error_topic(buf, flexible, topic, error_code)?;
    }
    if flexible {
        buf::put_empty_tagged_fields(buf);
    }
    Ok(())
}

fn write_offset_commit_error_topic(
    buf: &mut BytesMut,
    flexible: bool,
    topic: &OffsetTopic,
    error_code: i16,
) -> Result<()> {
    buf::put_string(buf, flexible, Some(&topic.topic))?;
    buf::put_array_len(buf, flexible, Some(topic.partitions.len()))?;
    for partition in &topic.partitions {
        write_offset_commit_error_partition(buf, flexible, partition.partition, error_code)?;
    }
    if flexible {
        buf::put_empty_tagged_fields(buf);
    }
    Ok(())
}

fn write_offset_commit_error_partition(
    buf: &mut BytesMut,
    flexible: bool,
    partition: i32,
    error_code: i16,
) -> Result<()> {
    buf.put_i32(partition);
    buf.put_i16(error_code);
    if flexible {
        buf::put_empty_tagged_fields(buf);
    }
    Ok(())
}

/// Decode OffsetCommit: first non-zero partition error, or `0`.
/// Throttle is v3+.
pub fn decode_offset_commit_response<B: Buf>(buf: &mut B, version: i16) -> Result<i16> {
    let (topics, ..) = decode_offset_commit_topics_response(buf, version)?;
    let mut first_err = 0i16;
    for t in &topics {
        for p in &t.partitions {
            if first_err == 0 && p.error_code != 0 {
                first_err = p.error_code;
            }
        }
    }
    Ok(first_err)
}

/// Decode OffsetCommit: `(topics, throttle_time_ms)`.
///
/// Below v3 ThrottleTimeMs is omitted; decode fills `0`.
pub fn decode_offset_commit_topics_response<B: Buf>(
    buf: &mut B,
    version: i16,
) -> Result<(Vec<OffsetCommitResponseTopic>, i32)> {
    let flexible = offset_commit_flexible(version)?;
    let throttle_time_ms = if version >= 3 { buf::get_i32(buf)? } else { 0 };
    let n = buf::get_array_len(buf, flexible)?.unwrap_or(0);
    let mut topics = Vec::with_capacity(n);
    for _ in 0..n {
        let topic = buf::get_string(buf, flexible)?.unwrap_or_default();
        let pn = buf::get_array_len(buf, flexible)?.unwrap_or(0);
        let mut partitions = Vec::with_capacity(pn);
        for _ in 0..pn {
            let partition = buf::get_i32(buf)?;
            let error_code = buf::get_i16(buf)?;
            if flexible {
                buf::skip_tagged_fields(buf)?;
            }
            partitions.push(OffsetCommitResponsePartition {
                partition,
                error_code,
            });
        }
        if flexible {
            buf::skip_tagged_fields(buf)?;
        }
        topics.push(OffsetCommitResponseTopic { topic, partitions });
    }
    if flexible {
        buf::skip_tagged_fields(buf)?;
    }
    Ok((topics, throttle_time_ms))
}

#[cfg(test)]
mod tests;
