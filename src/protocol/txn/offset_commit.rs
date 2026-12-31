//! TxnOffsetCommit codec.

use super::remember_topic;
use crate::error::{Error, Result};
use crate::protocol::buf;
use crate::protocol::group::JoinGroupRequest;
use crate::protocol::records::RecordBatch;
use bytes::{Buf, BufMut, BytesMut};
use std::collections::HashMap;
use std::fmt;

/// Java `TxnOffsetCommitRequest` version helpers (KIP-890 transaction V2).
pub struct TxnOffsetCommitRequest;

impl TxnOffsetCommitRequest {
    /// Java `TxnOffsetCommitRequest.LAST_STABLE_VERSION_BEFORE_TRANSACTION_V2`.
    pub const LAST_STABLE_VERSION_BEFORE_TRANSACTION_V2: i16 = 4;

    /// Java `TxnOffsetCommitRequest.offsets`.
    ///
    /// Each `(topic, partition)` maps to that [`TxnOffsetPartition`]
    /// (Java `CommittedOffset`). A later partition overwrites an earlier
    /// one for the same pair (Java `HashMap.put`).
    #[must_use]
    pub fn offsets(topics: &[TxnOffsetTopic]) -> HashMap<(String, i32), TxnOffsetPartition> {
        let mut scratch: HashMap<&str, HashMap<i32, &TxnOffsetPartition>> = HashMap::new();
        for topic in topics {
            let parts = scratch.entry(topic.topic.as_str()).or_default();
            for partition in &topic.partitions {
                let _prev = parts.insert(partition.partition, partition);
            }
        }
        let mut offset_map = HashMap::new();
        for (topic, parts) in scratch {
            for (partition, value) in parts {
                let _prev = offset_map.insert((topic.to_owned(), partition), value.clone());
            }
        }
        offset_map
    }

    /// Java `TxnOffsetCommitRequest.getTopics`.
    ///
    /// Groups `(topic, CommittedOffset body)` by name. A later entry
    /// for the same topic appends (Java `HashMap.getOrDefault` then
    /// `partitions.add`). Topic order is first-seen (Java
    /// `HashMap.entrySet` order is unspecified). The Java map key is
    /// `TopicPartition`; grouping uses only the name. The partition
    /// index on the body is kept as-is. Duplicate partitions for the
    /// same pair are kept (`ArrayList`).
    #[must_use]
    pub fn from_offsets<'a, I>(pending_txn_offset_commits: I) -> Vec<TxnOffsetTopic>
    where
        I: IntoIterator<Item = (&'a str, TxnOffsetPartition)>,
    {
        let mut groups: Vec<(String, Vec<TxnOffsetPartition>)> = Vec::new();
        let mut slots = HashMap::new();
        for (topic, partition) in pending_txn_offset_commits {
            remember_topic(&mut groups, &mut slots, topic, partition);
        }
        groups
            .into_iter()
            .map(|(topic, partitions)| TxnOffsetTopic { topic, partitions })
            .collect()
    }

    /// Java `TxnOffsetCommitRequest.Builder.build`.
    ///
    /// `groupMetadataSet` below v3 is `UnsupportedVersionException`.
    /// Encode still rejects that case; this is the Builder check.
    /// `!isTransactionV2Enabled` caps the returned version at
    /// [`Self::LAST_STABLE_VERSION_BEFORE_TRANSACTION_V2`]. This crate
    /// speaks 0–5. This is not [`Self::offsets`] / [`Self::from_offsets`]
    /// / getErrorResponse / [`TxnOffsetCommitMember::group_metadata_set`].
    pub fn build(
        version: i16,
        group_metadata_set: bool,
        is_transaction_v2_enabled: bool,
    ) -> Result<i16> {
        if version < 3 && group_metadata_set {
            return Err(Error::Unsupported(format!(
                "Broker doesn't support group metadata commit API on version {version}, minimum supported request version is 3 which requires brokers to be on version 2.5 or above."
            )));
        }
        if is_transaction_v2_enabled {
            Ok(version)
        } else {
            Ok(version.min(Self::LAST_STABLE_VERSION_BEFORE_TRANSACTION_V2))
        }
    }
}

/// Java `TxnOffsetCommitResponse` helpers.
pub struct TxnOffsetCommitResponse;

impl TxnOffsetCommitResponse {
    /// Java `TxnOffsetCommitResponse.shouldClientThrottle`.
    #[must_use]
    pub const fn should_client_throttle(version: i16) -> bool {
        version >= 1
    }

    /// Java `TxnOffsetCommitResponse.errorCounts`.
    ///
    /// Counts partition-level error codes (including `NONE`).
    #[must_use]
    pub fn error_counts(topics: &[TxnOffsetCommitResponseTopic]) -> HashMap<i16, i32> {
        let mut counts = HashMap::new();
        for topic in topics {
            for partition in &topic.partitions {
                let count = counts.entry(partition.error_code).or_insert(0);
                *count += 1;
            }
        }
        counts
    }

    /// Java `TxnOffsetCommitResponse.errors`.
    ///
    /// Each `(topic, partition)` maps to that partition's error code
    /// (including `NONE`). A later partition overwrites an earlier one
    /// for the same pair (Java `HashMap.put`).
    #[must_use]
    pub fn errors(topics: &[TxnOffsetCommitResponseTopic]) -> HashMap<(String, i32), i16> {
        let mut scratch: HashMap<&str, HashMap<i32, i16>> = HashMap::new();
        for topic in topics {
            let parts = scratch.entry(topic.topic.as_str()).or_default();
            for partition in &topic.partitions {
                let _prev = parts.insert(partition.partition, partition.error_code);
            }
        }
        let mut error_map = HashMap::new();
        for (topic, parts) in scratch {
            for (partition, error_code) in parts {
                let _prev = error_map.insert((topic.to_owned(), partition), error_code);
            }
        }
        error_map
    }

    /// Java `TxnOffsetCommitResponse(int, Map)` Topics.
    ///
    /// Groups `(topic, partition, error)` by name. A later entry for the
    /// same topic appends (Java `HashMap.getOrDefault` then
    /// `partitions().add`). Topic order is first-seen (Java
    /// `HashMap.values` order is unspecified). The Java map key is
    /// `TopicPartition`; grouping uses only the name. Duplicate
    /// partitions for the same pair are kept (`ArrayList`). Throttle is
    /// the JSON default (`0`). [`Self::encode_from_errors`] writes the
    /// Java `requestThrottleMs` argument.
    #[must_use]
    pub fn from_errors<'a, I>(response_data: I) -> Vec<TxnOffsetCommitResponseTopic>
    where
        I: IntoIterator<Item = (&'a str, i32, i16)>,
    {
        let mut groups: Vec<(String, Vec<TxnOffsetCommitResponsePartition>)> = Vec::new();
        let mut slots = HashMap::new();
        for (topic, partition, error_code) in response_data {
            remember_topic(
                &mut groups,
                &mut slots,
                topic,
                TxnOffsetCommitResponsePartition {
                    partition,
                    error_code,
                },
            );
        }
        groups
            .into_iter()
            .map(|(topic, partitions)| TxnOffsetCommitResponseTopic { topic, partitions })
            .collect()
    }

    /// Java `TxnOffsetCommitResponse(int, Map)` encode.
    ///
    /// Topics are grouped from the caller's names. A topic that owns
    /// several partitions is written once. ThrottleTimeMs is written on
    /// every spoken version from `throttle_time_ms` (JSON `0+`).
    /// Convenience [`encode_txn_offset_commit_topics_response`] still
    /// writes throttle `0`. This crate speaks 0–5. This is not
    /// [`Self::from_errors`] / [`Self::add_partition`] / [`Self::merge`]
    /// / getErrorResponse.
    pub fn encode_from_errors<'a, I>(
        buf: &mut BytesMut,
        version: i16,
        response_data: I,
        throttle_time_ms: i32,
    ) -> Result<()>
    where
        I: IntoIterator<Item = (&'a str, i32, i16)>,
    {
        let flexible = txn_offset_commit_flexible(version)?;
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
        buf.put_i32(throttle_time_ms);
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

    /// Java `TxnOffsetCommitResponse.Builder.addPartition`.
    ///
    /// Finds or creates the topic by name (first-seen order) and appends
    /// a partition (`ArrayList`; duplicates are kept). Same-name later
    /// calls append to that topic even when another topic sits between.
    /// [`Self::from_errors`] is a batch of this helper. Encode still
    /// writes independently. This crate speaks 0–5. This is not
    /// [`Self::from_errors`] / [`Self::encode_from_errors`] /
    /// [`Self::merge`] / getErrorResponse.
    #[must_use]
    pub fn add_partition(
        topics: &[TxnOffsetCommitResponseTopic],
        topic_name: &str,
        partition_index: i32,
        error_code: i16,
    ) -> Vec<TxnOffsetCommitResponseTopic> {
        let mut out = topics.to_vec();
        if let Some(existing) = out.iter_mut().find(|topic| topic.topic == topic_name) {
            existing
                .partitions
                .push(TxnOffsetCommitResponsePartition::error(
                    partition_index,
                    error_code,
                ));
        } else {
            out.push(TxnOffsetCommitResponseTopic {
                topic: topic_name.to_string(),
                partitions: vec![TxnOffsetCommitResponsePartition::error(
                    partition_index,
                    error_code,
                )],
            });
        }
        out
    }

    /// Java `TxnOffsetCommitResponse.Builder.addPartitions`.
    ///
    /// Finds or creates the topic by name (first-seen order), then
    /// appends each partition with a shared error code (`ArrayList`;
    /// duplicates are kept). An empty partition list still creates the
    /// topic (Java `getOrCreateTopic` before `forEach`). `partitions`
    /// is Java `List` after the partition-index function. Encode still
    /// writes independently. This crate speaks 0–5. This is not
    /// [`Self::add_partition`] / [`Self::from_errors`] / [`Self::merge`].
    #[must_use]
    pub fn add_partitions(
        topics: &[TxnOffsetCommitResponseTopic],
        topic_name: &str,
        partitions: &[i32],
        error_code: i16,
    ) -> Vec<TxnOffsetCommitResponseTopic> {
        let mut out = topics.to_vec();
        let added = partitions.iter().copied().map(|partition_index| {
            TxnOffsetCommitResponsePartition::error(partition_index, error_code)
        });
        if let Some(existing) = out.iter_mut().find(|topic| topic.topic == topic_name) {
            existing.partitions.extend(added);
        } else {
            out.push(TxnOffsetCommitResponseTopic {
                topic: topic_name.to_string(),
                partitions: added.collect(),
            });
        }
        out
    }

    /// Java `TxnOffsetCommitResponse.Builder.merge`.
    ///
    /// If `current` has no topics, the result is `new_topics`. Otherwise
    /// new topics are appended and partitions of an existing topic are
    /// appended to that topic. Java does not check for overlapping
    /// partitions. Topic order is first-seen.
    #[must_use]
    pub fn merge(
        current: &[TxnOffsetCommitResponseTopic],
        new_topics: &[TxnOffsetCommitResponseTopic],
    ) -> Vec<TxnOffsetCommitResponseTopic> {
        crate::protocol::group::merge_named_topics(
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

/// One partition in TxnOffsetCommit v0–5.
///
/// [`std::fmt::Display`] is Java `TxnOffsetCommitRequest.CommittedOffset.toString`.
/// [`Self::leader_epoch`] is Java `CommittedOffset.leaderEpoch` (`None`
/// when [`RecordBatch::NO_PARTITION_LEADER_EPOCH`]).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TxnOffsetPartition {
    /// Partition index.
    pub partition: i32,
    /// Committed offset.
    pub offset: i64,
    /// Leader epoch (v2+), or [`RecordBatch::NO_PARTITION_LEADER_EPOCH`].
    pub leader_epoch: i32,
    /// Commit metadata string.
    pub metadata: String,
}

impl TxnOffsetPartition {
    /// Partition `partition` at `offset` with `leader_epoch` and `metadata`.
    #[must_use]
    pub fn new(
        partition: i32,
        offset: i64,
        leader_epoch: i32,
        metadata: impl Into<String>,
    ) -> Self {
        Self {
            partition,
            offset,
            leader_epoch,
            metadata: metadata.into(),
        }
    }

    /// Partition index.
    #[must_use]
    pub fn partition(&self) -> i32 {
        self.partition
    }

    /// Java `CommittedOffset.offset`.
    #[must_use]
    pub fn offset(&self) -> i64 {
        self.offset
    }

    /// Java `CommittedOffset.leaderEpoch` (`None` when
    /// [`RecordBatch::NO_PARTITION_LEADER_EPOCH`]; Java
    /// `RequestUtils.getLeaderEpoch`).
    #[must_use]
    pub fn leader_epoch(&self) -> Option<i32> {
        (self.leader_epoch != RecordBatch::NO_PARTITION_LEADER_EPOCH).then_some(self.leader_epoch)
    }

    /// Java `CommittedOffset.metadata`.
    #[must_use]
    pub fn metadata(&self) -> &str {
        self.metadata.as_str()
    }
}

impl fmt::Display for TxnOffsetPartition {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "CommittedOffset(offset={}, leaderEpoch=", self.offset)?;
        write_java_optional(f, self.leader_epoch())?;
        write!(f, ", metadata='{}')", self.metadata)
    }
}

/// Java `Optional.toString` (`Optional[n]` / `Optional.empty`).
fn write_java_optional(f: &mut fmt::Formatter<'_>, v: Option<i32>) -> fmt::Result {
    match v {
        Some(n) => write!(f, "Optional[{n}]"),
        None => f.write_str("Optional.empty"),
    }
}

/// Topic + partitions for TxnOffsetCommit v0–5.
///
/// [`Self::error_result`] is Java `TxnOffsetCommitRequest.getErrorResponse`
/// / `getErrorResponseTopics` one topic.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TxnOffsetTopic {
    /// Topic name.
    pub topic: String,
    /// Partitions in this topic.
    pub partitions: Vec<TxnOffsetPartition>,
}

impl TxnOffsetTopic {
    /// Java `TxnOffsetCommitRequest.getErrorResponse` /
    /// `getErrorResponseTopics` one topic.
    ///
    /// Copies `Name` and each `PartitionIndex`. Nested body is
    /// PartitionIndex + ErrorCode (no English message). Committed
    /// offset / metadata / leader epoch stay on the request. Throttle
    /// on the response is the JSON default (`0`).
    #[must_use]
    pub fn error_result(&self, error_code: i16) -> TxnOffsetCommitResponseTopic {
        TxnOffsetCommitResponseTopic {
            topic: self.topic.clone(),
            partitions: self
                .partitions
                .iter()
                .map(|p| TxnOffsetCommitResponsePartition::error(p.partition, error_code))
                .collect(),
        }
    }

    /// Java `TxnOffsetCommitRequest.getErrorResponse` /
    /// `getErrorResponseTopics` Topics.
    ///
    /// Maps each request topic through [`Self::error_result`].
    #[must_use]
    pub fn error_results(topics: &[Self], error_code: i16) -> Vec<TxnOffsetCommitResponseTopic> {
        topics
            .iter()
            .map(|topic| topic.error_result(error_code))
            .collect()
    }
}

/// One partition in a TxnOffsetCommit v0–5 response.
///
/// [`Self::error`] is Java `TxnOffsetCommitRequest.getErrorResponse`
/// / `getErrorResponseTopics` partition body (PartitionIndex + ErrorCode).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TxnOffsetCommitResponsePartition {
    /// Partition index.
    pub partition: i32,
    /// Kafka error code (`0` is success).
    pub error_code: i16,
}

impl TxnOffsetCommitResponsePartition {
    /// Java `TxnOffsetCommitRequest.getErrorResponse` /
    /// `getErrorResponseTopics` partition body.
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

    /// Java `TxnOffsetCommitResponsePartition.partitionIndex`.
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

/// One topic in a TxnOffsetCommit v0–5 response.
///
/// [`TxnOffsetTopic::error_result`] is Java
/// `TxnOffsetCommitRequest.getErrorResponse` / `getErrorResponseTopics`
/// one topic.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TxnOffsetCommitResponseTopic {
    /// Topic name (Java `Name`).
    pub topic: String,
    /// Per-partition results.
    pub partitions: Vec<TxnOffsetCommitResponsePartition>,
}

impl TxnOffsetCommitResponseTopic {
    /// Java `TxnOffsetCommitResponseTopic.name`.
    #[must_use]
    pub fn topic(&self) -> &str {
        self.topic.as_str()
    }

    /// Java `TxnOffsetCommitResponseTopic.partitions`.
    #[must_use]
    pub fn partitions(&self) -> &[TxnOffsetCommitResponsePartition] {
        &self.partitions
    }
}

/// Group member identity for TxnOffsetCommit v3+ (`generation.id`,
/// `member.id`, `group.instance.id`).
///
/// [`Self::unknown`] is Java `TxnOffsetCommitRequest.Builder` without
/// group metadata ([`JoinGroupRequest::UNKNOWN_GENERATION_ID`] /
/// [`JoinGroupRequest::UNKNOWN_MEMBER_ID`] / null instance). v0–v2
/// reject [`Self::group_metadata_set`] (Java `groupMetadataSet`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TxnOffsetCommitMember {
    /// Classic generation, or [`JoinGroupRequest::UNKNOWN_GENERATION_ID`].
    pub generation_id: i32,
    /// Coordinator-assigned member id, or [`JoinGroupRequest::UNKNOWN_MEMBER_ID`].
    pub member_id: String,
    /// Kafka `group.instance.id`, if static membership is set.
    pub group_instance_id: Option<String>,
}

impl TxnOffsetCommitMember {
    /// Java `TxnOffsetCommitRequest.Builder` without group metadata.
    #[must_use]
    pub fn unknown() -> Self {
        Self {
            generation_id: JoinGroupRequest::UNKNOWN_GENERATION_ID,
            member_id: JoinGroupRequest::UNKNOWN_MEMBER_ID.into(),
            group_instance_id: None,
        }
    }

    /// Java `TxnOffsetCommitRequest.Builder.groupMetadataSet`.
    ///
    /// `Some` instance id (including empty) is present (`!= null`).
    #[must_use]
    pub fn group_metadata_set(&self) -> bool {
        self.member_id != JoinGroupRequest::UNKNOWN_MEMBER_ID
            || self.generation_id != JoinGroupRequest::UNKNOWN_GENERATION_ID
            || self.group_instance_id.is_some()
    }
}

/// `true` when TxnOffsetCommit `version` is flexible (v3+).
///
/// v0–v2 are classic (v2 adds committed leader epoch). v3–v5 are compact
/// strings/arrays plus tagged fields, and add GenerationId / MemberId /
/// GroupInstanceId (Apache JSON `flexibleVersions: "3+"`). v4 is
/// TRANSACTION_ABORTABLE (KIP-890; same layout as v3). v5 is the same layout
/// (KIP-890 Part 2 transaction V2: TxnOffsetCommit also performs
/// AddOffsetsToTxn).
fn txn_offset_commit_flexible(version: i16) -> Result<bool> {
    match version {
        0..=2 => Ok(false),
        3..=5 => Ok(true),
        other => Err(Error::protocol(format!(
            "TxnOffsetCommit version {other} is not implemented"
        ))),
    }
}

/// One TxnOffsetCommit partition whose metadata is borrowed.
pub(crate) struct BorrowedTxnOffsetPartition<'a> {
    /// Partition index.
    pub partition: i32,
    /// Committed offset.
    pub offset: i64,
    /// Leader epoch, or [`RecordBatch::NO_PARTITION_LEADER_EPOCH`].
    pub leader_epoch: i32,
    /// Commit metadata. Empty is null on the wire.
    pub metadata: &'a str,
}

/// One TxnOffsetCommit topic whose name is borrowed.
pub(crate) struct BorrowedTxnOffsetTopic<'a> {
    /// Topic name.
    pub topic: &'a str,
    /// Partitions in this topic.
    pub partitions: Vec<BorrowedTxnOffsetPartition<'a>>,
}

trait TxnOffsetPartitionView {
    fn txn_offset_partition(&self) -> i32;
    fn txn_offset_offset(&self) -> i64;
    fn txn_offset_leader_epoch(&self) -> i32;
    fn txn_offset_metadata(&self) -> &str;
}

impl TxnOffsetPartitionView for TxnOffsetPartition {
    fn txn_offset_partition(&self) -> i32 {
        self.partition
    }

    fn txn_offset_offset(&self) -> i64 {
        self.offset
    }

    fn txn_offset_leader_epoch(&self) -> i32 {
        self.leader_epoch
    }

    fn txn_offset_metadata(&self) -> &str {
        &self.metadata
    }
}

impl TxnOffsetPartitionView for BorrowedTxnOffsetPartition<'_> {
    fn txn_offset_partition(&self) -> i32 {
        self.partition
    }

    fn txn_offset_offset(&self) -> i64 {
        self.offset
    }

    fn txn_offset_leader_epoch(&self) -> i32 {
        self.leader_epoch
    }

    fn txn_offset_metadata(&self) -> &str {
        self.metadata
    }
}

trait TxnOffsetTopicView {
    type Partition: TxnOffsetPartitionView;
    fn txn_offset_topic(&self) -> &str;
    fn txn_offset_partitions(&self) -> &[Self::Partition];
}

impl TxnOffsetTopicView for TxnOffsetTopic {
    type Partition = TxnOffsetPartition;

    fn txn_offset_topic(&self) -> &str {
        &self.topic
    }

    fn txn_offset_partitions(&self) -> &[Self::Partition] {
        &self.partitions
    }
}

impl<'a> TxnOffsetTopicView for BorrowedTxnOffsetTopic<'a> {
    type Partition = BorrowedTxnOffsetPartition<'a>;

    fn txn_offset_topic(&self) -> &str {
        self.topic
    }

    fn txn_offset_partitions(&self) -> &[Self::Partition] {
        &self.partitions
    }
}

/// Encode TxnOffsetCommit v0–v2 (classic) or v3–v5 (flexible).
#[expect(
    clippy::too_many_arguments,
    reason = "TxnOffsetCommit request body needs version, ids, member identity, and topics together"
)]
pub fn encode_txn_offset_commit_request(
    buf: &mut BytesMut,
    version: i16,
    transactional_id: &str,
    group_id: &str,
    producer_id: i64,
    producer_epoch: i16,
    member: &TxnOffsetCommitMember,
    topics: &[TxnOffsetTopic],
) -> crate::error::Result<()> {
    encode_txn_offset_commit_views(
        buf,
        version,
        transactional_id,
        group_id,
        producer_id,
        producer_epoch,
        member,
        topics,
    )
}

/// Encode TxnOffsetCommit from topic names and metadata the caller already holds.
#[expect(
    clippy::too_many_arguments,
    reason = "TxnOffsetCommit request body needs version, ids, member identity, and topics together"
)]
pub(crate) fn encode_txn_offset_commit_borrowed(
    buf: &mut BytesMut,
    version: i16,
    transactional_id: &str,
    group_id: &str,
    producer_id: i64,
    producer_epoch: i16,
    member: &TxnOffsetCommitMember,
    topics: &[BorrowedTxnOffsetTopic<'_>],
) -> crate::error::Result<()> {
    encode_txn_offset_commit_views(
        buf,
        version,
        transactional_id,
        group_id,
        producer_id,
        producer_epoch,
        member,
        topics,
    )
}

#[expect(
    clippy::too_many_arguments,
    reason = "TxnOffsetCommit request body needs version, ids, member identity, and topics together"
)]
fn encode_txn_offset_commit_views<T: TxnOffsetTopicView>(
    buf: &mut BytesMut,
    version: i16,
    transactional_id: &str,
    group_id: &str,
    producer_id: i64,
    producer_epoch: i16,
    member: &TxnOffsetCommitMember,
    topics: &[T],
) -> crate::error::Result<()> {
    let flexible = txn_offset_commit_flexible(version)?;
    if version < 3 && member.group_metadata_set() {
        return Err(Error::Unsupported(format!(
            "Broker doesn't support group metadata commit API on version {version}, minimum supported request version is 3 which requires brokers to be on version 2.5 or above."
        )));
    }
    buf::put_string(buf, flexible, Some(transactional_id))?;
    buf::put_string(buf, flexible, Some(group_id))?;
    buf.put_i64(producer_id);
    buf.put_i16(producer_epoch);
    if version >= 3 {
        buf.put_i32(member.generation_id);
        buf::put_string(buf, flexible, Some(&member.member_id))?;
        buf::put_string(buf, flexible, member.group_instance_id.as_deref())?;
    }
    buf::put_array_len(buf, flexible, Some(topics.len()))?;
    for topic in topics {
        buf::put_string(buf, flexible, Some(topic.txn_offset_topic()))?;
        let partitions = topic.txn_offset_partitions();
        buf::put_array_len(buf, flexible, Some(partitions.len()))?;
        for partition in partitions {
            buf.put_i32(partition.txn_offset_partition());
            buf.put_i64(partition.txn_offset_offset());
            if version >= 2 {
                buf.put_i32(partition.txn_offset_leader_epoch());
            }
            let metadata = partition.txn_offset_metadata();
            let metadata = if metadata.is_empty() {
                None
            } else {
                Some(metadata)
            };
            buf::put_string(buf, flexible, metadata)?;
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

/// Decode TxnOffsetCommit: `(transactional_id, group_id, member, topics, producer_id, producer_epoch)`.
///
/// Decode below v2 fills [`RecordBatch::NO_PARTITION_LEADER_EPOCH`] for
/// omitted `CommittedLeaderEpoch`.
pub fn decode_txn_offset_commit_request<B: Buf>(
    buf: &mut B,
    version: i16,
) -> Result<(
    String,
    String,
    TxnOffsetCommitMember,
    Vec<TxnOffsetTopic>,
    i64,
    i16,
)> {
    let flexible = txn_offset_commit_flexible(version)?;
    let tid = buf::get_string(buf, flexible)?.unwrap_or_default();
    let gid = buf::get_string(buf, flexible)?.unwrap_or_default();
    let producer_id = buf::get_i64(buf)?;
    let producer_epoch = buf::get_i16(buf)?;
    let member = if version >= 3 {
        let generation_id = buf::get_i32(buf)?;
        let member_id = buf::get_string(buf, flexible)?.unwrap_or_default();
        let group_instance_id = buf::get_string(buf, flexible)?;
        TxnOffsetCommitMember {
            generation_id,
            member_id,
            group_instance_id,
        }
    } else {
        TxnOffsetCommitMember::unknown()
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
            let leader_epoch = if version >= 2 {
                buf::get_i32(buf)?
            } else {
                RecordBatch::NO_PARTITION_LEADER_EPOCH
            };
            let metadata = buf::get_string(buf, flexible)?.unwrap_or_default();
            if flexible {
                buf::skip_tagged_fields(buf)?;
            }
            partitions.push(TxnOffsetPartition {
                partition,
                offset,
                leader_epoch,
                metadata,
            });
        }
        if flexible {
            buf::skip_tagged_fields(buf)?;
        }
        topics.push(TxnOffsetTopic { topic, partitions });
    }
    if flexible {
        buf::skip_tagged_fields(buf)?;
    }
    Ok((tid, gid, member, topics, producer_id, producer_epoch))
}

/// Encode TxnOffsetCommit: one error code applied to every partition.
///
/// Applies `error` on every request partition. Topic names and partition
/// indexes are written from the caller. ThrottleTimeMs is the JSON
/// default (`0`) on every spoken version (JSON `0+`).
pub fn encode_txn_offset_commit_response(
    buf: &mut BytesMut,
    version: i16,
    topics: &[TxnOffsetTopic],
    error: i16,
) -> Result<()> {
    encode_txn_offset_commit_error_response(buf, version, topics, error, 0)
}

/// Encode TxnOffsetCommit v0–5 from response Topics.
///
/// ThrottleTimeMs is the JSON default (`0`) on every spoken version
/// (JSON `0+`). Nested body is PartitionIndex + ErrorCode.
pub fn encode_txn_offset_commit_topics_response(
    buf: &mut BytesMut,
    version: i16,
    topics: &[TxnOffsetCommitResponseTopic],
) -> Result<()> {
    encode_txn_offset_commit_topics_response_with_throttle(buf, version, topics, 0)
}

/// Encode TxnOffsetCommit v0–v5 with ThrottleTimeMs.
///
/// ThrottleTimeMs is JSON `0+`: written on every spoken version. v0–v2 are
/// classic. v3–v5 are flexible. v4 is the same layout (KIP-890
/// TRANSACTION_ABORTABLE). v5 is the same layout (KIP-890 Part 2). This crate
/// speaks 0–5. There is no top-level ErrorCode.
pub fn encode_txn_offset_commit_topics_response_with_throttle(
    buf: &mut BytesMut,
    version: i16,
    topics: &[TxnOffsetCommitResponseTopic],
    throttle_time_ms: i32,
) -> Result<()> {
    let flexible = txn_offset_commit_flexible(version)?;
    buf.put_i32(throttle_time_ms);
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

/// TxnOffsetCommit error body written from the request topics.
///
/// The bytes match [`TxnOffsetTopic::error_result`]: partition index and
/// error code. Offsets, metadata, and leader epochs are omitted.
fn encode_txn_offset_commit_error_response(
    buf: &mut BytesMut,
    version: i16,
    topics: &[TxnOffsetTopic],
    error_code: i16,
    throttle_time_ms: i32,
) -> Result<()> {
    let flexible = txn_offset_commit_flexible(version)?;
    buf.put_i32(throttle_time_ms);
    buf::put_array_len(buf, flexible, Some(topics.len()))?;
    for topic in topics {
        write_txn_offset_commit_error_topic(buf, flexible, topic, error_code)?;
    }
    if flexible {
        buf::put_empty_tagged_fields(buf);
    }
    Ok(())
}

fn write_txn_offset_commit_error_topic(
    buf: &mut BytesMut,
    flexible: bool,
    topic: &TxnOffsetTopic,
    error_code: i16,
) -> Result<()> {
    buf::put_string(buf, flexible, Some(&topic.topic))?;
    buf::put_array_len(buf, flexible, Some(topic.partitions.len()))?;
    for partition in &topic.partitions {
        write_txn_offset_commit_error_partition(buf, flexible, partition.partition, error_code)?;
    }
    if flexible {
        buf::put_empty_tagged_fields(buf);
    }
    Ok(())
}

fn write_txn_offset_commit_error_partition(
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

/// Decode TxnOffsetCommit: first non-zero partition error, or `0`.
pub fn decode_txn_offset_commit_response<B: Buf>(buf: &mut B, version: i16) -> Result<i16> {
    let (topics, ..) = decode_txn_offset_commit_topics_response(buf, version)?;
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

/// Decode TxnOffsetCommit: every response topic.
///
/// Returns `(topics, throttle_time_ms)`. ThrottleTimeMs is JSON `0+`
/// (always on the wire). There is no top-level ErrorCode.
pub fn decode_txn_offset_commit_topics_response<B: Buf>(
    buf: &mut B,
    version: i16,
) -> Result<(Vec<TxnOffsetCommitResponseTopic>, i32)> {
    let flexible = txn_offset_commit_flexible(version)?;
    let throttle_time_ms = buf::get_i32(buf)?;
    let tn = buf::get_array_len(buf, flexible)?.unwrap_or(0);
    let mut topics = Vec::with_capacity(tn);
    for _ in 0..tn {
        let topic = buf::get_string(buf, flexible)?.unwrap_or_default();
        let pn = buf::get_array_len(buf, flexible)?.unwrap_or(0);
        let mut partitions = Vec::with_capacity(pn);
        for _ in 0..pn {
            let partition = buf::get_i32(buf)?;
            let error_code = buf::get_i16(buf)?;
            if flexible {
                buf::skip_tagged_fields(buf)?;
            }
            partitions.push(TxnOffsetCommitResponsePartition {
                partition,
                error_code,
            });
        }
        if flexible {
            buf::skip_tagged_fields(buf)?;
        }
        topics.push(TxnOffsetCommitResponseTopic { topic, partitions });
    }
    if flexible {
        buf::skip_tagged_fields(buf)?;
    }
    Ok((topics, throttle_time_ms))
}

#[cfg(test)]
mod tests;
