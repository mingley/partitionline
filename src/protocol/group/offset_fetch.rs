//! OffsetFetch codec.

use super::remember_topic;
use crate::error::{for_code, Error, Result};
use crate::protocol::buf;
use crate::protocol::records::RecordBatch;
use bytes::{Buf, BufMut, BytesMut};
use std::collections::{HashMap, HashSet};
use std::fmt;

/// Topic + partition indexes for OffsetFetch v1–v9.
///
/// [`Self::error_result`] is Java `OffsetFetchRequest.getErrorResponse` one
/// topic.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OffsetFetchTopic {
    /// Topic name.
    pub topic: String,
    /// Partition indexes to fetch.
    pub partitions: Vec<i32>,
}

impl OffsetFetchTopic {
    /// Java `OffsetFetchRequest.getErrorResponse` one topic.
    ///
    /// OffsetFetch v1 fills each partition via [`FetchedOffset::error`]. v2
    /// and later omit partitions (top-level / group ErrorCode). Throttle on
    /// the response is the JSON default (`0`).
    #[must_use]
    pub fn error_result(&self, version: i16, error_code: i16) -> FetchedOffsetTopic {
        FetchedOffsetTopic {
            topic: self.topic.clone(),
            partitions: if version < 2 {
                self.partitions
                    .iter()
                    .map(|&p| FetchedOffset::error(p, error_code))
                    .collect()
            } else {
                Vec::new()
            },
        }
    }
}

/// One partition in an OffsetFetch v1–v9 response.
///
/// Java `OffsetFetchResponse.PartitionData` plus the partition index.
/// [`Self::partition_data`] is Java `OffsetFetchResponse.PartitionData`
/// (`Optional.empty` epoch is [`RecordBatch::NO_PARTITION_LEADER_EPOCH`]).
/// [`Self::INVALID_OFFSET`] / [`Self::NO_METADATA`] / [`Self::has_error`]
/// / [`Self::unknown_partition`] / [`Self::unauthorized_partition`] /
/// [`Self::error`] are Java
/// `OffsetFetchResponse.INVALID_OFFSET` / `NO_METADATA` /
/// `PartitionData.hasError` / `UNKNOWN_PARTITION` / `UNAUTHORIZED_PARTITION`
/// / `OffsetFetchRequest.getErrorResponse` partition body.
/// [`std::fmt::Display`] is Java `PartitionData.toString`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FetchedOffset {
    /// Partition index.
    pub partition: i32,
    /// Committed offset, or [`Self::INVALID_OFFSET`] when none.
    pub offset: i64,
    /// Leader epoch, or [`RecordBatch::NO_PARTITION_LEADER_EPOCH`].
    pub leader_epoch: i32,
    /// Commit metadata string ([`Self::NO_METADATA`] when empty).
    pub metadata: String,
    /// Kafka error code (`0` is success).
    pub error_code: i16,
}

impl FetchedOffset {
    /// Java `OffsetFetchResponse.INVALID_OFFSET`.
    pub const INVALID_OFFSET: i64 = -1;
    /// Java `OffsetFetchResponse.NO_METADATA`.
    pub const NO_METADATA: &'static str = "";

    /// Java `OffsetFetchResponse.PartitionData`.
    ///
    /// Java takes `offset` / `Optional leaderEpoch` / `metadata` / `Errors`;
    /// this type also stores `partitionIndex`. `leaderEpoch` `None` is Java
    /// `Optional.empty` ([`RecordBatch::NO_PARTITION_LEADER_EPOCH`]).
    /// [`Self::new`] is this helper with empty epoch and
    /// [`Self::NO_METADATA`]. Encode still writes independently (below v5
    /// omits CommittedLeaderEpoch; decode fills
    /// [`RecordBatch::NO_PARTITION_LEADER_EPOCH`]; empty metadata encodes
    /// as null and decode fills [`Self::NO_METADATA`]). This crate speaks
    /// 1–9. This is not [`Self::has_error`] / [`Self::unknown_partition`] /
    /// [`Self::unauthorized_partition`] / [`Self::error`] /
    /// [`OffsetFetchResponse::partition_data_map`].
    #[must_use]
    pub fn partition_data(
        partition: i32,
        offset: i64,
        leader_epoch: Option<i32>,
        metadata: impl Into<String>,
        error_code: i16,
    ) -> Self {
        Self {
            partition,
            offset,
            leader_epoch: leader_epoch.unwrap_or(RecordBatch::NO_PARTITION_LEADER_EPOCH),
            metadata: metadata.into(),
            error_code,
        }
    }

    /// Offset with unknown epoch and [`Self::NO_METADATA`].
    ///
    /// Java `PartitionData` with `Optional.empty` epoch and
    /// [`Self::NO_METADATA`]. This is [`Self::partition_data`] with those
    /// values.
    #[must_use]
    pub fn new(partition: i32, offset: i64, error_code: i16) -> Self {
        Self::partition_data(partition, offset, None, Self::NO_METADATA, error_code)
    }

    /// Java `OffsetFetchRequest.getErrorResponse` partition body.
    ///
    /// Fills [`Self::INVALID_OFFSET`], empty leader epoch, and
    /// [`Self::NO_METADATA`]. OffsetFetch v1 writes this on every request
    /// partition; v2 and later omit partitions.
    #[must_use]
    pub fn error(partition: i32, error_code: i16) -> Self {
        Self::new(partition, Self::INVALID_OFFSET, error_code)
    }

    /// Java `OffsetFetchResponse.UNKNOWN_PARTITION`.
    ///
    /// [`Self::INVALID_OFFSET`], empty leader epoch, [`Self::NO_METADATA`],
    /// and `UNKNOWN_TOPIC_OR_PARTITION`. Java `PartitionData` has no
    /// partition index; this crate carries it on [`Self`].
    #[must_use]
    pub fn unknown_partition(partition: i32) -> Self {
        Self::new(
            partition,
            Self::INVALID_OFFSET,
            crate::error::UNKNOWN_TOPIC_OR_PARTITION,
        )
    }

    /// Java `OffsetFetchResponse.UNAUTHORIZED_PARTITION`.
    ///
    /// [`Self::INVALID_OFFSET`], empty leader epoch, [`Self::NO_METADATA`],
    /// and `TOPIC_AUTHORIZATION_FAILED`. Java `PartitionData` has no
    /// partition index; this crate carries it on [`Self`].
    #[must_use]
    pub fn unauthorized_partition(partition: i32) -> Self {
        Self::new(
            partition,
            Self::INVALID_OFFSET,
            crate::error::TOPIC_AUTHORIZATION_FAILED,
        )
    }

    /// Java `OffsetFetchResponse.PartitionData.hasError`.
    #[must_use]
    pub fn has_error(&self) -> bool {
        self.error_code != 0
    }
}

impl fmt::Display for FetchedOffset {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("PartitionData(offset=")?;
        write!(f, "{}", self.offset)?;
        f.write_str(", leaderEpoch=")?;
        write!(f, "{}", self.leader_epoch)?;
        f.write_str(", metadata=")?;
        f.write_str(&self.metadata)?;
        f.write_str(", error='")?;
        f.write_str(for_code(self.error_code))?;
        f.write_str("')")
    }
}

/// Java `OffsetFetchResponse` helpers.
pub struct OffsetFetchResponse;

impl OffsetFetchResponse {
    /// Java `OffsetFetchResponse.shouldClientThrottle`.
    #[must_use]
    pub const fn should_client_throttle(version: i16) -> bool {
        version >= 4
    }

    /// Java `OffsetFetchResponse.errorCounts`.
    ///
    /// v8+ counts each group-level `errorCode` (including `NONE`) plus
    /// each partition-level code (including `NONE`). v2–v7 count the
    /// top-level `errorCode` stored on the single
    /// [`OffsetFetchGroupResult`] plus partitions. v1 has no top-level
    /// field; Java uses the first non-partition error from the
    /// partitions (or `NONE`) plus each partition code. Partition errors
    /// are `UNKNOWN_TOPIC_OR_PARTITION` and `TOPIC_AUTHORIZATION_FAILED`.
    #[must_use]
    pub fn error_counts(version: i16, groups: &[OffsetFetchGroupResult]) -> HashMap<i16, i32> {
        let mut counts = HashMap::new();
        if version >= 8 {
            for group in groups {
                let count = counts.entry(group.error_code).or_insert(0);
                *count += 1;
                offset_fetch_add_partition_error_counts(&mut counts, &group.topics);
            }
            return counts;
        }
        let top = offset_fetch_v0_to_v7_error(version, groups);
        let count = counts.entry(top).or_insert(0);
        *count += 1;
        offset_fetch_add_partition_error_counts(
            &mut counts,
            groups.first().map(|g| g.topics.as_slice()).unwrap_or(&[]),
        );
        counts
    }

    /// Java `OffsetFetchResponse.groupHasError`.
    ///
    /// v8+: `true` when the named group's `errorCode` is not `NONE`. A
    /// missing group is `false` (Java `groupLevelErrors.get` is null and
    /// the wrapper `error` field is null). v1–v7 ignore `group_id` and
    /// return whether the top-level code is not `NONE`. v1 has no
    /// top-level field; Java uses the first non-partition error from the
    /// partitions (or `NONE`).
    #[must_use]
    pub fn group_has_error(
        version: i16,
        groups: &[OffsetFetchGroupResult],
        group_id: &str,
    ) -> bool {
        Self::group_level_error(version, groups, group_id).is_some_and(|code| code != 0)
    }

    /// Java `OffsetFetchResponse.groupLevelError`.
    ///
    /// v8+: the named group's `errorCode`, or `None` when the group is
    /// missing (Java `null`). Duplicate group ids keep the last match
    /// (Java `HashMap.put`). v1–v7 ignore `group_id` and return `Some` of
    /// the top-level code (including `NONE`). v1 synthesizes that code as
    /// in [`Self::error_counts`]. Distinct from [`Self::error`], which is
    /// always `None` on v8+.
    #[must_use]
    pub fn group_level_error(
        version: i16,
        groups: &[OffsetFetchGroupResult],
        group_id: &str,
    ) -> Option<i16> {
        if version >= 8 {
            groups
                .iter()
                .rfind(|group| group.group_id == group_id)
                .map(|group| group.error_code)
        } else {
            Some(offset_fetch_v0_to_v7_error(version, groups))
        }
    }

    /// Java `OffsetFetchResponse.error`.
    ///
    /// v8+ is `None` even when groups have errors (Java the wrapper
    /// `error` field is null; `groupLevelErrors` is the map). Distinct
    /// from [`Self::group_level_error`], which looks up a named group on
    /// v8+. v2–v7 are `Some` of the top-level `errorCode` (including
    /// `NONE`). v1 synthesizes the first non-partition error as in
    /// [`Self::error_counts`]. Java `hasError()` is not mapped: it NPEs
    /// on v8+ (`error != Errors.NONE` when `error` is null).
    #[must_use]
    pub fn error(version: i16, groups: &[OffsetFetchGroupResult]) -> Option<i16> {
        if version >= 8 {
            None
        } else {
            Some(offset_fetch_v0_to_v7_error(version, groups))
        }
    }

    /// Java `OffsetFetchResponse.partitionDataMap`.
    ///
    /// v1–v7 ignore `group_id` and flatten the first group's topics
    /// (Java `&data.topics`). v8+ with no groups is an empty map (Java
    /// `groupLevelErrors` is empty, so the v0–v7 path runs on empty
    /// Topics). v8+ with groups uses the first matching `group_id`
    /// (Java `stream().filter().collect().get(0)`). A missing group is
    /// [`crate::Error::protocol`] (Java `IndexOutOfBoundsException`). A later
    /// partition overwrites the same pair (Java `HashMap.put`). Values
    /// are [`FetchedOffset`] (Java `PartitionData` plus the partition
    /// index).
    pub fn partition_data_map(
        version: i16,
        groups: &[OffsetFetchGroupResult],
        group_id: &str,
    ) -> Result<HashMap<(String, i32), FetchedOffset>> {
        if version >= 8 {
            if groups.is_empty() {
                return Ok(HashMap::new());
            }
            let Some(group) = groups.iter().find(|group| group.group_id == group_id) else {
                return Err(Error::protocol(format!(
                    "no group named {group_id} in OffsetFetchResponse"
                )));
            };
            return Ok(offset_fetch_partition_data_map(&group.topics));
        }
        Ok(offset_fetch_partition_data_map(
            groups.first().map(|g| g.topics.as_slice()).unwrap_or(&[]),
        ))
    }

    /// Java `OffsetFetchResponse(Errors, Map)` / `(int, Errors, Map)` Topics.
    ///
    /// Groups `(topic, PartitionData)` by name. A later entry for the
    /// same topic appends (Java `HashMap.getOrDefault` then
    /// `partitions().add`). Topic order is first-seen (Java
    /// `HashMap.values` order is unspecified). The Java map key is
    /// `TopicPartition`; grouping uses only the name. Duplicate
    /// partitions for the same pair are kept (`ArrayList`). Inverse of
    /// [`Self::partition_data_map`] flatten (v1–v7 `&data.topics`).
    /// Throttle is the JSON default (`0`) on v3+ (omitted on v1–v2).
    /// Top-level ErrorCode is omitted on v1. [`Self::encode_from_partition_data`]
    /// writes the Java `throttleTimeMs` / `error` arguments.
    #[must_use]
    pub fn from_partition_data<'a, I>(response_data: I) -> Vec<FetchedOffsetTopic>
    where
        I: IntoIterator<Item = (&'a str, FetchedOffset)>,
    {
        let mut groups: Vec<(String, Vec<FetchedOffset>)> = Vec::new();
        let mut slots = HashMap::new();
        for (topic, partition) in response_data {
            remember_topic(&mut groups, &mut slots, topic, partition);
        }
        groups
            .into_iter()
            .map(|(topic, partitions)| FetchedOffsetTopic { topic, partitions })
            .collect()
    }

    /// Java `OffsetFetchResponse(int, Errors, Map)` encode.
    ///
    /// Topics are grouped from the caller's names. A topic that owns
    /// several partitions is written once. ErrorCode is written on v2+
    /// from `error_code`. ThrottleTimeMs is written on v3+ from
    /// `throttle_time_ms`. Below those versions the fields are omitted
    /// even when the values are non-zero. Decode fills `0`. Convenience
    /// [`encode_offset_fetch_groups_response`] still writes throttle `0`.
    /// Java's constructor is v0–v7; v8+ Groups is
    /// [`Self::from_groups_partition_data`]. This crate speaks 1–7 for
    /// this helper. This is not [`Self::from_partition_data`] /
    /// [`Self::from_groups`] / Request getErrorResponse.
    pub fn encode_from_partition_data<'a, I>(
        buf: &mut BytesMut,
        version: i16,
        error_code: i16,
        response_data: I,
        throttle_time_ms: i32,
    ) -> crate::error::Result<()>
    where
        I: IntoIterator<Item = (&'a str, FetchedOffset)>,
    {
        encode_offset_fetch_borrowed_partitions(
            buf,
            version,
            error_code,
            response_data,
            throttle_time_ms,
        )
    }

    /// Java `OffsetFetchResponse(int, Map, Map)` Groups (v8+).
    ///
    /// Each outer entry is one group. Inner `(topic, PartitionData)`
    /// grouping is [`Self::from_partition_data`]. A group in `errors`
    /// but not in `response_data` is omitted (Java iterates
    /// `responseData.entrySet`). A group in `response_data` missing from
    /// `errors` is [`crate::Error::protocol`] (Java `NullPointerException` on
    /// `errors.get`). Group order is iterator order (Java outer
    /// `HashMap.entrySet` order is unspecified). Throttle is the JSON
    /// default (`0`). [`Self::encode_from_groups_partition_data`] writes
    /// the Java `throttleTimeMs` argument.
    pub fn from_groups_partition_data<'a, I, J>(
        errors: &HashMap<String, i16>,
        response_data: I,
    ) -> Result<Vec<OffsetFetchGroupResult>>
    where
        I: IntoIterator<Item = (&'a str, J)>,
        J: IntoIterator<Item = (&'a str, FetchedOffset)>,
    {
        let mut groups = Vec::new();
        for (group_id, partitions) in response_data {
            let Some(&error_code) = errors.get(group_id) else {
                return Err(Error::protocol(format!(
                    "no group named {group_id} in OffsetFetchResponse errors"
                )));
            };
            groups.push(OffsetFetchGroupResult {
                group_id: group_id.to_string(),
                topics: Self::from_partition_data(partitions),
                error_code,
            });
        }
        Ok(groups)
    }

    /// Java `OffsetFetchResponse(int, Map, Map)` encode.
    ///
    /// Groups and topics are written from the caller's names. A topic
    /// that owns several partitions is written once. ThrottleTimeMs is
    /// written from `throttle_time_ms` (JSON `3+`; always on the wire
    /// for this helper). Convenience
    /// [`encode_offset_fetch_groups_response`] still writes throttle
    /// `0`. Java's constructor is v8+; v0–v7 Topics is
    /// [`Self::encode_from_partition_data`]. This crate speaks 8–9 for
    /// this helper. This is not [`Self::from_groups_partition_data`] /
    /// [`Self::from_groups`] / Request getErrorResponse.
    pub fn encode_from_groups_partition_data<'a, I, J>(
        buf: &mut BytesMut,
        version: i16,
        errors: &HashMap<String, i16>,
        response_data: I,
        throttle_time_ms: i32,
    ) -> crate::error::Result<()>
    where
        I: IntoIterator<Item = (&'a str, J)>,
        J: IntoIterator<Item = (&'a str, FetchedOffset)>,
    {
        encode_offset_fetch_borrowed_groups(buf, version, errors, response_data, throttle_time_ms)
    }

    /// Java `OffsetFetchResponse` constructor from a group list and version.
    ///
    /// v8+ returns `groups` as-is. Below v8 Java requires exactly one
    /// group (`UnsupportedVersionException` otherwise) and copies that
    /// group's Topics. On versions before 2, a non-NONE group error
    /// replaces every partition body with [`FetchedOffset::INVALID_OFFSET`]
    /// / [`FetchedOffset::NO_METADATA`] /
    /// [`RecordBatch::NO_PARTITION_LEADER_EPOCH`] and that group error
    /// (those versions have no top-level error field).
    pub fn from_groups(
        version: i16,
        groups: &[OffsetFetchGroupResult],
    ) -> Result<Vec<OffsetFetchGroupResult>> {
        if version >= 8 {
            return Ok(groups.to_vec());
        }
        let [group] = groups else {
            return Err(Error::Unsupported(format!(
                "Version {version} of OffsetFetchResponse only supports one group."
            )));
        };
        if version < 2 && group.error_code != 0 {
            let topics = group
                .topics
                .iter()
                .map(|topic| FetchedOffsetTopic {
                    topic: topic.topic.clone(),
                    partitions: topic
                        .partitions
                        .iter()
                        .map(|partition| {
                            FetchedOffset::error(partition.partition, group.error_code)
                        })
                        .collect(),
                })
                .collect();
            return Ok(vec![OffsetFetchGroupResult {
                group_id: group.group_id.clone(),
                topics,
                error_code: group.error_code,
            }]);
        }
        Ok(vec![group.clone()])
    }
}

/// Topic + committed offsets from OffsetFetch v1–v9.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FetchedOffsetTopic {
    /// Topic name.
    pub topic: String,
    /// Partitions in this topic.
    pub partitions: Vec<FetchedOffset>,
}

/// One group in OffsetFetch v8+ (KIP-709).
///
/// v1–v7 encode a single group as GroupId + Topics. v9 MemberId /
/// MemberEpoch are null / `-1` for classic admin fetches.
/// [`Self::is_all_partitions`] is Java `OffsetFetchRequest.isAllPartitions`
/// (`topics == null`, not empty). [`OffsetFetchRequest::is_all_partitions_for_group`]
/// is Java `isAllPartitionsForGroup` (first matching GroupId).
/// [`Self::error_result`] is Java `OffsetFetchRequest.getErrorResponse` one
/// group on v8+ (empty Topics; request partitions are not copied).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OffsetFetchGroup {
    /// Consumer group id.
    pub group_id: String,
    /// Member id (v9). `None` is null.
    pub member_id: Option<String>,
    /// Member epoch (v9). `-1` when unknown.
    pub member_epoch: i32,
    /// Topic-partitions to fetch. `None` is null Topics (all committed
    /// partitions; v2+).
    pub topics: Option<Vec<OffsetFetchTopic>>,
}

impl OffsetFetchGroup {
    /// Group id and optional Topics. MemberId is null; MemberEpoch is `-1`.
    #[must_use]
    pub fn new(group_id: impl Into<String>, topics: Option<Vec<OffsetFetchTopic>>) -> Self {
        Self {
            group_id: group_id.into(),
            member_id: None,
            member_epoch: -1,
            topics,
        }
    }

    /// Java `OffsetFetchRequest.isAllPartitions` (`&data.topics == null`)
    /// and the per-group check inside `isAllPartitionsForGroup`.
    ///
    /// `None` Topics is every committed partition (v2+). `Some` empty is
    /// not all partitions (empty classic INT32 `0` / compact `0x01`, not
    /// null). Named lookup with a missing group is
    /// [`OffsetFetchRequest::is_all_partitions_for_group`].
    #[must_use]
    pub fn is_all_partitions(&self) -> bool {
        self.topics.is_none()
    }

    /// Java `OffsetFetchRequest.getErrorResponse` one group on v8+.
    ///
    /// Copies `GroupId` and sets ErrorCode. Topics stay empty (Java empty
    /// `HashMap`; request partitions are not copied). Throttle on the
    /// response is the JSON default (`0`). OffsetFetch v1 fills partitions
    /// via [`OffsetFetchTopic::error_result`]; v2–v7 omit partitions at
    /// the top-level Topics field.
    #[must_use]
    pub fn error_result(&self, error_code: i16) -> OffsetFetchGroupResult {
        OffsetFetchGroupResult::error(self.group_id.as_str(), error_code)
    }

    /// Java `OffsetFetchRequest.getErrorResponse` Groups on v8+.
    ///
    /// Maps each request group through [`Self::error_result`].
    #[must_use]
    pub fn error_results(groups: &[Self], error_code: i16) -> Vec<OffsetFetchGroupResult> {
        groups
            .iter()
            .map(|group| group.error_result(error_code))
            .collect()
    }
}

/// Java `OffsetFetchRequest` helpers.
pub struct OffsetFetchRequest;

impl OffsetFetchRequest {
    /// Java `OffsetFetchRequest.groupIdsToPartitions`.
    ///
    /// Each group id maps to that group's `(topic, partition)` list.
    /// `None` Topics is `None` (every committed partition). `Some` empty
    /// is an empty list, not all partitions. A later group overwrites an
    /// earlier one for the same id (Java `HashMap.put`).
    #[must_use]
    pub fn group_ids_to_partitions(
        groups: &[OffsetFetchGroup],
    ) -> HashMap<String, Option<Vec<(String, i32)>>> {
        let mut group_ids_to_partitions = HashMap::new();
        for group in groups {
            let tp_list = group.topics.as_deref().map(Self::topic_partitions);
            let _prev = group_ids_to_partitions.insert(group.group_id.clone(), tp_list);
        }
        group_ids_to_partitions
    }

    /// Java `OffsetFetchRequest.groupIdsToTopics`.
    ///
    /// Each group id maps to that group's Topics list as-is. `None`
    /// Topics is `None` (every committed partition). `Some` empty is an
    /// empty list, not all partitions. A later group overwrites an
    /// earlier one for the same id (Java `HashMap.put`). Distinct from
    /// [`Self::group_ids_to_partitions`], which flattens to
    /// `(topic, partition)` pairs.
    #[must_use]
    pub fn group_ids_to_topics(
        groups: &[OffsetFetchGroup],
    ) -> HashMap<String, Option<Vec<OffsetFetchTopic>>> {
        let mut group_ids_to_topics = HashMap::new();
        for group in groups {
            let _prev = group_ids_to_topics.insert(group.group_id.clone(), group.topics.clone());
        }
        group_ids_to_topics
    }

    /// Java `OffsetFetchRequest.groupIds`.
    ///
    /// Group ids in request order. Duplicate ids are kept (Java `stream`
    /// into a `List`). Distinct from [`Self::group_ids_to_topics`], which
    /// overwrites the same id (`HashMap.put`).
    #[must_use]
    pub fn group_ids(groups: &[OffsetFetchGroup]) -> Vec<String> {
        groups.iter().map(|group| group.group_id.clone()).collect()
    }

    /// Java `OffsetFetchRequest.groups`.
    ///
    /// v8+ is `groups` as-is (including empty; member id / epoch kept).
    /// Below v8 is always a singleton from the first group's GroupId and
    /// Topics (member id null / epoch `-1`). Empty input below v8 is a
    /// singleton with empty GroupId and null Topics (JSON defaults). Extra
    /// groups below v8 are dropped (Java reads old GroupId / Topics, not
    /// Groups). Distinct from [`Self::group_ids`], which keeps every id.
    #[must_use]
    pub fn groups(version: i16, groups: &[OffsetFetchGroup]) -> Vec<OffsetFetchGroup> {
        if version >= 8 {
            groups.to_vec()
        } else {
            let (group_id, topics) = match groups.first() {
                Some(group) => (group.group_id.clone(), group.topics.clone()),
                None => (String::new(), None),
            };
            vec![OffsetFetchGroup::new(group_id, topics)]
        }
    }

    /// Java `OffsetFetchRequest.isAllPartitionsForGroup`.
    ///
    /// First matching `GroupId` (Java `stream.filter` then `List.get(0)`).
    /// A missing group is [`crate::Error::protocol`] (Java
    /// `IndexOutOfBoundsException`). Duplicate ids keep the first.
    /// `None` Topics is every committed partition. `Some` empty is not.
    /// Looks at `groups` as-is (the v8+ Groups field) and does not apply
    /// [`Self::groups`]. Distinct from [`OffsetFetchGroup::is_all_partitions`],
    /// which is the per-group `topics == null` check with no lookup.
    pub fn is_all_partitions_for_group(
        groups: &[OffsetFetchGroup],
        group_id: &str,
    ) -> Result<bool> {
        groups
            .iter()
            .find(|group| group.group_id == group_id)
            .map(OffsetFetchGroup::is_all_partitions)
            .ok_or_else(|| {
                Error::protocol(format!(
                    "no group named {group_id} in OffsetFetchRequest groups"
                ))
            })
    }

    /// Java `OffsetFetchRequest.partitions`.
    ///
    /// `None` Topics is `None` (every committed partition). Otherwise each
    /// `(topic, partition)` in request order. Duplicate pairs are kept
    /// (Java `ArrayList`).
    #[must_use]
    pub fn partitions(topics: Option<&[OffsetFetchTopic]>) -> Option<Vec<(String, i32)>> {
        topics.map(Self::topic_partitions)
    }

    /// Java `OffsetFetchRequest.Builder` Topics from a partition list.
    ///
    /// `None` is null Topics (every committed partition; Java
    /// `ALL_TOPIC_PARTITIONS`). `Some` groups `(topic, partition)` by
    /// name. A later entry for the same topic appends (Java
    /// `HashMap.getOrDefault` then `partitionIndexes().add`). Topic
    /// order is first-seen (Java `HashMap.values` order is unspecified).
    /// Duplicate partitions for the same pair are kept (`ArrayList`).
    /// `Some` empty is empty Topics, not all partitions. The six-argument
    /// Builder is [`Self::for_group`].
    #[must_use]
    pub fn from_partitions<'a, I>(partitions: Option<I>) -> Option<Vec<OffsetFetchTopic>>
    where
        I: IntoIterator<Item = (&'a str, i32)>,
    {
        partitions.map(|ps| {
            let mut groups: Vec<(String, Vec<i32>)> = Vec::new();
            let mut slots = HashMap::new();
            for (topic, partition) in ps {
                remember_topic(&mut groups, &mut slots, topic, partition);
            }
            groups
                .into_iter()
                .map(|(topic, partitions)| OffsetFetchTopic { topic, partitions })
                .collect()
        })
    }

    /// Java `OffsetFetchRequest.Builder(String groupId, String memberId, int memberEpoch, boolean requireStable, List partitions, boolean throwOnFetchStableOffsetsUnsupported)`.
    ///
    /// Groups is a singleton. Topics from [`Self::from_partitions`].
    /// MemberId is `member_id` (`None` is null). MemberEpoch is
    /// `member_epoch`. RequireStable is the argument; [`Self::build`]
    /// still applies the version check.
    /// `throwOnFetchStableOffsetsUnsupported` is not part of this helper.
    /// The four-argument Java Builder is this helper with MemberId null
    /// and MemberEpoch `-1`. Encode still writes independently. This crate
    /// speaks 1–9. This is not [`Self::from_partitions`] / [`Self::for_groups`]
    /// / [`Self::build`] / [`Self::groups`] / [`OffsetFetchGroup::new`] /
    /// getErrorResponse.
    #[must_use]
    pub fn for_group<'a, I>(
        group_id: impl Into<String>,
        member_id: Option<String>,
        member_epoch: i32,
        require_stable: bool,
        partitions: Option<I>,
    ) -> (OffsetFetchGroup, bool)
    where
        I: IntoIterator<Item = (&'a str, i32)>,
    {
        (
            OffsetFetchGroup {
                group_id: group_id.into(),
                member_id,
                member_epoch,
                topics: Self::from_partitions(partitions),
            },
            require_stable,
        )
    }

    /// Java `OffsetFetchRequest.Builder(Map groupIdToTopicPartitionMap, boolean requireStable, boolean throwOnFetchStableOffsetsUnsupported)`.
    ///
    /// One group per map entry, in caller order (Java `entrySet`;
    /// `HashMap` order is unspecified). Topics from
    /// [`Self::from_partitions`]. `None` partitions is all committed
    /// partitions. MemberId is null; MemberEpoch is `-1` (JSON defaults;
    /// this Builder does not set them). RequireStable is the argument;
    /// [`Self::build`] still applies the version check.
    /// `throwOnFetchStableOffsetsUnsupported` is not part of this helper.
    /// Duplicate group ids keep both (this crate takes an iterator; Java
    /// `Map` keys are unique). Encode still writes independently. This
    /// crate speaks 1–9 (batched Groups need v8+). This is not
    /// [`Self::for_group`] / [`Self::from_partitions`] / [`Self::build`] /
    /// [`Self::groups`] / getErrorResponse.
    #[must_use]
    pub fn for_groups<'a, I, P>(
        group_partitions: I,
        require_stable: bool,
    ) -> (Vec<OffsetFetchGroup>, bool)
    where
        I: IntoIterator<Item = (&'a str, Option<P>)>,
        P: IntoIterator<Item = (&'a str, i32)>,
    {
        let groups = group_partitions
            .into_iter()
            .map(|(group_id, partitions)| {
                Self::for_group(group_id, None, -1, require_stable, partitions).0
            })
            .collect();
        (groups, require_stable)
    }

    /// Java `OffsetFetchRequest.Builder.build` RequireStable check.
    ///
    /// `requireStable` below v7 with `throwOnFetchStableOffsetsUnsupported`
    /// is `UnsupportedVersionException`. Otherwise Java falls back to
    /// false (`log.trace`). Encode still omits the field below v7; this
    /// is the Builder check. v7+ returns `require_stable` as-is. Batched
    /// groups below v8 and null Topics below v2 stay on encode.
    pub fn build(
        version: i16,
        require_stable: bool,
        throw_on_fetch_stable_offsets_unsupported: bool,
    ) -> Result<bool> {
        if require_stable && version < 7 {
            if throw_on_fetch_stable_offsets_unsupported {
                return Err(Error::Unsupported(format!(
                    "Broker unexpectedly doesn't support requireStable flag on version {version}"
                )));
            }
            return Ok(false);
        }
        Ok(require_stable)
    }

    /// Java `OffsetFetchRequest.getErrorResponse`.
    ///
    /// v1 fills each request partition via [`FetchedOffset::error`]
    /// (`INVALID_OFFSET` / `NO_METADATA`); duplicate `(topic, partition)`
    /// keys are unique (Java `HashMap.put`). Null Topics is
    /// [`crate::Error::protocol`] (Java `NullPointerException`). v2–v7 omit
    /// partitions (top-level ErrorCode). Below v8 is the
    /// [`Self::groups`] singleton (extra groups dropped). v8+ is one empty
    /// Topics group per unique GroupId; duplicate ids keep the first
    /// (Java `HashMap.put` values are the same error). Distinct from
    /// [`OffsetFetchGroup::error_results`], which keeps duplicate ids, and
    /// from [`OffsetFetchTopic::error_result`], which keeps duplicate
    /// partitions.
    pub fn error_response(
        version: i16,
        groups: &[OffsetFetchGroup],
        error_code: i16,
    ) -> Result<Vec<OffsetFetchGroupResult>> {
        if version >= 8 {
            let mut order = Vec::new();
            let mut seen: HashSet<&str> = HashSet::new();
            for group in groups {
                if seen.insert(group.group_id.as_str()) {
                    order.push(group.group_id.clone());
                }
            }
            return Ok(order
                .into_iter()
                .map(|group_id| OffsetFetchGroupResult::error(group_id, error_code))
                .collect());
        }
        let rewritten = Self::groups(version, groups);
        let Some(group) = rewritten.first() else {
            return Ok(Vec::new());
        };
        if version < 2 {
            let Some(topics) = group.topics.as_deref() else {
                return Err(Error::protocol(format!(
                    "null Topics for OffsetFetch v{version} getErrorResponse"
                )));
            };
            let mut groups: Vec<(String, Vec<FetchedOffset>)> = Vec::new();
            let mut slots = HashMap::new();
            let mut seen: HashMap<&str, HashSet<i32>> = HashMap::new();
            for topic in topics {
                for &partition in &topic.partitions {
                    let duplicate = if let Some(parts) = seen.get_mut(topic.topic.as_str()) {
                        !parts.insert(partition)
                    } else {
                        let mut parts = HashSet::new();
                        let _ = parts.insert(partition);
                        let _ = seen.insert(topic.topic.as_str(), parts);
                        false
                    };
                    if duplicate {
                        continue;
                    }
                    remember_topic(
                        &mut groups,
                        &mut slots,
                        &topic.topic,
                        FetchedOffset::error(partition, error_code),
                    );
                }
            }
            let topics = groups
                .into_iter()
                .map(|(topic, partitions)| FetchedOffsetTopic { topic, partitions })
                .collect();
            return Ok(vec![OffsetFetchGroupResult {
                group_id: group.group_id.clone(),
                topics,
                error_code,
            }]);
        }
        Ok(vec![OffsetFetchGroupResult::error(
            group.group_id.clone(),
            error_code,
        )])
    }

    /// Encode [`Self::error_response`] from the caller's group and topic names.
    ///
    /// v1 writes each request partition once, grouped by topic. v2–v7 write
    /// an empty topic list and the group error. v8+ writes one empty-topic
    /// group per first-seen group id.
    pub fn encode_error_response(
        buf: &mut BytesMut,
        version: i16,
        groups: &[OffsetFetchGroup],
        error_code: i16,
        throttle_time_ms: i32,
    ) -> crate::error::Result<()> {
        if version >= 8 {
            return encode_offset_fetch_unique_group_errors(
                buf,
                version,
                groups,
                error_code,
                throttle_time_ms,
            );
        }
        let Some(group) = groups.first() else {
            if version < 2 {
                return Err(Error::protocol(format!(
                    "null Topics for OffsetFetch v{version} getErrorResponse"
                )));
            }
            return encode_offset_fetch_borrowed_partitions(
                buf,
                version,
                error_code,
                std::iter::empty(),
                throttle_time_ms,
            );
        };
        if version < 2 {
            let Some(topics) = group.topics.as_deref() else {
                return Err(Error::protocol(format!(
                    "null Topics for OffsetFetch v{version} getErrorResponse"
                )));
            };
            let mut flat = Vec::new();
            let mut seen: HashMap<&str, HashSet<i32>> = HashMap::new();
            for topic in topics {
                for &partition in &topic.partitions {
                    let parts = seen.entry(topic.topic.as_str()).or_default();
                    if !parts.insert(partition) {
                        continue;
                    }
                    flat.push((
                        topic.topic.as_str(),
                        FetchedOffset::error(partition, error_code),
                    ));
                }
            }
            return encode_offset_fetch_borrowed_partitions(
                buf,
                version,
                error_code,
                flat,
                throttle_time_ms,
            );
        }
        encode_offset_fetch_borrowed_partitions(
            buf,
            version,
            error_code,
            std::iter::empty(),
            throttle_time_ms,
        )
    }

    fn topic_partitions(topics: &[OffsetFetchTopic]) -> Vec<(String, i32)> {
        let mut partitions = Vec::new();
        for topic in topics {
            for &partition in &topic.partitions {
                partitions.push((topic.topic.clone(), partition));
            }
        }
        partitions
    }
}

/// One group's OffsetFetch v8+ result (KIP-709).
///
/// [`Self::error`] is Java `OffsetFetchRequest.getErrorResponse` one group
/// on v8+ (empty Topics).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OffsetFetchGroupResult {
    /// Consumer group id. Empty on v1–v7 (those versions have no Groups).
    pub group_id: String,
    /// Committed offsets for this group.
    pub topics: Vec<FetchedOffsetTopic>,
    /// Group-level error code (`0` is success).
    pub error_code: i16,
}

impl OffsetFetchGroupResult {
    /// Java `OffsetFetchRequest.getErrorResponse` one group on v8+.
    ///
    /// Copies `GroupId` and sets ErrorCode. Topics stay empty (Java empty
    /// `HashMap`). Throttle on the response is the JSON default (`0`).
    #[must_use]
    pub fn error(group_id: impl Into<String>, error_code: i16) -> Self {
        Self {
            group_id: group_id.into(),
            topics: Vec::new(),
            error_code,
        }
    }
}

fn offset_fetch_v0_to_v7_error(version: i16, groups: &[OffsetFetchGroupResult]) -> i16 {
    if version >= 2 {
        groups.first().map(|g| g.error_code).unwrap_or(0)
    } else {
        offset_fetch_v1_top_level_error(groups.first().map(|g| g.topics.as_slice()).unwrap_or(&[]))
    }
}

fn offset_fetch_add_partition_error_counts(
    counts: &mut HashMap<i16, i32>,
    topics: &[FetchedOffsetTopic],
) {
    for topic in topics {
        for partition in &topic.partitions {
            let count = counts.entry(partition.error_code).or_insert(0);
            *count += 1;
        }
    }
}

fn offset_fetch_v1_top_level_error(topics: &[FetchedOffsetTopic]) -> i16 {
    for topic in topics {
        for partition in &topic.partitions {
            if partition.error_code != 0
                && partition.error_code != crate::error::UNKNOWN_TOPIC_OR_PARTITION
                && partition.error_code != crate::error::TOPIC_AUTHORIZATION_FAILED
            {
                return partition.error_code;
            }
        }
    }
    0
}

fn offset_fetch_partition_data_map(
    topics: &[FetchedOffsetTopic],
) -> HashMap<(String, i32), FetchedOffset> {
    let mut scratch: HashMap<&str, HashMap<i32, &FetchedOffset>> = HashMap::new();
    for topic in topics {
        let parts = scratch.entry(topic.topic.as_str()).or_default();
        for partition in &topic.partitions {
            let _prev = parts.insert(partition.partition, partition);
        }
    }
    let mut response_data = HashMap::new();
    for (topic, parts) in scratch {
        for (partition, value) in parts {
            let _prev = response_data.insert((topic.to_owned(), partition), value.clone());
        }
    }
    response_data
}

/// `true` when OffsetFetch `version` is flexible (v6+).
///
/// v1–v5 are classic. v6–v9 are compact strings/arrays plus tagged fields
/// (Apache JSON `flexibleVersions: "6+"`). v2 nullable Topics and top-level
/// ErrorCode. v3 ThrottleTimeMs. v5 CommittedLeaderEpoch. v7 RequireStable. v8
/// Groups (KIP-709). v9 MemberId / MemberEpoch (KIP-848). This crate speaks
/// 1–9. v0 and v10+ (topic IDs) are not spoken.
fn offset_fetch_flexible(version: i16) -> Result<bool> {
    match version {
        1..=5 => Ok(false),
        6..=9 => Ok(true),
        other => Err(Error::protocol(format!(
            "OffsetFetch version {other} is not implemented"
        ))),
    }
}

fn encode_offset_fetch_topics(
    buf: &mut BytesMut,
    flexible: bool,
    topics: Option<&[OffsetFetchTopic]>,
) -> crate::error::Result<()> {
    match topics {
        None => buf::put_array_len(buf, flexible, None),
        Some(topics) => {
            buf::put_array_len(buf, flexible, Some(topics.len()))?;
            for topic in topics {
                buf::put_string(buf, flexible, Some(&topic.topic))?;
                let partitions = &topic.partitions;
                buf::put_array_len(buf, flexible, Some(partitions.len()))?;
                for partition in partitions {
                    buf.put_i32(*partition);
                }
                if flexible {
                    buf::put_empty_tagged_fields(buf);
                }
            }
            Ok(())
        }
    }
}

fn decode_offset_fetch_topics<B: Buf>(
    buf: &mut B,
    flexible: bool,
) -> Result<Option<Vec<OffsetFetchTopic>>> {
    let Some(n) = buf::get_array_len(buf, flexible)? else {
        return Ok(None);
    };
    let mut topics = Vec::with_capacity(n);
    for _ in 0..n {
        let topic = buf::get_string(buf, flexible)?.unwrap_or_default();
        let pn = buf::get_array_len(buf, flexible)?.unwrap_or(0);
        let mut partitions = Vec::with_capacity(pn);
        for _ in 0..pn {
            partitions.push(buf::get_i32(buf)?);
        }
        if flexible {
            buf::skip_tagged_fields(buf)?;
        }
        topics.push(OffsetFetchTopic { topic, partitions });
    }
    Ok(Some(topics))
}

struct BorrowedFetchedGroup<'a> {
    group_id: &'a str,
    error_code: i16,
    topics: Vec<(&'a str, Vec<FetchedOffset>)>,
}

fn encode_offset_fetch_unique_group_errors(
    buf: &mut BytesMut,
    version: i16,
    groups: &[OffsetFetchGroup],
    error_code: i16,
    throttle_time_ms: i32,
) -> Result<()> {
    let flexible = offset_fetch_flexible(version)?;
    let mut ids = Vec::new();
    let mut seen: HashSet<&str> = HashSet::new();
    for group in groups {
        if seen.insert(group.group_id.as_str()) {
            ids.push(group.group_id.as_str());
        }
    }
    if version >= 3 {
        buf.put_i32(throttle_time_ms);
    }
    buf::put_array_len(buf, true, Some(ids.len()))?;
    for id in &ids {
        buf::put_compact_string(buf, Some(id))?;
        encode_fetched_offset_groups(buf, version, true, &[])?;
        buf.put_i16(error_code);
        buf::put_empty_tagged_fields(buf);
    }
    if flexible {
        buf::put_empty_tagged_fields(buf);
    }
    Ok(())
}

fn encode_offset_fetch_borrowed_groups<'a, I, J>(
    buf: &mut BytesMut,
    version: i16,
    errors: &HashMap<String, i16>,
    response_data: I,
    throttle_time_ms: i32,
) -> Result<()>
where
    I: IntoIterator<Item = (&'a str, J)>,
    J: IntoIterator<Item = (&'a str, FetchedOffset)>,
{
    let flexible = offset_fetch_flexible(version)?;
    let mut groups = Vec::new();
    for (group_id, partitions) in response_data {
        let Some(&error_code) = errors.get(group_id) else {
            return Err(Error::protocol(format!(
                "no group named {group_id} in OffsetFetchResponse errors"
            )));
        };
        let mut topics: Vec<(&str, Vec<FetchedOffset>)> = Vec::new();
        let mut slots: HashMap<&str, usize> = HashMap::new();
        for (topic, partition) in partitions {
            if let Some(&slot) = slots.get(topic) {
                if let Some((_, parts)) = topics.get_mut(slot) {
                    parts.push(partition);
                    continue;
                }
            }
            let slot = topics.len();
            let _ = slots.insert(topic, slot);
            topics.push((topic, vec![partition]));
        }
        groups.push(BorrowedFetchedGroup {
            group_id,
            error_code,
            topics,
        });
    }
    if version < 8 && groups.len() > 1 {
        return Err(Error::Unsupported(format!(
            "Version {version} of OffsetFetchResponse only supports one group."
        )));
    }
    if version >= 3 {
        buf.put_i32(throttle_time_ms);
    }
    if version <= 7 {
        let first = groups.first();
        let topics = first.map(|group| group.topics.as_slice()).unwrap_or(&[]);
        let error_code = first.map(|group| group.error_code).unwrap_or(0);
        encode_fetched_offset_groups(buf, version, flexible, topics)?;
        if version >= 2 {
            buf.put_i16(error_code);
        }
    } else {
        buf::put_array_len(buf, true, Some(groups.len()))?;
        for group in &groups {
            buf::put_compact_string(buf, Some(group.group_id))?;
            encode_fetched_offset_groups(buf, version, true, &group.topics)?;
            buf.put_i16(group.error_code);
            buf::put_empty_tagged_fields(buf);
        }
    }
    if flexible {
        buf::put_empty_tagged_fields(buf);
    }
    Ok(())
}

fn encode_offset_fetch_borrowed_partitions<'a, I>(
    buf: &mut BytesMut,
    version: i16,
    error_code: i16,
    response_data: I,
    throttle_time_ms: i32,
) -> Result<()>
where
    I: IntoIterator<Item = (&'a str, FetchedOffset)>,
{
    let flexible = offset_fetch_flexible(version)?;
    let mut groups: Vec<(&str, Vec<FetchedOffset>)> = Vec::new();
    let mut slots: HashMap<&str, usize> = HashMap::new();
    for (topic, partition) in response_data {
        if let Some(&slot) = slots.get(topic) {
            if let Some((_, parts)) = groups.get_mut(slot) {
                parts.push(partition);
                continue;
            }
        }
        let slot = groups.len();
        let _ = slots.insert(topic, slot);
        groups.push((topic, vec![partition]));
    }
    if version >= 3 {
        buf.put_i32(throttle_time_ms);
    }
    if version <= 7 {
        encode_fetched_offset_groups(buf, version, flexible, &groups)?;
        if version >= 2 {
            buf.put_i16(error_code);
        }
    } else {
        buf::put_array_len(buf, true, Some(1))?;
        buf::put_compact_string(buf, Some(""))?;
        encode_fetched_offset_groups(buf, version, true, &groups)?;
        buf.put_i16(error_code);
        buf::put_empty_tagged_fields(buf);
    }
    if flexible {
        buf::put_empty_tagged_fields(buf);
    }
    Ok(())
}

fn encode_fetched_offset_groups(
    buf: &mut BytesMut,
    version: i16,
    flexible: bool,
    topics: &[(&str, Vec<FetchedOffset>)],
) -> Result<()> {
    buf::put_array_len(buf, flexible, Some(topics.len()))?;
    for (topic, parts) in topics {
        buf::put_string(buf, flexible, Some(topic))?;
        buf::put_array_len(buf, flexible, Some(parts.len()))?;
        for partition in parts {
            buf.put_i32(partition.partition);
            buf.put_i64(partition.offset);
            if version >= 5 {
                buf.put_i32(partition.leader_epoch);
            }
            let metadata = if partition.metadata.is_empty() {
                None
            } else {
                Some(partition.metadata.as_str())
            };
            buf::put_string(buf, flexible, metadata)?;
            buf.put_i16(partition.error_code);
            if flexible {
                buf::put_empty_tagged_fields(buf);
            }
        }
        if flexible {
            buf::put_empty_tagged_fields(buf);
        }
    }
    Ok(())
}

fn encode_fetched_offset_topics(
    buf: &mut BytesMut,
    version: i16,
    flexible: bool,
    topics: &[FetchedOffsetTopic],
) -> crate::error::Result<()> {
    buf::put_array_len(buf, flexible, Some(topics.len()))?;
    for topic in topics {
        write_fetched_offset_topic(buf, version, flexible, topic)?;
    }
    Ok(())
}

fn write_fetched_offset_topic(
    buf: &mut BytesMut,
    version: i16,
    flexible: bool,
    topic: &FetchedOffsetTopic,
) -> Result<()> {
    buf::put_string(buf, flexible, Some(&topic.topic))?;
    buf::put_array_len(buf, flexible, Some(topic.partitions.len()))?;
    for partition in &topic.partitions {
        write_fetched_offset_partition(buf, version, flexible, partition)?;
    }
    if flexible {
        buf::put_empty_tagged_fields(buf);
    }
    Ok(())
}

fn write_fetched_offset_partition(
    buf: &mut BytesMut,
    version: i16,
    flexible: bool,
    partition: &FetchedOffset,
) -> Result<()> {
    buf.put_i32(partition.partition);
    buf.put_i64(partition.offset);
    if version >= 5 {
        buf.put_i32(partition.leader_epoch);
    }
    let metadata = if partition.metadata.is_empty() {
        None
    } else {
        Some(partition.metadata.as_str())
    };
    buf::put_string(buf, flexible, metadata)?;
    buf.put_i16(partition.error_code);
    if flexible {
        buf::put_empty_tagged_fields(buf);
    }
    Ok(())
}

fn decode_fetched_offset_topics<B: Buf>(
    buf: &mut B,
    version: i16,
    flexible: bool,
) -> Result<Vec<FetchedOffsetTopic>> {
    let n = buf::get_array_len(buf, flexible)?.unwrap_or(0);
    let mut topics = Vec::with_capacity(n);
    for _ in 0..n {
        let topic = buf::get_string(buf, flexible)?.unwrap_or_default();
        let pn = buf::get_array_len(buf, flexible)?.unwrap_or(0);
        let mut partitions = Vec::with_capacity(pn);
        pull_fetched_offsets(buf, version, flexible, &mut partitions, pn)?;
        if flexible {
            buf::skip_tagged_fields(buf)?;
        }
        topics.push(FetchedOffsetTopic { topic, partitions });
    }
    Ok(topics)
}

fn pull_fetched_offsets<B: Buf>(
    buf: &mut B,
    version: i16,
    flexible: bool,
    partitions: &mut Vec<FetchedOffset>,
    count: usize,
) -> Result<()> {
    for _ in 0..count {
        let partition = buf::get_i32(buf)?;
        let offset = buf::get_i64(buf)?;
        let leader_epoch = if version >= 5 {
            buf::get_i32(buf)?
        } else {
            RecordBatch::NO_PARTITION_LEADER_EPOCH
        };
        let metadata = buf::get_string(buf, flexible)?.unwrap_or_default();
        let error_code = buf::get_i16(buf)?;
        if flexible {
            buf::skip_tagged_fields(buf)?;
        }
        partitions.push(FetchedOffset {
            partition,
            offset,
            leader_epoch,
            metadata,
            error_code,
        });
    }
    Ok(())
}

/// Encode OffsetFetch v1–v9.
///
/// Kafka 4.0 JSON: `validVersions: "1-9"`, `flexibleVersions: "6+"`.
/// v1–v5 request is GroupId, Topics (v2–v5 match when Topics is
/// non-null). v2–v7 Topics is nullable (`None` = all committed
/// partitions). v7 RequireStable. v8 Groups (nullable Topics per
/// group; one or more). v9 MemberId / MemberEpoch.
/// This crate speaks 1–9. v0 and v10+ are not spoken. Null Topics
/// is v2+; v1 is Java `UnsupportedVersionException`. For several groups
/// on v8+, use [`encode_offset_fetch_groups_request`].
///
/// Java `OffsetFetchRequest.Builder.build` rejects null Topics below v2.
pub fn encode_offset_fetch_request(
    buf: &mut BytesMut,
    version: i16,
    group_id: &str,
    member_id: Option<&str>,
    member_epoch: i32,
    require_stable: bool,
    topics: Option<&[OffsetFetchTopic]>,
) -> crate::error::Result<()> {
    let flexible = offset_fetch_flexible(version)?;
    if version < 2 && topics.is_none() {
        return Err(Error::Unsupported(format!(
            "The broker only supports OffsetFetchRequest v{version}, but we need v2 or newer to request all topic partitions."
        )));
    }
    if version <= 7 {
        buf::put_string(buf, flexible, Some(group_id))?;
        encode_offset_fetch_topics(buf, flexible, topics)?;
        if version >= 7 {
            buf.put_u8(u8::from(require_stable));
        }
        if flexible {
            buf::put_empty_tagged_fields(buf);
        }
        return Ok(());
    }
    encode_offset_fetch_group_item(
        buf,
        version,
        true,
        group_id,
        member_id,
        member_epoch,
        topics,
    )?;
    buf.put_u8(u8::from(require_stable));
    buf::put_empty_tagged_fields(buf);
    Ok(())
}

fn encode_offset_fetch_group_item(
    buf: &mut BytesMut,
    version: i16,
    write_array_len: bool,
    group_id: &str,
    member_id: Option<&str>,
    member_epoch: i32,
    topics: Option<&[OffsetFetchTopic]>,
) -> crate::error::Result<()> {
    if write_array_len {
        buf::put_array_len(buf, true, Some(1))?;
    }
    buf::put_compact_string(buf, Some(group_id))?;
    if version >= 9 {
        buf::put_compact_string(buf, member_id)?;
        buf.put_i32(member_epoch);
    }
    encode_offset_fetch_topics(buf, true, topics)?;
    buf::put_empty_tagged_fields(buf);
    Ok(())
}

/// Encode OffsetFetch v8–v9 with a Groups array of N (KIP-709).
///
/// v1–v7 return an error. More than one group below v8 is Java
/// `NoBatchedOffsetFetchRequestException`. A single group below v8
/// is a protocol error (`does not support Groups`; use
/// [`encode_offset_fetch_request`]). Null Topics per group is allowed.
/// Empty `groups` writes Groups length 0.
pub fn encode_offset_fetch_groups_request(
    buf: &mut BytesMut,
    version: i16,
    groups: &[OffsetFetchGroup],
    require_stable: bool,
) -> crate::error::Result<()> {
    let _flexible = offset_fetch_flexible(version)?;
    if version < 8 {
        if groups.len() > 1 {
            return Err(Error::Unsupported(format!(
                "Broker does not support batching groups for fetch offset request on version {version}"
            )));
        }
        return Err(Error::protocol(format!(
            "OffsetFetch version {version} does not support Groups"
        )));
    }
    buf::put_array_len(buf, true, Some(groups.len()))?;
    for group in groups {
        encode_offset_fetch_group_item(
            buf,
            version,
            false,
            &group.group_id,
            group.member_id.as_deref(),
            group.member_epoch,
            group.topics.as_deref(),
        )?;
    }
    buf.put_u8(u8::from(require_stable));
    buf::put_empty_tagged_fields(buf);
    Ok(())
}

/// Decode OffsetFetch: `(group_id, topics, require_stable)`.
///
/// `topics` is `None` when the request used a null Topics array (v2+;
/// all committed partitions). v8+ with several groups returns the first
/// group. For every group, use [`decode_offset_fetch_groups_request`].
pub fn decode_offset_fetch_request<B: Buf>(
    buf: &mut B,
    version: i16,
) -> Result<(String, Option<Vec<OffsetFetchTopic>>, bool)> {
    let (groups, require_stable) = decode_offset_fetch_groups_request(buf, version)?;
    let first = groups
        .into_iter()
        .next()
        .unwrap_or_else(|| OffsetFetchGroup {
            group_id: String::new(),
            member_id: None,
            member_epoch: -1,
            topics: None,
        });
    Ok((first.group_id, first.topics, require_stable))
}

/// Decode OffsetFetch v1–v9: every group plus RequireStable.
///
/// v1–v7 yield one group (GroupId + Topics). v8+ yields the Groups array.
pub fn decode_offset_fetch_groups_request<B: Buf>(
    buf: &mut B,
    version: i16,
) -> Result<(Vec<OffsetFetchGroup>, bool)> {
    let flexible = offset_fetch_flexible(version)?;
    let groups = if version <= 7 {
        let group_id = buf::get_string(buf, flexible)?.unwrap_or_default();
        let topics = decode_offset_fetch_topics(buf, flexible)?;
        vec![OffsetFetchGroup {
            group_id,
            member_id: None,
            member_epoch: -1,
            topics,
        }]
    } else {
        let n = buf::get_array_len(buf, true)?.unwrap_or(0);
        let mut groups = Vec::with_capacity(n);
        for _ in 0..n {
            let group_id = buf::get_compact_string(buf)?.unwrap_or_default();
            let (member_id, member_epoch) = if version >= 9 {
                (buf::get_compact_string(buf)?, buf::get_i32(buf)?)
            } else {
                (None, -1)
            };
            let topics = decode_offset_fetch_topics(buf, true)?;
            buf::skip_tagged_fields(buf)?;
            groups.push(OffsetFetchGroup {
                group_id,
                member_id,
                member_epoch,
                topics,
            });
        }
        groups
    };
    let require_stable = if version >= 7 {
        buf::get_bool(buf)?
    } else {
        false
    };
    if flexible {
        buf::skip_tagged_fields(buf)?;
    }
    Ok((groups, require_stable))
}

/// Encode OffsetFetch v1–v9. Throttle is `0` on v3+. Top-level error is v2–v7.
pub fn encode_offset_fetch_response(
    buf: &mut BytesMut,
    version: i16,
    group_id: &str,
    topics: &[FetchedOffsetTopic],
    error: i16,
) -> crate::error::Result<()> {
    write_offset_fetch_groups(buf, version, &[(group_id, topics, error)], 0)
}

/// Encode OffsetFetch v1–v9 for every group (KIP-709 on v8+).
///
/// v1–v7 write the first group's Topics and ErrorCode. More than one
/// group below v8 is Java `UnsupportedVersionException`. Empty `groups`
/// writes an empty Topics array (v1–v7) or Groups length 0 (v8+).
/// Throttle is `0` on v3+.
pub fn encode_offset_fetch_groups_response(
    buf: &mut BytesMut,
    version: i16,
    groups: &[OffsetFetchGroupResult],
) -> crate::error::Result<()> {
    encode_offset_fetch_groups_response_with_throttle(buf, version, groups, 0)
}

/// Encode OffsetFetch v1–v9 with ThrottleTimeMs.
///
/// Below v3 ThrottleTimeMs is omitted even when the body has a non-zero
/// value. Decode fills `0`. v1–v7 write the first group's Topics and
/// ErrorCode. More than one group below v8 is Java
/// `UnsupportedVersionException`. v6+ is flexible.
pub fn encode_offset_fetch_groups_response_with_throttle(
    buf: &mut BytesMut,
    version: i16,
    groups: &[OffsetFetchGroupResult],
    throttle_time_ms: i32,
) -> crate::error::Result<()> {
    let groups: Vec<_> = groups
        .iter()
        .map(|group| {
            (
                group.group_id.as_str(),
                group.topics.as_slice(),
                group.error_code,
            )
        })
        .collect();
    write_offset_fetch_groups(buf, version, &groups, throttle_time_ms)
}

/// Write `(group ID, topics, error code)` groups.
fn write_offset_fetch_groups(
    buf: &mut BytesMut,
    version: i16,
    groups: &[(&str, &[FetchedOffsetTopic], i16)],
    throttle_time_ms: i32,
) -> Result<()> {
    let flexible = offset_fetch_flexible(version)?;
    if version < 8 && groups.len() > 1 {
        return Err(Error::Unsupported(format!(
            "Version {version} of OffsetFetchResponse only supports one group."
        )));
    }
    if version >= 3 {
        buf.put_i32(throttle_time_ms);
    }
    if version <= 7 {
        let (_, topics, error) = groups.first().copied().unwrap_or(("", &[], 0));
        encode_fetched_offset_topics(buf, version, flexible, topics)?;
        if version >= 2 {
            buf.put_i16(error);
        }
    } else {
        buf::put_array_len(buf, true, Some(groups.len()))?;
        for (group_id, topics, error) in groups {
            buf::put_compact_string(buf, Some(group_id))?;
            encode_fetched_offset_topics(buf, version, true, topics)?;
            buf.put_i16(*error);
            buf::put_empty_tagged_fields(buf);
        }
    }
    if flexible {
        buf::put_empty_tagged_fields(buf);
    }
    Ok(())
}

/// Decode OffsetFetch. Top-level / group error is [`crate::error::Error::Broker`].
/// Throttle is v3+. Top-level error is v2–v7. Leader epoch is v5+.
/// v8+ with several groups returns the first group. For every group,
/// use [`decode_offset_fetch_groups_response`].
pub fn decode_offset_fetch_response<B: Buf>(
    buf: &mut B,
    version: i16,
) -> Result<Vec<FetchedOffsetTopic>> {
    let (groups, ..) = decode_offset_fetch_groups_response(buf, version)?;
    let first = groups.into_iter().next().unwrap_or(OffsetFetchGroupResult {
        group_id: String::new(),
        topics: Vec::new(),
        error_code: 0,
    });
    if first.error_code != 0 {
        return Err(crate::error::Error::broker(first.error_code, "OffsetFetch"));
    }
    Ok(first.topics)
}

/// Decode OffsetFetch v1–v9: `(groups, throttle_time_ms)`.
///
/// Does not fail on a non-zero group ErrorCode; callers decide. Below v3
/// ThrottleTimeMs is omitted; decode fills `0`. v1–v7 yield one group
/// with an empty `group_id`.
pub fn decode_offset_fetch_groups_response<B: Buf>(
    buf: &mut B,
    version: i16,
) -> Result<(Vec<OffsetFetchGroupResult>, i32)> {
    let flexible = offset_fetch_flexible(version)?;
    let throttle_time_ms = if version >= 3 { buf::get_i32(buf)? } else { 0 };
    let groups = if version <= 7 {
        let topics = decode_fetched_offset_topics(buf, version, flexible)?;
        let error_code = if version >= 2 { buf::get_i16(buf)? } else { 0 };
        vec![OffsetFetchGroupResult {
            group_id: String::new(),
            topics,
            error_code,
        }]
    } else {
        let n = buf::get_array_len(buf, true)?.unwrap_or(0);
        let mut groups = Vec::with_capacity(n);
        for _ in 0..n {
            let group_id = buf::get_compact_string(buf)?.unwrap_or_default();
            let topics = decode_fetched_offset_topics(buf, version, true)?;
            let error_code = buf::get_i16(buf)?;
            buf::skip_tagged_fields(buf)?;
            groups.push(OffsetFetchGroupResult {
                group_id,
                topics,
                error_code,
            });
        }
        groups
    };
    if flexible {
        buf::skip_tagged_fields(buf)?;
    }
    Ok((groups, throttle_time_ms))
}

#[cfg(test)]
mod tests;
