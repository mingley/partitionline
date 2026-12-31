//! ShareGroupDescribe codec.

use std::collections::HashMap;
use std::fmt;

use bytes::{Buf, BufMut, BytesMut};

use super::consumer_groups::AUTHORIZED_OPERATIONS_OMITTED;
use crate::error::{Error, Result};
use crate::protocol::buf;

/// One assigned topic in ShareGroupDescribe (api 77) Assignment.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ShareGroupTopicPartitions {
    /// Topic id (UUID), or zeros.
    pub topic_id: [u8; 16],
    /// Topic name.
    pub topic_name: String,
    /// Partitions in this topic.
    pub partitions: Vec<i32>,
}

impl ShareGroupTopicPartitions {
    /// Construct [`Self`].
    pub fn new(topic_id: [u8; 16], topic_name: impl Into<String>, partitions: Vec<i32>) -> Self {
        Self {
            topic_id,
            topic_name: topic_name.into(),
            partitions,
        }
    }

    /// Topic id (UUID), or zeros.
    #[must_use]
    pub fn topic_id(&self) -> [u8; 16] {
        self.topic_id
    }

    /// Topic name.
    #[must_use]
    pub fn topic_name(&self) -> &str {
        self.topic_name.as_str()
    }

    /// Partition indexes in this assignment.
    #[must_use]
    pub fn partitions(&self) -> &[i32] {
        &self.partitions
    }
}

/// Current assignment for one described share-group member.
///
/// [`std::fmt::Display`] is Java `ShareMemberAssignment.toString` (comma-no-space
/// `topic-partition` list).
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct ShareGroupAssignment {
    /// Assigned topic partitions.
    pub topic_partitions: Vec<ShareGroupTopicPartitions>,
}

impl ShareGroupAssignment {
    /// Construct [`Self`].
    pub fn new(topic_partitions: Vec<ShareGroupTopicPartitions>) -> Self {
        Self { topic_partitions }
    }

    /// Java `ShareMemberAssignment.topicPartitions`.
    #[must_use]
    pub fn topic_partitions(&self) -> &[ShareGroupTopicPartitions] {
        &self.topic_partitions
    }
}

impl fmt::Display for ShareGroupAssignment {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("(topicPartitions=")?;
        let mut first = true;
        for topic in self.topic_partitions() {
            for partition in topic.partitions() {
                if !first {
                    f.write_str(",")?;
                }
                first = false;
                write!(f, "{}-{}", topic.topic_name(), partition)?;
            }
        }
        f.write_str(")")
    }
}

/// One member in a ShareGroupDescribe v0–v1 group.
///
/// Java `ShareMemberDescription`. Official member fields are MemberId,
/// RackId, MemberEpoch, ClientId, ClientHost, SubscribedTopicNames,
/// Assignment. There is no InstanceId, SubscribedTopicRegex,
/// TargetAssignment, or MemberType.
///
/// [`std::fmt::Display`] is Java `ShareMemberDescription.toString` (memberId,
/// clientId, host, assignment; omits rack, epoch, and subscriptions).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ShareGroupMember {
    /// Group member id.
    pub member_id: String,
    /// Client rack, when known.
    pub rack_id: Option<String>,
    /// Member epoch (KIP-848 / share).
    pub member_epoch: i32,
    /// Kafka `client.id`.
    pub client_id: String,
    /// Client host as seen by the broker.
    pub client_host: String,
    /// Subscribed topic names.
    pub subscribed_topic_names: Vec<String>,
    /// Assigned partitions for this member.
    pub assignment: ShareGroupAssignment,
}

impl ShareGroupMember {
    /// Construct [`Self`].
    pub fn new(
        member_id: impl Into<String>,
        member_epoch: i32,
        client_id: impl Into<String>,
        client_host: impl Into<String>,
    ) -> Self {
        Self {
            member_id: member_id.into(),
            rack_id: None,
            member_epoch,
            client_id: client_id.into(),
            client_host: client_host.into(),
            subscribed_topic_names: Vec::new(),
            assignment: ShareGroupAssignment::default(),
        }
    }

    /// Java `ShareMemberDescription.consumerId`.
    #[must_use]
    pub fn member_id(&self) -> &str {
        self.member_id.as_str()
    }

    /// Java `ShareMemberDescription.clientId`.
    #[must_use]
    pub fn client_id(&self) -> &str {
        self.client_id.as_str()
    }

    /// Java `ShareMemberDescription.host`.
    #[must_use]
    pub fn host(&self) -> &str {
        self.client_host.as_str()
    }

    /// Java `ShareMemberDescription.assignment`.
    #[must_use]
    pub fn assignment(&self) -> &ShareGroupAssignment {
        &self.assignment
    }
}

impl fmt::Display for ShareGroupMember {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("(memberId=")?;
        f.write_str(self.member_id())?;
        f.write_str(", clientId=")?;
        f.write_str(self.client_id())?;
        f.write_str(", host=")?;
        f.write_str(self.host())?;
        f.write_str(", assignment=")?;
        write!(f, "{}", self.assignment())?;
        f.write_str(")")
    }
}

/// One described group in ShareGroupDescribe (api 77) v0–v1.
///
/// Java `ShareGroupDescription` (without `coordinator`, which Java fills
/// from the hop node). ErrorCode sits here, not at the top of the
/// response body.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DescribedShareGroup {
    /// Kafka error code (`0` is success).
    pub error_code: i16,
    /// Broker error message, when present.
    pub error_message: Option<String>,
    /// Kafka `group.id`.
    pub group_id: String,
    /// Group state name from the broker.
    pub group_state: String,
    /// Group epoch.
    pub group_epoch: i32,
    /// Assignment epoch.
    pub assignment_epoch: i32,
    /// Assignor name.
    pub assignor_name: String,
    /// Group members.
    pub members: Vec<ShareGroupMember>,
    /// Bitfield of authorized operations, or `AUTHORIZED_OPERATIONS_OMITTED`.
    pub authorized_operations: i32,
}

impl DescribedShareGroup {
    /// Construct [`Self`].
    pub fn new(group_id: impl Into<String>, error_code: i16) -> Self {
        Self {
            error_code,
            error_message: None,
            group_id: group_id.into(),
            group_state: String::new(),
            group_epoch: 0,
            assignment_epoch: 0,
            assignor_name: String::new(),
            members: Vec::new(),
            authorized_operations: AUTHORIZED_OPERATIONS_OMITTED,
        }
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

    /// Java `ShareGroupDescription.groupId`.
    #[must_use]
    pub fn group_id(&self) -> &str {
        self.group_id.as_str()
    }

    /// Group state name from the broker.
    #[must_use]
    pub fn group_state(&self) -> &str {
        self.group_state.as_str()
    }

    /// Group epoch.
    #[must_use]
    pub fn group_epoch(&self) -> i32 {
        self.group_epoch
    }

    /// Assignment epoch.
    #[must_use]
    pub fn assignment_epoch(&self) -> i32 {
        self.assignment_epoch
    }

    /// Assignor name.
    #[must_use]
    pub fn assignor_name(&self) -> &str {
        self.assignor_name.as_str()
    }

    /// Java `ShareGroupDescription.members`.
    #[must_use]
    pub fn members(&self) -> &[ShareGroupMember] {
        &self.members
    }

    /// Java `ShareGroupDescription.authorizedOperations`.
    #[must_use]
    pub fn authorized_operations(&self) -> i32 {
        self.authorized_operations
    }
}

/// Whether `version` of ShareGroupDescribe is flexible.
///
/// Kafka 4.0 JSON (`apiKey: 77`, `validVersions: "0"`,
/// `flexibleVersions: "0+"`, `latestVersionUnstable: true`) and Kafka
/// 4.1 JSON (`validVersions: "1"` — v0 removed) use the same request
/// and response fields. This crate speaks 0–1.
fn share_group_describe_flexible(version: i16) -> Result<bool> {
    match version {
        0..=1 => Ok(true),
        other => Err(Error::protocol(format!(
            "ShareGroupDescribe version {other} is not implemented"
        ))),
    }
}

/// Java `ShareGroupDescribeResponse` helpers.
pub struct ShareGroupDescribeResponse;

impl ShareGroupDescribeResponse {
    /// Java `ShareGroupDescribeResponse.errorCounts`.
    ///
    /// Counts per-group error codes (including `NONE`). There is no
    /// top-level `errorCode`.
    #[must_use]
    pub fn error_counts(groups: &[DescribedShareGroup]) -> HashMap<i16, i32> {
        let mut counts = HashMap::new();
        for group in groups {
            let count = counts.entry(group.error_code).or_insert(0);
            *count += 1;
        }
        counts
    }
}

/// Java `ShareGroupDescribeRequest` helpers.
pub struct ShareGroupDescribeRequest;

impl ShareGroupDescribeRequest {
    /// Java `ShareGroupDescribeRequest.getErrorDescribedGroupList`.
    ///
    /// Each group is [`DescribedShareGroup::new`] (GroupId + ErrorCode).
    /// JSON defaults match: `ErrorMessage` null, empty state / assignor
    /// strings, epoch `0`, empty Members, and
    /// [`AUTHORIZED_OPERATIONS_OMITTED`]. This is not
    /// [`Self::error_response`] / ConsumerGroupDescribe
    /// `getErrorDescribedGroupList`.
    #[must_use]
    pub fn error_described_group_list<I>(group_ids: I, error_code: i16) -> Vec<DescribedShareGroup>
    where
        I: IntoIterator,
        I::Item: Into<String>,
    {
        group_ids
            .into_iter()
            .map(|id| DescribedShareGroup::new(id, error_code))
            .collect()
    }

    /// Java `ShareGroupDescribeRequest.getErrorResponse`.
    ///
    /// Groups copy ids through [`Self::error_described_group_list`].
    /// `ErrorMessage` stays the JSON default (`null`); official Java
    /// `getErrorResponse` does not set it (4.1
    /// `getErrorDescribedGroupList` sets English `Errors.message`).
    /// Request `IncludeAuthorizedOperations` is not copied.
    /// ThrottleTimeMs is JSON `0+` (written on every spoken version
    /// from `throttle_time_ms`). Convenience encode still writes `0`.
    /// Official Java `getErrorResponse` sets `throttleTimeMs` from the
    /// argument. This is not [`Self::error_described_group_list`] /
    /// [`ShareGroupDescribeResponse::error_counts`] /
    /// ConsumerGroupDescribe `getErrorResponse` / DescribeGroups
    /// `getErrorResponse`.
    pub fn error_response<I>(
        buf: &mut BytesMut,
        version: i16,
        group_ids: I,
        error_code: i16,
        throttle_time_ms: i32,
    ) -> crate::error::Result<()>
    where
        I: IntoIterator,
        I::Item: Into<String>,
    {
        encode_share_group_describe_response_with_throttle(
            buf,
            version,
            &Self::error_described_group_list(group_ids, error_code),
            throttle_time_ms,
        )
    }
}

/// Encode a ShareGroupDescribe request (`version` 0–1).
///
/// Official Apache JSON (`apiKey: 77`, request `listeners: ["broker"]`,
/// Kafka 4.0 `validVersions: "0"` / Kafka 4.1 `"1"`,
/// `flexibleVersions: "0+"`). kafka-protocol 0.18.0
/// (`ShareGroupDescribeRequest` / `ShareGroupDescribeResponse`)
/// `VERSIONS` min=1 max=1 names only the 4.1-stable version; Kafka 4.0
/// still advertises v0. This crate speaks 0–1. Request and response
/// fields are identical on v0 and v1. Request encode used
/// `features = ["client"]`; response encode used `broker`.
/// Official listed errors (`ShareGroupDescribeResponse.json` /
/// `ShareGroupDescribeResponse.java`): `GROUP_AUTHORIZATION_FAILED`,
/// `TOPIC_AUTHORIZATION_FAILED` (commented as v1+ in 4.1 JSON; not a
/// wire field), `NOT_COORDINATOR` (16), `COORDINATOR_NOT_AVAILABLE`,
/// `COORDINATOR_LOAD_IN_PROGRESS`, `INVALID_GROUP_ID`,
/// `GROUP_ID_NOT_FOUND`, `INVALID_REQUEST`.
/// Request: compact `GroupIds`, `IncludeAuthorizedOperations` BOOLEAN,
/// tagged. Response: `ThrottleTimeMs` INT32, compact `Groups` of
/// `{ErrorCode INT16, compact nullable ErrorMessage, GroupId,
/// GroupState, GroupEpoch INT32, AssignmentEpoch INT32, AssignorName,
/// compact Members of {MemberId, compact nullable RackId, MemberEpoch
/// INT32, ClientId, ClientHost, compact SubscribedTopicNames,
/// Assignment, tagged}, AuthorizedOperations INT32, tagged}`, tagged.
/// Assignment is compact TopicPartitions of `{TopicId UUID, TopicName,
/// compact Partitions INT32[], tagged}`. **ErrorCode is per-group**,
/// the first field of each DescribedGroup — not a top-level code after
/// throttle. Measured independently from kafka-protocol 0.18.0
/// (`broker` encodes the response) on leftover-empty fixture group
/// `"g"`: the first-group ErrorCode is the INT16 at **bytes 5–6**,
/// after throttle and the compact groups length — not bytes 4–5
/// (ListGroups / DescribeClientQuotas top-level), 7–8 (DeleteGroups
/// after GroupId), or 12–13 (DescribeProducers first partition).
/// Official Java `DescribeShareGroupsHandler` looks up
/// `CoordinatorType.GROUP` (`FindCoordinator` `key_type=0`). Official
/// FindCoordinator JSON names SHARE (`key_type=2`) for the share-state
/// key `"groupId:topicId:partition"` (v6), which this API does not use.
/// Because `NOT_COORDINATOR` (16) is listed, this is a
/// share-group coordinator hop (group coordinator), not a controller
/// hop and not a partition-leader hop.
pub fn encode_share_group_describe_request(
    buf: &mut BytesMut,
    version: i16,
    group_ids: &[String],
    include_authorized_operations: bool,
) -> crate::error::Result<()> {
    encode_share_group_describe_ids(buf, version, group_ids, include_authorized_operations)
}

/// Encode ShareGroupDescribe from caller group ids.
pub(crate) fn encode_share_group_describe_ids<T: AsRef<str>>(
    buf: &mut BytesMut,
    version: i16,
    group_ids: &[T],
    include_authorized_operations: bool,
) -> crate::error::Result<()> {
    let flexible = share_group_describe_flexible(version)?;
    buf::put_array_len(buf, flexible, Some(group_ids.len()))?;
    for id in group_ids {
        buf::put_string(buf, flexible, Some(id.as_ref()))?;
    }
    buf.put_u8(u8::from(include_authorized_operations));
    if flexible {
        buf::put_empty_tagged_fields(buf);
    }
    Ok(())
}

/// Decode a ShareGroupDescribe request (`version` 0–1).
pub fn decode_share_group_describe_request<B: Buf>(
    buf: &mut B,
    version: i16,
) -> Result<(Vec<String>, bool)> {
    let flexible = share_group_describe_flexible(version)?;
    let n = buf::get_array_len(buf, flexible)?.unwrap_or(0);
    let mut group_ids = Vec::with_capacity(n);
    for _ in 0..n {
        group_ids.push(buf::get_string(buf, flexible)?.unwrap_or_default());
    }
    let include_authorized_operations = buf::get_bool(buf)?;
    if flexible {
        buf::skip_tagged_fields(buf)?;
    }
    Ok((group_ids, include_authorized_operations))
}

fn encode_share_group_assignment(
    buf: &mut BytesMut,
    assignment: &ShareGroupAssignment,
    flexible: bool,
) -> crate::error::Result<()> {
    buf::put_array_len(buf, flexible, Some(assignment.topic_partitions.len()))?;
    for tp in &assignment.topic_partitions {
        buf.extend_from_slice(&tp.topic_id);
        buf::put_string(buf, flexible, Some(&tp.topic_name))?;
        buf::put_array_len(buf, flexible, Some(tp.partitions.len()))?;
        for p in &tp.partitions {
            buf.put_i32(*p);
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

fn decode_share_group_assignment<B: Buf>(
    buf: &mut B,
    flexible: bool,
) -> Result<ShareGroupAssignment> {
    let n = buf::get_array_len(buf, flexible)?.unwrap_or(0);
    let mut topic_partitions = Vec::with_capacity(n);
    for _ in 0..n {
        let topic_id = buf::get_uuid(buf)?;
        let topic_name = buf::get_string(buf, flexible)?.unwrap_or_default();
        let pn = buf::get_array_len(buf, flexible)?.unwrap_or(0);
        let mut partitions = Vec::with_capacity(pn);
        for _ in 0..pn {
            partitions.push(buf::get_i32(buf)?);
        }
        if flexible {
            buf::skip_tagged_fields(buf)?;
        }
        topic_partitions.push(ShareGroupTopicPartitions {
            topic_id,
            topic_name,
            partitions,
        });
    }
    if flexible {
        buf::skip_tagged_fields(buf)?;
    }
    Ok(ShareGroupAssignment { topic_partitions })
}

fn encode_share_group_member(
    buf: &mut BytesMut,
    member: &ShareGroupMember,
    flexible: bool,
) -> crate::error::Result<()> {
    buf::put_string(buf, flexible, Some(&member.member_id))?;
    buf::put_string(buf, flexible, member.rack_id.as_deref())?;
    buf.put_i32(member.member_epoch);
    buf::put_string(buf, flexible, Some(&member.client_id))?;
    buf::put_string(buf, flexible, Some(&member.client_host))?;
    buf::put_array_len(buf, flexible, Some(member.subscribed_topic_names.len()))?;
    for name in &member.subscribed_topic_names {
        buf::put_string(buf, flexible, Some(name))?;
    }
    encode_share_group_assignment(buf, &member.assignment, flexible)?;
    if flexible {
        buf::put_empty_tagged_fields(buf);
    }
    Ok(())
}

fn decode_share_group_member<B: Buf>(buf: &mut B, flexible: bool) -> Result<ShareGroupMember> {
    let member_id = buf::get_string(buf, flexible)?.unwrap_or_default();
    let rack_id = buf::get_string(buf, flexible)?;
    let member_epoch = buf::get_i32(buf)?;
    let client_id = buf::get_string(buf, flexible)?.unwrap_or_default();
    let client_host = buf::get_string(buf, flexible)?.unwrap_or_default();
    let sn = buf::get_array_len(buf, flexible)?.unwrap_or(0);
    let mut subscribed_topic_names = Vec::with_capacity(sn);
    for _ in 0..sn {
        subscribed_topic_names.push(buf::get_string(buf, flexible)?.unwrap_or_default());
    }
    let assignment = decode_share_group_assignment(buf, flexible)?;
    if flexible {
        buf::skip_tagged_fields(buf)?;
    }
    Ok(ShareGroupMember {
        member_id,
        rack_id,
        member_epoch,
        client_id,
        client_host,
        subscribed_topic_names,
        assignment,
    })
}

/// Encode a ShareGroupDescribe response (`version` 0–1).
///
/// ThrottleTimeMs is the JSON default (`0`) on every spoken version
/// (JSON `0+`). v0 and v1 bodies match.
pub fn encode_share_group_describe_response(
    buf: &mut BytesMut,
    version: i16,
    groups: &[DescribedShareGroup],
) -> crate::error::Result<()> {
    encode_share_group_describe_response_with_throttle(buf, version, groups, 0)
}

/// Encode ShareGroupDescribe v0–v1 with ThrottleTimeMs.
///
/// ThrottleTimeMs is JSON `0+`: written on every spoken version.
/// Kafka 4.0 `validVersions` is `"0"`; Kafka 4.1 is `"1"` (v0 removed).
/// This crate speaks 0–1. v0 and v1 bodies match.
pub fn encode_share_group_describe_response_with_throttle(
    buf: &mut BytesMut,
    version: i16,
    groups: &[DescribedShareGroup],
    throttle_time_ms: i32,
) -> crate::error::Result<()> {
    let flexible = share_group_describe_flexible(version)?;
    buf.put_i32(throttle_time_ms);
    buf::put_array_len(buf, flexible, Some(groups.len()))?;
    for g in groups {
        buf.put_i16(g.error_code);
        buf::put_string(buf, flexible, g.error_message.as_deref())?;
        buf::put_string(buf, flexible, Some(&g.group_id))?;
        buf::put_string(buf, flexible, Some(&g.group_state))?;
        buf.put_i32(g.group_epoch);
        buf.put_i32(g.assignment_epoch);
        buf::put_string(buf, flexible, Some(&g.assignor_name))?;
        buf::put_array_len(buf, flexible, Some(g.members.len()))?;
        for m in &g.members {
            encode_share_group_member(buf, m, flexible)?;
        }
        buf.put_i32(g.authorized_operations);
        if flexible {
            buf::put_empty_tagged_fields(buf);
        }
    }
    if flexible {
        buf::put_empty_tagged_fields(buf);
    }
    Ok(())
}

/// Decode a ShareGroupDescribe response (`version` 0–1).
///
/// Returns `(groups, throttle_time_ms)`. ThrottleTimeMs is JSON `0+`
/// (always on the wire).
pub fn decode_share_group_describe_response<B: Buf>(
    buf: &mut B,
    version: i16,
) -> Result<(Vec<DescribedShareGroup>, i32)> {
    let flexible = share_group_describe_flexible(version)?;
    let throttle_time_ms = buf::get_i32(buf)?;
    let n = buf::get_array_len(buf, flexible)?.unwrap_or(0);
    let mut groups = Vec::with_capacity(n);
    for _ in 0..n {
        let error_code = buf::get_i16(buf)?;
        let error_message = buf::get_string(buf, flexible)?;
        let group_id = buf::get_string(buf, flexible)?.unwrap_or_default();
        let group_state = buf::get_string(buf, flexible)?.unwrap_or_default();
        let group_epoch = buf::get_i32(buf)?;
        let assignment_epoch = buf::get_i32(buf)?;
        let assignor_name = buf::get_string(buf, flexible)?.unwrap_or_default();
        let mn = buf::get_array_len(buf, flexible)?.unwrap_or(0);
        let mut members = Vec::with_capacity(mn.min(1024));
        for _ in 0..mn {
            members.push(decode_share_group_member(buf, flexible)?);
        }
        let authorized_operations = buf::get_i32(buf)?;
        if flexible {
            buf::skip_tagged_fields(buf)?;
        }
        groups.push(DescribedShareGroup {
            error_code,
            error_message,
            group_id,
            group_state,
            group_epoch,
            assignment_epoch,
            assignor_name,
            members,
            authorized_operations,
        });
    }
    if flexible {
        buf::skip_tagged_fields(buf)?;
    }
    Ok((groups, throttle_time_ms))
}

#[cfg(test)]
mod tests;
