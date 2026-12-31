//! ConsumerGroupDescribe codec (KIP-848 groups).

use std::collections::HashMap;
use std::fmt;

use bytes::{Buf, BufMut, BytesMut};

use crate::error::{Error, Result};
use crate::protocol::buf;

/// Omitted authorized-operations bitfield (`INT32` min). Official default.
pub const AUTHORIZED_OPERATIONS_OMITTED: i32 = i32::MIN;

/// One assigned topic in ConsumerGroupDescribe (api 69) Assignment.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ConsumerGroupTopicPartitions {
    /// Topic id (UUID), or zeros.
    pub topic_id: [u8; 16],
    /// Topic name.
    pub topic_name: String,
    /// Partitions in this topic.
    pub partitions: Vec<i32>,
}

impl ConsumerGroupTopicPartitions {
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

/// Current or target assignment for one described member.
///
/// [`std::fmt::Display`] is Java `MemberAssignment.toString` (comma-no-space
/// `topic-partition` list).
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct ConsumerGroupAssignment {
    /// Assigned topic partitions.
    pub topic_partitions: Vec<ConsumerGroupTopicPartitions>,
}

impl ConsumerGroupAssignment {
    /// Construct [`Self`].
    pub fn new(topic_partitions: Vec<ConsumerGroupTopicPartitions>) -> Self {
        Self { topic_partitions }
    }

    /// Assigned topic partitions.
    #[must_use]
    pub fn topic_partitions(&self) -> &[ConsumerGroupTopicPartitions] {
        &self.topic_partitions
    }
}

impl fmt::Display for ConsumerGroupAssignment {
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

/// One member in a ConsumerGroupDescribe group.
///
/// Java `MemberDescription` for a [`GroupType::Consumer`](crate::admin::GroupType::Consumer) group.
/// `member_type` is v1+ (`-1` unknown, `0` classic, `1` consumer).
/// v0 decode fills `-1`.
///
/// [`std::fmt::Display`] is Java `MemberDescription.toString`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ConsumerGroupMember {
    /// Group member id.
    pub member_id: String,
    /// Kafka `group.instance.id`, when static membership is set.
    pub instance_id: Option<String>,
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
    /// Subscribed topic regex, when present.
    pub subscribed_topic_regex: Option<String>,
    /// Assigned partitions for this member.
    pub assignment: ConsumerGroupAssignment,
    /// Target assignment (KIP-848).
    pub target_assignment: ConsumerGroupAssignment,
    /// Member type byte from the broker.
    pub member_type: i8,
}

impl ConsumerGroupMember {
    /// Construct [`Self`].
    pub fn new(
        member_id: impl Into<String>,
        member_epoch: i32,
        client_id: impl Into<String>,
        client_host: impl Into<String>,
    ) -> Self {
        Self {
            member_id: member_id.into(),
            instance_id: None,
            rack_id: None,
            member_epoch,
            client_id: client_id.into(),
            client_host: client_host.into(),
            subscribed_topic_names: Vec::new(),
            subscribed_topic_regex: None,
            assignment: ConsumerGroupAssignment::default(),
            target_assignment: ConsumerGroupAssignment::default(),
            member_type: -1,
        }
    }

    /// Java `MemberDescription.consumerId`.
    #[must_use]
    pub fn member_id(&self) -> &str {
        self.member_id.as_str()
    }

    /// Java `MemberDescription.groupInstanceId`.
    #[must_use]
    pub fn group_instance_id(&self) -> Option<&str> {
        self.instance_id.as_deref()
    }

    /// Java `MemberDescription.clientId`.
    #[must_use]
    pub fn client_id(&self) -> &str {
        self.client_id.as_str()
    }

    /// Java `MemberDescription.host`.
    #[must_use]
    pub fn host(&self) -> &str {
        self.client_host.as_str()
    }

    /// Java `MemberDescription.assignment` (api 69 topic partitions).
    #[must_use]
    pub fn assignment(&self) -> &ConsumerGroupAssignment {
        &self.assignment
    }

    /// Java `MemberDescription.targetAssignment` (always present for api 69).
    #[must_use]
    pub fn target_assignment(&self) -> Option<&ConsumerGroupAssignment> {
        Some(&self.target_assignment)
    }

    /// Java `MemberDescription.memberEpoch` (always present for api 69).
    #[must_use]
    pub fn member_epoch(&self) -> Option<i32> {
        Some(self.member_epoch)
    }

    /// Java `MemberDescription.upgraded`.
    ///
    /// [`DescribeConsumerGroupsHandler`](https://github.com/apache/kafka/blob/4.0.0/clients/src/main/java/org/apache/kafka/clients/admin/internals/DescribeConsumerGroupsHandler.java)
    /// maps `MemberType` `-1` to empty, `1` to `true`, and any other
    /// value to `false`.
    #[must_use]
    pub fn upgraded(&self) -> Option<bool> {
        (self.member_type != -1).then_some(self.member_type == 1)
    }
}

impl fmt::Display for ConsumerGroupMember {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("(memberId=")?;
        f.write_str(self.member_id())?;
        f.write_str(", groupInstanceId=")?;
        f.write_str(self.group_instance_id().unwrap_or("null"))?;
        f.write_str(", clientId=")?;
        f.write_str(self.client_id())?;
        f.write_str(", host=")?;
        f.write_str(self.host())?;
        f.write_str(", assignment=")?;
        write!(f, "{}", self.assignment())?;
        f.write_str(", targetAssignment=")?;
        match self.target_assignment() {
            Some(assignment) => write!(f, "Optional[{assignment}]")?,
            None => f.write_str("Optional.empty")?,
        }
        f.write_str(", memberEpoch=")?;
        match self.member_epoch() {
            Some(epoch) => write!(f, "{epoch}")?,
            None => f.write_str("null")?,
        }
        f.write_str(", upgraded=")?;
        match self.upgraded() {
            Some(upgraded) => write!(f, "{upgraded}")?,
            None => f.write_str("null")?,
        }
        f.write_str(")")
    }
}

/// One described group in ConsumerGroupDescribe (api 69).
///
/// ErrorCode sits here, not at the top of the response body.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DescribedConsumerGroup {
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
    pub members: Vec<ConsumerGroupMember>,
    /// Bitfield of authorized operations, or `AUTHORIZED_OPERATIONS_OMITTED`.
    pub authorized_operations: i32,
}

impl DescribedConsumerGroup {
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

    /// Kafka `group.id`.
    #[must_use]
    pub fn group_id(&self) -> &str {
        self.group_id.as_str()
    }

    /// Group state name from the broker.
    #[must_use]
    pub fn group_state(&self) -> &str {
        self.group_state.as_str()
    }

    /// Java `ConsumerGroupDescription.groupEpoch`.
    #[must_use]
    pub fn group_epoch(&self) -> i32 {
        self.group_epoch
    }

    /// Java `ConsumerGroupDescription.targetAssignmentEpoch`.
    #[must_use]
    pub fn assignment_epoch(&self) -> i32 {
        self.assignment_epoch
    }

    /// Java `ConsumerGroupDescription.partitionAssignor`.
    #[must_use]
    pub fn assignor_name(&self) -> &str {
        self.assignor_name.as_str()
    }

    /// Java `ConsumerGroupDescription.members`.
    #[must_use]
    pub fn members(&self) -> &[ConsumerGroupMember] {
        &self.members
    }

    /// Bitfield of authorized operations, or [`AUTHORIZED_OPERATIONS_OMITTED`].
    #[must_use]
    pub fn authorized_operations(&self) -> i32 {
        self.authorized_operations
    }
}

/// Reject ConsumerGroupDescribe versions this crate does not speak.
///
/// Flexible from v0. Kafka 4.0 `validVersions` is `0-1`. This crate
/// speaks 0–1. Request layout is the same on v0 and v1. Response v1
/// adds `MemberType` INT8 (KIP-1099). v2+ is not spoken.
fn consumer_group_describe_spoken(version: i16) -> Result<()> {
    match version {
        0..=1 => Ok(()),
        other => Err(Error::protocol(format!(
            "ConsumerGroupDescribe version {other} is not implemented"
        ))),
    }
}

/// Java `ConsumerGroupDescribeResponse` helpers.
pub struct ConsumerGroupDescribeResponse;

impl ConsumerGroupDescribeResponse {
    /// Java `ConsumerGroupDescribeResponse.errorCounts`.
    ///
    /// Counts per-group error codes (including `NONE`). There is no
    /// top-level `errorCode`.
    #[must_use]
    pub fn error_counts(groups: &[DescribedConsumerGroup]) -> HashMap<i16, i32> {
        let mut counts = HashMap::new();
        for group in groups {
            let count = counts.entry(group.error_code).or_insert(0);
            *count += 1;
        }
        counts
    }
}

/// Java `ConsumerGroupDescribeRequest` helpers.
pub struct ConsumerGroupDescribeRequest;

impl ConsumerGroupDescribeRequest {
    /// Java `ConsumerGroupDescribeRequest.getErrorDescribedGroupList`.
    ///
    /// Each group is [`DescribedConsumerGroup::new`] (GroupId + ErrorCode).
    /// JSON defaults match: `ErrorMessage` null, empty state / assignor
    /// strings, epoch `0`, empty Members, and
    /// [`AUTHORIZED_OPERATIONS_OMITTED`]. This is not
    /// [`Self::error_response`] / ShareGroupDescribe
    /// `getErrorDescribedGroupList`.
    #[must_use]
    pub fn error_described_group_list<I>(
        group_ids: I,
        error_code: i16,
    ) -> Vec<DescribedConsumerGroup>
    where
        I: IntoIterator,
        I::Item: Into<String>,
    {
        group_ids
            .into_iter()
            .map(|id| DescribedConsumerGroup::new(id, error_code))
            .collect()
    }

    /// Java `ConsumerGroupDescribeRequest.getErrorResponse`.
    ///
    /// Groups copy ids through [`Self::error_described_group_list`].
    /// `ErrorMessage` stays the JSON default (`null`); official Java
    /// `getErrorResponse` does not set it. Request
    /// `IncludeAuthorizedOperations` is not copied. ThrottleTimeMs is
    /// JSON `0+` (written on every spoken version from
    /// `throttle_time_ms`). Convenience encode still writes `0`.
    /// Official Java `getErrorResponse` sets `throttleTimeMs` from the
    /// argument. This is not [`Self::error_described_group_list`] /
    /// [`ConsumerGroupDescribeResponse::error_counts`] /
    /// ShareGroupDescribe `getErrorResponse` / DescribeGroups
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
        encode_consumer_group_describe_response_with_throttle(
            buf,
            version,
            &Self::error_described_group_list(group_ids, error_code),
            throttle_time_ms,
        )
    }
}

/// ConsumerGroupDescribe v0–1 (flexible from v0; KIP-848 / KIP-1099).
///
/// Official Apache JSON (`apiKey: 69`, `validVersions: "0-1"`,
/// `flexibleVersions: "0+"`, request listeners `broker`) and
/// kafka-protocol 0.18.0 (`ConsumerGroupDescribeRequest` /
/// `ConsumerGroupDescribeResponse`, `VERSIONS` min=0 max=1). Request
/// encode used `features = ["client"]`; response encode used `broker`.
/// v0 is the same request as v1. Response v1 adds `MemberType`.
/// Request: compact `GroupIds`, `IncludeAuthorizedOperations` BOOLEAN,
/// tagged. Response: `ThrottleTimeMs` INT32, compact `Groups` of
/// `{ErrorCode INT16, compact nullable ErrorMessage, GroupId, GroupState,
/// GroupEpoch INT32, AssignmentEpoch INT32, AssignorName, compact
/// Members of {MemberId, compact nullable InstanceId, compact nullable
/// RackId, MemberEpoch INT32, ClientId, ClientHost, compact
/// SubscribedTopicNames, compact nullable SubscribedTopicRegex,
/// Assignment, TargetAssignment, MemberType INT8 (v1+), tagged},
/// AuthorizedOperations INT32, tagged}`, tagged. Assignment is compact
/// TopicPartitions of `{TopicId UUID, TopicName, compact Partitions
/// INT32[], tagged}`. **ErrorCode is per-group**, the first field of
/// each DescribedGroup — not a top-level code after throttle. Measured
/// independently on leftover-empty fixture group `"g"`: the first-group
/// ErrorCode is the INT16 at **bytes 5–6**, after throttle and the
/// compact groups length — not bytes 4–5 (DescribeClientQuotas) or
/// 12–13 (DescribeProducers first partition). Official response
/// supported errors include `NOT_COORDINATOR`. This is a
/// group-coordinator hop, not a controller hop and not a
/// partition-leader hop.
pub fn encode_consumer_group_describe_request(
    buf: &mut BytesMut,
    version: i16,
    group_ids: &[String],
    include_authorized_operations: bool,
) -> crate::error::Result<()> {
    encode_consumer_group_describe_ids(buf, version, group_ids, include_authorized_operations)
}

/// Encode ConsumerGroupDescribe from caller group ids.
pub(crate) fn encode_consumer_group_describe_ids<T: AsRef<str>>(
    buf: &mut BytesMut,
    version: i16,
    group_ids: &[T],
    include_authorized_operations: bool,
) -> crate::error::Result<()> {
    consumer_group_describe_spoken(version)?;
    buf::put_array_len(buf, true, Some(group_ids.len()))?;
    for id in group_ids {
        buf::put_compact_string(buf, Some(id.as_ref()))?;
    }
    buf.put_u8(u8::from(include_authorized_operations));
    buf::put_empty_tagged_fields(buf);
    Ok(())
}

/// Decode a ConsumerGroupDescribe request.
pub fn decode_consumer_group_describe_request<B: Buf>(
    buf: &mut B,
    version: i16,
) -> Result<(Vec<String>, bool)> {
    consumer_group_describe_spoken(version)?;
    let n = buf::get_array_len(buf, true)?.unwrap_or(0);
    let mut group_ids = Vec::with_capacity(n);
    for _ in 0..n {
        group_ids.push(buf::get_compact_string(buf)?.unwrap_or_default());
    }
    let include_authorized_operations = buf::get_bool(buf)?;
    buf::skip_tagged_fields(buf)?;
    Ok((group_ids, include_authorized_operations))
}

fn encode_consumer_group_assignment(
    buf: &mut BytesMut,
    assignment: &ConsumerGroupAssignment,
) -> crate::error::Result<()> {
    buf::put_array_len(buf, true, Some(assignment.topic_partitions.len()))?;
    for tp in &assignment.topic_partitions {
        buf.extend_from_slice(&tp.topic_id);
        buf::put_compact_string(buf, Some(&tp.topic_name))?;
        buf::put_array_len(buf, true, Some(tp.partitions.len()))?;
        for p in &tp.partitions {
            buf.put_i32(*p);
        }
        buf::put_empty_tagged_fields(buf);
    }
    buf::put_empty_tagged_fields(buf);
    Ok(())
}

fn decode_consumer_group_assignment<B: Buf>(buf: &mut B) -> Result<ConsumerGroupAssignment> {
    let n = buf::get_array_len(buf, true)?.unwrap_or(0);
    let mut topic_partitions = Vec::with_capacity(n);
    for _ in 0..n {
        let topic_id = buf::get_uuid(buf)?;
        let topic_name = buf::get_compact_string(buf)?.unwrap_or_default();
        let pn = buf::get_array_len(buf, true)?.unwrap_or(0);
        let mut partitions = Vec::with_capacity(pn);
        for _ in 0..pn {
            partitions.push(buf::get_i32(buf)?);
        }
        buf::skip_tagged_fields(buf)?;
        topic_partitions.push(ConsumerGroupTopicPartitions {
            topic_id,
            topic_name,
            partitions,
        });
    }
    buf::skip_tagged_fields(buf)?;
    Ok(ConsumerGroupAssignment { topic_partitions })
}

fn encode_consumer_group_member(
    buf: &mut BytesMut,
    version: i16,
    member: &ConsumerGroupMember,
) -> crate::error::Result<()> {
    buf::put_compact_string(buf, Some(&member.member_id))?;
    buf::put_compact_string(buf, member.instance_id.as_deref())?;
    buf::put_compact_string(buf, member.rack_id.as_deref())?;
    buf.put_i32(member.member_epoch);
    buf::put_compact_string(buf, Some(&member.client_id))?;
    buf::put_compact_string(buf, Some(&member.client_host))?;
    buf::put_array_len(buf, true, Some(member.subscribed_topic_names.len()))?;
    for name in &member.subscribed_topic_names {
        buf::put_compact_string(buf, Some(name))?;
    }
    buf::put_compact_string(buf, member.subscribed_topic_regex.as_deref())?;
    encode_consumer_group_assignment(buf, &member.assignment)?;
    encode_consumer_group_assignment(buf, &member.target_assignment)?;
    if version >= 1 {
        buf.put_i8(member.member_type);
    }
    buf::put_empty_tagged_fields(buf);
    Ok(())
}

fn decode_consumer_group_member<B: Buf>(buf: &mut B, version: i16) -> Result<ConsumerGroupMember> {
    let member_id = buf::get_compact_string(buf)?.unwrap_or_default();
    let instance_id = buf::get_compact_string(buf)?;
    let rack_id = buf::get_compact_string(buf)?;
    let member_epoch = buf::get_i32(buf)?;
    let client_id = buf::get_compact_string(buf)?.unwrap_or_default();
    let client_host = buf::get_compact_string(buf)?.unwrap_or_default();
    let sn = buf::get_array_len(buf, true)?.unwrap_or(0);
    let mut subscribed_topic_names = Vec::with_capacity(sn);
    for _ in 0..sn {
        subscribed_topic_names.push(buf::get_compact_string(buf)?.unwrap_or_default());
    }
    let subscribed_topic_regex = buf::get_compact_string(buf)?;
    let assignment = decode_consumer_group_assignment(buf)?;
    let target_assignment = decode_consumer_group_assignment(buf)?;
    let member_type = if version >= 1 { buf::get_i8(buf)? } else { -1 };
    buf::skip_tagged_fields(buf)?;
    Ok(ConsumerGroupMember {
        member_id,
        instance_id,
        rack_id,
        member_epoch,
        client_id,
        client_host,
        subscribed_topic_names,
        subscribed_topic_regex,
        assignment,
        target_assignment,
        member_type,
    })
}

/// Encode a ConsumerGroupDescribe response (v0–1). MemberType is v1+.
///
/// ThrottleTimeMs is the JSON default (`0`) on every spoken version
/// (JSON `0+`).
pub fn encode_consumer_group_describe_response(
    buf: &mut BytesMut,
    version: i16,
    groups: &[DescribedConsumerGroup],
) -> crate::error::Result<()> {
    encode_consumer_group_describe_response_with_throttle(buf, version, groups, 0)
}

/// Encode ConsumerGroupDescribe v0–v1 with ThrottleTimeMs.
///
/// ThrottleTimeMs is JSON `0+`: written on every spoken version.
/// Response v1 adds MemberType INT8 on each member. Empty-member
/// bodies match v0.
pub fn encode_consumer_group_describe_response_with_throttle(
    buf: &mut BytesMut,
    version: i16,
    groups: &[DescribedConsumerGroup],
    throttle_time_ms: i32,
) -> crate::error::Result<()> {
    consumer_group_describe_spoken(version)?;
    buf.put_i32(throttle_time_ms);
    buf::put_array_len(buf, true, Some(groups.len()))?;
    for g in groups {
        buf.put_i16(g.error_code);
        buf::put_compact_string(buf, g.error_message.as_deref())?;
        buf::put_compact_string(buf, Some(&g.group_id))?;
        buf::put_compact_string(buf, Some(&g.group_state))?;
        buf.put_i32(g.group_epoch);
        buf.put_i32(g.assignment_epoch);
        buf::put_compact_string(buf, Some(&g.assignor_name))?;
        buf::put_array_len(buf, true, Some(g.members.len()))?;
        for m in &g.members {
            encode_consumer_group_member(buf, version, m)?;
        }
        buf.put_i32(g.authorized_operations);
        buf::put_empty_tagged_fields(buf);
    }
    buf::put_empty_tagged_fields(buf);
    Ok(())
}

/// Decode a ConsumerGroupDescribe response.
///
/// Returns `(groups, throttle_time_ms)`. ThrottleTimeMs is JSON `0+`
/// (always on the wire). v0 fills each member `member_type` = `-1`.
pub fn decode_consumer_group_describe_response<B: Buf>(
    buf: &mut B,
    version: i16,
) -> Result<(Vec<DescribedConsumerGroup>, i32)> {
    consumer_group_describe_spoken(version)?;
    let throttle_time_ms = buf::get_i32(buf)?;
    let n = buf::get_array_len(buf, true)?.unwrap_or(0);
    let mut groups = Vec::with_capacity(n);
    for _ in 0..n {
        let error_code = buf::get_i16(buf)?;
        let error_message = buf::get_compact_string(buf)?;
        let group_id = buf::get_compact_string(buf)?.unwrap_or_default();
        let group_state = buf::get_compact_string(buf)?.unwrap_or_default();
        let group_epoch = buf::get_i32(buf)?;
        let assignment_epoch = buf::get_i32(buf)?;
        let assignor_name = buf::get_compact_string(buf)?.unwrap_or_default();
        let mn = buf::get_array_len(buf, true)?.unwrap_or(0);
        let mut members = Vec::with_capacity(mn.min(1024));
        for _ in 0..mn {
            members.push(decode_consumer_group_member(buf, version)?);
        }
        let authorized_operations = buf::get_i32(buf)?;
        buf::skip_tagged_fields(buf)?;
        groups.push(DescribedConsumerGroup {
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
    buf::skip_tagged_fields(buf)?;
    Ok((groups, throttle_time_ms))
}

#[cfg(test)]
mod tests;
