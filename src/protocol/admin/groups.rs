//! Group codecs: DescribeGroups, ListGroups and DeleteGroups.

use std::collections::HashMap;
use std::fmt;

use bytes::{Buf, BufMut, BytesMut};

use super::consumer_groups::AUTHORIZED_OPERATIONS_OMITTED;
use crate::error::{Error, Result};
use crate::protocol::buf;

/// One member in a classic DescribeGroups (api 15) group.
///
/// Java `MemberDescription` for a [`GroupType::Classic`] group.
/// `group_instance_id` is v4+ (nullable). Metadata and assignment are
/// protocol bytes, not a parsed member store. Java deserializes
/// assignment with `ConsumerProtocol.deserializeAssignment`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DescribedGroupMember {
    /// Group member id.
    pub member_id: String,
    /// Kafka `group.instance.id`, when static membership is set.
    pub group_instance_id: Option<String>,
    /// Kafka `client.id`.
    pub client_id: String,
    /// Client host as seen by the broker.
    pub client_host: String,
    /// Classic JoinGroup member metadata bytes.
    pub member_metadata: Vec<u8>,
    /// Classic SyncGroup assignment bytes.
    pub member_assignment: Vec<u8>,
}

impl DescribedGroupMember {
    /// Construct [`Self`].
    pub fn new(
        member_id: impl Into<String>,
        client_id: impl Into<String>,
        client_host: impl Into<String>,
    ) -> Self {
        Self {
            member_id: member_id.into(),
            group_instance_id: None,
            client_id: client_id.into(),
            client_host: client_host.into(),
            member_metadata: Vec::new(),
            member_assignment: Vec::new(),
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
        self.group_instance_id.as_deref()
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

    /// Classic SyncGroup assignment bytes (Java `MemberDescription.assignment`).
    #[must_use]
    pub fn assignment(&self) -> &[u8] {
        &self.member_assignment
    }

    /// Java `MemberDescription.targetAssignment` (empty for CLASSIC groups).
    #[must_use]
    pub fn target_assignment(&self) -> Option<&[u8]> {
        None
    }

    /// Java `MemberDescription.memberEpoch` (empty for CLASSIC groups).
    #[must_use]
    pub fn member_epoch(&self) -> Option<i32> {
        None
    }

    /// Java `MemberDescription.upgraded` (empty for CLASSIC groups).
    #[must_use]
    pub fn upgraded(&self) -> Option<bool> {
        None
    }
}

/// One described group in DescribeGroups (api 15).
///
/// ErrorCode sits here, not at the top of the response body.
/// `error_message` is v6+ (nullable). `authorized_operations` is v3+.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DescribedGroup {
    /// Kafka error code (`0` is success).
    pub error_code: i16,
    /// Broker error message, when present.
    pub error_message: Option<String>,
    /// Kafka `group.id`.
    pub group_id: String,
    /// Group state name from the broker.
    pub group_state: String,
    /// Group protocol type (for example `consumer`).
    pub protocol_type: String,
    /// Classic group protocol data.
    pub protocol_data: String,
    /// Group members.
    pub members: Vec<DescribedGroupMember>,
    /// Bitfield of authorized operations, or `AUTHORIZED_OPERATIONS_OMITTED`.
    pub authorized_operations: i32,
}

impl DescribedGroup {
    /// Construct [`Self`].
    ///
    /// Java `DescribeGroupsResponse.groupError` fills
    /// [`DescribeGroupsResponse::UNKNOWN_STATE`] /
    /// [`DescribeGroupsResponse::UNKNOWN_PROTOCOL_TYPE`] /
    /// [`DescribeGroupsResponse::UNKNOWN_PROTOCOL`] /
    /// [`DescribeGroupsResponse::AUTHORIZED_OPERATIONS_OMITTED`].
    pub fn new(group_id: impl Into<String>, error_code: i16) -> Self {
        Self {
            error_code,
            error_message: None,
            group_id: group_id.into(),
            group_state: DescribeGroupsResponse::UNKNOWN_STATE.into(),
            protocol_type: DescribeGroupsResponse::UNKNOWN_PROTOCOL_TYPE.into(),
            protocol_data: DescribeGroupsResponse::UNKNOWN_PROTOCOL.into(),
            members: Vec::new(),
            authorized_operations: DescribeGroupsResponse::AUTHORIZED_OPERATIONS_OMITTED,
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

    /// Group protocol type (for example `consumer`).
    #[must_use]
    pub fn protocol_type(&self) -> &str {
        self.protocol_type.as_str()
    }

    /// Java `ConsumerGroupDescription.partitionAssignor` (classic `ProtocolData`).
    #[must_use]
    pub fn protocol_data(&self) -> &str {
        self.protocol_data.as_str()
    }

    /// Java `ConsumerGroupDescription.members`.
    #[must_use]
    pub fn members(&self) -> &[DescribedGroupMember] {
        &self.members
    }

    /// Bitfield of authorized operations, or [`AUTHORIZED_OPERATIONS_OMITTED`].
    #[must_use]
    pub fn authorized_operations(&self) -> i32 {
        self.authorized_operations
    }

    /// Java `ConsumerGroupDescription.isSimpleConsumerGroup` (empty protocol type).
    #[must_use]
    pub fn is_simple_consumer_group(&self) -> bool {
        self.protocol_type.is_empty()
    }
}

/// Java `DescribeGroupsResponse` helpers.
pub struct DescribeGroupsResponse;

impl DescribeGroupsResponse {
    /// Java `DescribeGroupsResponse.UNKNOWN_STATE`.
    pub const UNKNOWN_STATE: &str = "";
    /// Java `DescribeGroupsResponse.UNKNOWN_PROTOCOL_TYPE`.
    pub const UNKNOWN_PROTOCOL_TYPE: &str = "";
    /// Java `DescribeGroupsResponse.UNKNOWN_PROTOCOL`.
    pub const UNKNOWN_PROTOCOL: &str = "";
    /// Java `DescribeGroupsResponse.AUTHORIZED_OPERATIONS_OMITTED`.
    pub const AUTHORIZED_OPERATIONS_OMITTED: i32 = i32::MIN;

    /// Java `DescribeGroupsResponse.shouldClientThrottle`.
    #[must_use]
    pub const fn should_client_throttle(version: i16) -> bool {
        version >= 2
    }

    /// Java `DescribeGroupsResponse.errorCounts`.
    ///
    /// Counts per-group error codes (including `NONE`).
    #[must_use]
    pub fn error_counts(groups: &[DescribedGroup]) -> HashMap<i16, i32> {
        let mut counts = HashMap::new();
        for group in groups {
            let count = counts.entry(group.error_code).or_insert(0);
            *count += 1;
        }
        counts
    }

    /// Java `DescribeGroupsResponse.groupMember`.
    ///
    /// `group_instance_id` stays the JSON default (null) when `None`.
    /// `assignment` is `MemberAssignment`; `metadata` is `MemberMetadata`.
    #[must_use]
    pub fn group_member(
        member_id: impl Into<String>,
        group_instance_id: Option<&str>,
        client_id: impl Into<String>,
        client_host: impl Into<String>,
        assignment: &[u8],
        metadata: &[u8],
    ) -> DescribedGroupMember {
        DescribedGroupMember {
            member_id: member_id.into(),
            group_instance_id: group_instance_id.map(str::to_owned),
            client_id: client_id.into(),
            client_host: client_host.into(),
            member_assignment: assignment.to_vec(),
            member_metadata: metadata.to_vec(),
        }
    }

    /// Java `DescribeGroupsResponse.groupMetadata` (`int authorizedOperations`).
    ///
    /// Unset `ErrorMessage` stays the JSON default (null). Two-argument
    /// [`DescribedGroup::new`] is `groupError` (`UNKNOWN_STATE` / empty
    /// protocol strings / empty Members /
    /// [`Self::AUTHORIZED_OPERATIONS_OMITTED`]).
    #[must_use]
    pub fn group_metadata(
        group_id: impl Into<String>,
        error_code: i16,
        state: impl Into<String>,
        protocol_type: impl Into<String>,
        protocol: impl Into<String>,
        members: Vec<DescribedGroupMember>,
        authorized_operations: i32,
    ) -> DescribedGroup {
        DescribedGroup {
            error_code,
            error_message: None,
            group_id: group_id.into(),
            group_state: state.into(),
            protocol_type: protocol_type.into(),
            protocol_data: protocol.into(),
            members,
            authorized_operations,
        }
    }

    /// Java `DescribeGroupsResponse.groupError` with `ErrorMessage`.
    ///
    /// Unset fields stay JSON defaults (empty protocol strings, empty
    /// Members, [`Self::AUTHORIZED_OPERATIONS_OMITTED`]).
    /// [`DescribedGroup::new`] is the two-argument `groupError`.
    #[must_use]
    pub fn group_error(
        group_id: impl Into<String>,
        error_code: i16,
        error_message: Option<&str>,
    ) -> DescribedGroup {
        let mut group = DescribedGroup::new(group_id, error_code);
        group.error_message = error_message.map(str::to_owned);
        group
    }
}

/// Java `DescribeGroupsRequest` helpers.
pub struct DescribeGroupsRequest;

impl DescribeGroupsRequest {
    /// Java `DescribeGroupsRequest.getErrorDescribedGroupList`.
    ///
    /// Each group is [`DescribedGroup::new`] (`DescribeGroupsResponse.groupError`).
    /// JSON defaults match: empty state / protocol strings and
    /// [`DescribeGroupsResponse::AUTHORIZED_OPERATIONS_OMITTED`].
    #[must_use]
    pub fn error_described_group_list<I>(group_ids: I, error_code: i16) -> Vec<DescribedGroup>
    where
        I: IntoIterator,
        I::Item: Into<String>,
    {
        group_ids
            .into_iter()
            .map(|id| DescribedGroup::new(id, error_code))
            .collect()
    }

    /// Java `DescribeGroupsRequest.getErrorResponse`.
    ///
    /// Groups copy ids through [`Self::error_described_group_list`].
    /// ThrottleTimeMs is written on v1+ from `throttle_time_ms`. Below v1
    /// the field is omitted even when that value is non-zero (Java only
    /// calls `setThrottleTimeMs` when `version() >= 1`). Decode fills `0`.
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
        encode_describe_groups_response_with_throttle(
            buf,
            version,
            &Self::error_described_group_list(group_ids, error_code),
            throttle_time_ms,
        )
    }
}

/// `true` when DescribeGroups `version` is flexible.
///
/// v0–v4 are classic. v5 is the first flexible version. v6 adds
/// ErrorMessage and GROUP_ID_NOT_FOUND (KIP-1043). Kafka 4.0
/// `validVersions` is `0-6`. This crate speaks 0–6. v7+ is not spoken.
fn describe_groups_flexible(version: i16) -> Result<bool> {
    match version {
        0..=4 => Ok(false),
        5..=6 => Ok(true),
        other => Err(Error::protocol(format!(
            "DescribeGroups version {other} is not implemented"
        ))),
    }
}

/// DescribeGroups v0–6 (classic through v4; flexible from v5; KIP-1043).
///
/// Official Apache JSON (`apiKey: 15`, request `listeners: ["broker"]`,
/// `validVersions: "0-6"`, `flexibleVersions: "5+"`) and
/// kafka-protocol 0.18.0 (`DescribeGroupsRequest` /
/// `DescribeGroupsResponse`, `VERSIONS` min=0 max=6). Request encode
/// used `features = ["client"]`; response encode used `broker`.
/// Request: `Groups` (classic STRING[] through v4; compact v5+),
/// `IncludeAuthorizedOperations` BOOLEAN (v3+), tagged (v5+).
/// Response: `ThrottleTimeMs` INT32 (v1+), `Groups` of `{ErrorCode INT16,
/// nullable ErrorMessage (v6+), GroupId, GroupState, ProtocolType,
/// ProtocolData, Members of {MemberId, nullable GroupInstanceId (v4+),
/// ClientId, ClientHost, MemberMetadata BYTES, MemberAssignment BYTES,
/// tagged (v5+)}, AuthorizedOperations INT32 (v3+), tagged (v5+)}`,
/// tagged (v5+). **ErrorCode is per-group**, the first field of each
/// DescribedGroup — not a top-level code after throttle. Measured
/// independently on leftover-empty fixture group `"g"` at **v6**: the
/// first-group ErrorCode is the INT16 at **bytes 5–6**, after throttle
/// and the compact groups length — not bytes 4–5 (DescribeClientQuotas
/// / v0 first-group after a classic array length) or 12–13
/// (DescribeProducers first partition). Official listed per-group
/// errors include `COORDINATOR_LOAD_IN_PROGRESS` (14),
/// `COORDINATOR_NOT_AVAILABLE` (15), `NOT_COORDINATOR` (16),
/// `AUTHORIZATION_FAILED` (29); version 6 also returns
/// `GROUP_ID_NOT_FOUND`. This is a group-coordinator hop, not a
/// controller hop and not a partition-leader hop.
pub fn encode_describe_groups_request(
    buf: &mut BytesMut,
    version: i16,
    group_ids: &[String],
    include_authorized_operations: bool,
) -> crate::error::Result<()> {
    encode_describe_groups_ids(buf, version, group_ids, include_authorized_operations)
}

/// Encode DescribeGroups from caller group ids.
pub(crate) fn encode_describe_groups_ids<T: AsRef<str>>(
    buf: &mut BytesMut,
    version: i16,
    group_ids: &[T],
    include_authorized_operations: bool,
) -> crate::error::Result<()> {
    let flexible = describe_groups_flexible(version)?;
    buf::put_array_len(buf, flexible, Some(group_ids.len()))?;
    for id in group_ids {
        buf::put_string(buf, flexible, Some(id.as_ref()))?;
    }
    if version >= 3 {
        buf.put_u8(u8::from(include_authorized_operations));
    }
    if flexible {
        buf::put_empty_tagged_fields(buf);
    }
    Ok(())
}

/// Decode a DescribeGroups request.
///
/// v0–v2 fill `include_authorized_operations` = `false`.
pub fn decode_describe_groups_request<B: Buf>(
    buf: &mut B,
    version: i16,
) -> Result<(Vec<String>, bool)> {
    let flexible = describe_groups_flexible(version)?;
    let n = buf::get_array_len(buf, flexible)?.unwrap_or(0);
    let mut group_ids = Vec::with_capacity(n);
    for _ in 0..n {
        group_ids.push(buf::get_string(buf, flexible)?.unwrap_or_default());
    }
    let include_authorized_operations = if version >= 3 {
        buf::get_bool(buf)?
    } else {
        false
    };
    if flexible {
        buf::skip_tagged_fields(buf)?;
    }
    Ok((group_ids, include_authorized_operations))
}

fn encode_described_group_member(
    buf: &mut BytesMut,
    version: i16,
    member: &DescribedGroupMember,
) -> crate::error::Result<()> {
    let flexible = describe_groups_flexible(version)?;
    buf::put_string(buf, flexible, Some(&member.member_id))?;
    if version >= 4 {
        buf::put_string(buf, flexible, member.group_instance_id.as_deref())?;
    }
    buf::put_string(buf, flexible, Some(&member.client_id))?;
    buf::put_string(buf, flexible, Some(&member.client_host))?;
    buf::put_bytes(buf, flexible, Some(&member.member_metadata))?;
    buf::put_bytes(buf, flexible, Some(&member.member_assignment))?;
    if flexible {
        buf::put_empty_tagged_fields(buf);
    }
    Ok(())
}

fn decode_described_group_member<B: Buf>(
    buf: &mut B,
    version: i16,
) -> Result<DescribedGroupMember> {
    let flexible = describe_groups_flexible(version)?;
    let member_id = buf::get_string(buf, flexible)?.unwrap_or_default();
    let group_instance_id = if version >= 4 {
        buf::get_string(buf, flexible)?
    } else {
        None
    };
    let client_id = buf::get_string(buf, flexible)?.unwrap_or_default();
    let client_host = buf::get_string(buf, flexible)?.unwrap_or_default();
    let member_metadata = buf::get_bytes(buf, flexible)?.unwrap_or_default();
    let member_assignment = buf::get_bytes(buf, flexible)?.unwrap_or_default();
    if flexible {
        buf::skip_tagged_fields(buf)?;
    }
    Ok(DescribedGroupMember {
        member_id,
        group_instance_id,
        client_id,
        client_host,
        member_metadata,
        member_assignment,
    })
}

/// Encode a DescribeGroups response (v0–6).
///
/// Throttle is the JSON default (`0`) on v1+.
pub fn encode_describe_groups_response(
    buf: &mut BytesMut,
    version: i16,
    groups: &[DescribedGroup],
) -> crate::error::Result<()> {
    encode_describe_groups_response_with_throttle(buf, version, groups, 0)
}

/// Encode DescribeGroups v0–v6 with ThrottleTimeMs.
///
/// Below v1 ThrottleTimeMs is omitted even when the body has a non-zero
/// value. Decode fills `0`. v5+ is flexible. v6 writes ErrorMessage.
pub fn encode_describe_groups_response_with_throttle(
    buf: &mut BytesMut,
    version: i16,
    groups: &[DescribedGroup],
    throttle_time_ms: i32,
) -> crate::error::Result<()> {
    let flexible = describe_groups_flexible(version)?;
    if version >= 1 {
        buf.put_i32(throttle_time_ms);
    }
    buf::put_array_len(buf, flexible, Some(groups.len()))?;
    for g in groups {
        buf.put_i16(g.error_code);
        if version >= 6 {
            buf::put_string(buf, flexible, g.error_message.as_deref())?;
        }
        buf::put_string(buf, flexible, Some(&g.group_id))?;
        buf::put_string(buf, flexible, Some(&g.group_state))?;
        buf::put_string(buf, flexible, Some(&g.protocol_type))?;
        buf::put_string(buf, flexible, Some(&g.protocol_data))?;
        buf::put_array_len(buf, flexible, Some(g.members.len()))?;
        for m in &g.members {
            encode_described_group_member(buf, version, m)?;
        }
        if version >= 3 {
            buf.put_i32(g.authorized_operations);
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

/// Decode a DescribeGroups response.
///
/// Returns `(groups, throttle_time_ms)`. v0 has no throttle; decode fills
/// `0`. v0–v2 fill `authorized_operations` =
/// [`AUTHORIZED_OPERATIONS_OMITTED`]. v0–v5 fill `error_message` =
/// `None`. v0–v3 fill each member `group_instance_id` = `None`.
pub fn decode_describe_groups_response<B: Buf>(
    buf: &mut B,
    version: i16,
) -> Result<(Vec<DescribedGroup>, i32)> {
    let flexible = describe_groups_flexible(version)?;
    let throttle_time_ms = if version >= 1 { buf::get_i32(buf)? } else { 0 };
    let n = buf::get_array_len(buf, flexible)?.unwrap_or(0);
    let mut groups = Vec::with_capacity(n);
    for _ in 0..n {
        let error_code = buf::get_i16(buf)?;
        let error_message = if version >= 6 {
            buf::get_string(buf, flexible)?
        } else {
            None
        };
        let group_id = buf::get_string(buf, flexible)?.unwrap_or_default();
        let group_state = buf::get_string(buf, flexible)?.unwrap_or_default();
        let protocol_type = buf::get_string(buf, flexible)?.unwrap_or_default();
        let protocol_data = buf::get_string(buf, flexible)?.unwrap_or_default();
        let mn = buf::get_array_len(buf, flexible)?.unwrap_or(0);
        let mut members = Vec::with_capacity(mn.min(1024));
        for _ in 0..mn {
            members.push(decode_described_group_member(buf, version)?);
        }
        let authorized_operations = if version >= 3 {
            buf::get_i32(buf)?
        } else {
            AUTHORIZED_OPERATIONS_OMITTED
        };
        if flexible {
            buf::skip_tagged_fields(buf)?;
        }
        groups.push(DescribedGroup {
            error_code,
            error_message,
            group_id,
            group_state,
            protocol_type,
            protocol_data,
            members,
            authorized_operations,
        });
    }
    if flexible {
        buf::skip_tagged_fields(buf)?;
    }
    Ok((groups, throttle_time_ms))
}

/// Java `org.apache.kafka.common.GroupType` (ListGroups TypesFilter).
///
/// Wire strings match Java `toString` (`Classic`, `Consumer`, `Share`).
/// [`Self::parse`] is case-insensitive. Kafka 4.1 `Streams` is not spoken.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum GroupType {
    /// Java `UNKNOWN`.
    Unknown,
    /// Java `CONSUMER` (KIP-848).
    Consumer,
    /// Java `CLASSIC`.
    Classic,
    /// Java `SHARE` (KIP-932).
    Share,
}

impl GroupType {
    /// Java `GroupType.toString()`.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Unknown => "Unknown",
            Self::Consumer => "Consumer",
            Self::Classic => "Classic",
            Self::Share => "Share",
        }
    }

    /// Java `GroupType.parse` (case-insensitive; unknown is [`Self::Unknown`]).
    #[must_use]
    pub fn parse(name: &str) -> Self {
        if name.eq_ignore_ascii_case("consumer") {
            Self::Consumer
        } else if name.eq_ignore_ascii_case("classic") {
            Self::Classic
        } else if name.eq_ignore_ascii_case("share") {
            Self::Share
        } else {
            Self::Unknown
        }
    }
}

impl fmt::Display for GroupType {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl From<GroupType> for String {
    fn from(ty: GroupType) -> Self {
        ty.as_str().to_string()
    }
}

/// Java `org.apache.kafka.common.GroupState` (ListGroups StatesFilter).
///
/// Wire strings match Java `toString` (`Stable`, `PreparingRebalance`, …).
/// [`Self::parse`] is case-insensitive.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum GroupState {
    /// Java `UNKNOWN`.
    Unknown,
    /// Java `PREPARING_REBALANCE`.
    PreparingRebalance,
    /// Java `COMPLETING_REBALANCE`.
    CompletingRebalance,
    /// Java `STABLE`.
    Stable,
    /// Java `DEAD`.
    Dead,
    /// Java `EMPTY`.
    Empty,
    /// Java `ASSIGNING` (KIP-848 consumer groups).
    Assigning,
    /// Java `RECONCILING` (KIP-848 consumer groups).
    Reconciling,
}

impl GroupState {
    /// Java `GroupState.toString()`.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Unknown => "Unknown",
            Self::PreparingRebalance => "PreparingRebalance",
            Self::CompletingRebalance => "CompletingRebalance",
            Self::Stable => "Stable",
            Self::Dead => "Dead",
            Self::Empty => "Empty",
            Self::Assigning => "Assigning",
            Self::Reconciling => "Reconciling",
        }
    }

    /// Java `GroupState.parse` (case-insensitive; unknown is [`Self::Unknown`]).
    #[must_use]
    pub fn parse(name: &str) -> Self {
        if name.eq_ignore_ascii_case("preparingrebalance") {
            Self::PreparingRebalance
        } else if name.eq_ignore_ascii_case("completingrebalance") {
            Self::CompletingRebalance
        } else if name.eq_ignore_ascii_case("stable") {
            Self::Stable
        } else if name.eq_ignore_ascii_case("dead") {
            Self::Dead
        } else if name.eq_ignore_ascii_case("empty") {
            Self::Empty
        } else if name.eq_ignore_ascii_case("assigning") {
            Self::Assigning
        } else if name.eq_ignore_ascii_case("reconciling") {
            Self::Reconciling
        } else {
            Self::Unknown
        }
    }

    /// Java `GroupState.groupStatesForType`. [`GroupType::Unknown`] is empty
    /// (Java throws).
    #[must_use]
    pub fn group_states_for_type(ty: GroupType) -> &'static [Self] {
        match ty {
            GroupType::Classic => &[
                Self::PreparingRebalance,
                Self::CompletingRebalance,
                Self::Stable,
                Self::Dead,
                Self::Empty,
            ],
            GroupType::Consumer => &[
                Self::PreparingRebalance,
                Self::CompletingRebalance,
                Self::Stable,
                Self::Dead,
                Self::Empty,
                Self::Assigning,
                Self::Reconciling,
            ],
            GroupType::Share => &[Self::Stable, Self::Dead, Self::Empty],
            GroupType::Unknown => &[],
        }
    }
}

impl fmt::Display for GroupState {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl From<GroupState> for String {
    fn from(state: GroupState) -> Self {
        state.as_str().to_string()
    }
}

/// One listed group in ListGroups (api 16).
///
/// Java `GroupListing`. There is no per-group ErrorCode. The response
/// error sits at the top of the body (after throttle on v1+).
/// `group_state` is v4+; `group_type` is v5+.
/// [`std::fmt::Display`] is Java `GroupListing.toString`. Empty `group_type` /
/// `group_state` (pre-v5 / pre-v4) print `none`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ListedGroup {
    /// Kafka `group.id`.
    pub group_id: String,
    /// Group protocol type (for example `consumer`).
    pub protocol_type: String,
    /// Group state name from the broker.
    pub group_state: String,
    /// Group type (`classic`, `consumer`, `share`, …).
    pub group_type: String,
}

impl ListedGroup {
    /// Construct [`Self`].
    pub fn new(group_id: impl Into<String>) -> Self {
        Self {
            group_id: group_id.into(),
            protocol_type: String::new(),
            group_state: String::new(),
            group_type: String::new(),
        }
    }

    /// Java `ListedGroup.groupType` as [`GroupType`].
    #[must_use]
    pub fn group_type(&self) -> GroupType {
        GroupType::parse(&self.group_type)
    }

    /// Java `GroupListing.groupState` as [`GroupState`].
    #[must_use]
    pub fn group_state(&self) -> GroupState {
        GroupState::parse(&self.group_state)
    }

    /// Java `GroupListing.groupId`.
    #[must_use]
    pub fn group_id(&self) -> &str {
        self.group_id.as_str()
    }

    /// Java `GroupListing.protocol`.
    #[must_use]
    pub fn protocol(&self) -> &str {
        self.protocol_type.as_str()
    }

    /// Java `GroupListing.isSimpleConsumerGroup` (CLASSIC type and empty protocol).
    #[must_use]
    pub fn is_simple_consumer_group(&self) -> bool {
        self.group_type() == GroupType::Classic && self.protocol_type.is_empty()
    }
}

impl fmt::Display for ListedGroup {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let ty = if self.group_type.is_empty() {
            "none"
        } else {
            self.group_type().as_str()
        };
        let st = if self.group_state.is_empty() {
            "none"
        } else {
            self.group_state().as_str()
        };
        write!(
            f,
            "(groupId='{}', type={ty}, protocol='{}', groupState={st})",
            self.group_id, self.protocol_type
        )
    }
}

/// `true` when ListGroups `version` is flexible.
///
/// v0–v2 are classic. v3 is the first flexible version. v4 adds
/// StatesFilter / GroupState (KIP-518). v5 adds TypesFilter / GroupType
/// (KIP-848). Kafka 4.0 `validVersions` is `0-5`. This crate speaks
/// 0–5. v6+ is not spoken.
fn list_groups_flexible(version: i16) -> Result<bool> {
    match version {
        0..=2 => Ok(false),
        3..=5 => Ok(true),
        other => Err(Error::protocol(format!(
            "ListGroups version {other} is not implemented"
        ))),
    }
}

/// ListGroups v0–5 (classic through v2; flexible from v3; KIP-518 / KIP-848).
///
/// Official Apache JSON (`apiKey: 16`, request `listeners: ["broker"]`,
/// `validVersions: "0-5"`, `flexibleVersions: "3+"`) and
/// kafka-protocol 0.18.0 (`ListGroupsRequest` /
/// `ListGroupsResponse`, `VERSIONS` min=0 max=5). Request encode used
/// `features = ["client"]`; response encode used `broker`. Official
/// listed errors (`ListGroupsRequest.java`):
/// `COORDINATOR_LOAD_IN_PROGRESS` (14), `COORDINATOR_NOT_AVAILABLE`
/// (15), `AUTHORIZATION_FAILED` (29). `NOT_COORDINATOR` (16) is **not**
/// listed. Request: empty through v2; tagged only at v3; `StatesFilter`
/// (v4+); `TypesFilter` (v5+). Response: `ThrottleTimeMs` INT32 (v1+),
/// top-level `ErrorCode` INT16, `Groups` of `{GroupId, ProtocolType,
/// GroupState (v4+), GroupType (v5+), tagged (v3+)}`, tagged (v3+).
/// **ErrorCode is top-level**, after throttle on v1+ — not a first-group
/// field. Measured independently on leftover-empty fixture group `"g"`
/// at **v5**: the top-level ErrorCode is the INT16 at **bytes 4–5** —
/// not bytes 5–6 (DescribeGroups / ConsumerGroupDescribe first-group)
/// or 12–13 (DescribeProducers first partition). This is broker-only:
/// no FindCoordinator hop, no controller hop, no partition-leader hop.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ListGroupsResponse {
    /// Kafka error code (`0` is success).
    pub error_code: i16,
    /// Groups in this response.
    pub groups: Vec<ListedGroup>,
}

impl ListGroupsResponse {
    /// Java `ListGroupsResponse.shouldClientThrottle`.
    #[must_use]
    pub const fn should_client_throttle(version: i16) -> bool {
        version >= 2
    }

    /// Java `ListGroupsResponse.errorCounts`.
    ///
    /// Top-level `errorCode` only, including `NONE` (Java
    /// `Collections.singletonMap`). Listed groups are not counted. This
    /// is not DeleteGroups / DescribeGroups `errorCounts`.
    #[must_use]
    pub fn error_counts(&self) -> HashMap<i16, i32> {
        HashMap::from([(self.error_code, 1)])
    }
}

/// Java `ListGroupsRequest` helpers.
pub struct ListGroupsRequest;

impl ListGroupsRequest {
    /// Java `ListGroupsRequest.getErrorResponse`.
    ///
    /// Groups is empty (request StatesFilter / TypesFilter are not copied).
    /// ThrottleTimeMs is written on v1+ from `throttle_time_ms`. Below v1
    /// the field is omitted even when that value is non-zero (Java only
    /// calls `setThrottleTimeMs` when `version() >= 1`). Decode fills `0`.
    pub fn error_response(
        buf: &mut BytesMut,
        version: i16,
        error_code: i16,
        throttle_time_ms: i32,
    ) -> crate::error::Result<()> {
        encode_list_groups_response_with_throttle(
            buf,
            version,
            &ListGroupsResponse {
                error_code,
                groups: Vec::new(),
            },
            throttle_time_ms,
        )
    }

    /// Java `ListGroupsRequest.Builder.build`.
    ///
    /// A non-empty StatesFilter below v4, or a non-empty TypesFilter below
    /// v5, is `UnsupportedVersionException` (Java `!isEmpty()` on the
    /// list, so a list of empty strings is still present). Encode still
    /// omits those fields on those versions; this is the Builder check.
    pub fn build(version: i16, states_filter: &[String], types_filter: &[String]) -> Result<()> {
        if !states_filter.is_empty() && version < 4 {
            return Err(Error::Unsupported(format!(
                "The broker only supports ListGroups v{version}, but we need v4 or newer to request groups by states."
            )));
        }
        if !types_filter.is_empty() && version < 5 {
            return Err(Error::Unsupported(format!(
                "The broker only supports ListGroups v{version}, but we need v5 or newer to request groups by type."
            )));
        }
        Ok(())
    }
}

/// Encode a ListGroups request (v0–5).
///
/// v0–v2 write an empty body. v3 writes tagged fields only. v4+ sends
/// `states_filter`. v5 sends `types_filter`.
pub fn encode_list_groups_request(
    buf: &mut BytesMut,
    version: i16,
    states_filter: &[String],
    types_filter: &[String],
) -> crate::error::Result<()> {
    encode_list_groups_filters(buf, version, states_filter, types_filter)
}

/// Encode ListGroups from caller state and type filter names.
pub(crate) fn encode_list_groups_filters<S: AsRef<str>, T: AsRef<str>>(
    buf: &mut BytesMut,
    version: i16,
    states_filter: &[S],
    types_filter: &[T],
) -> crate::error::Result<()> {
    let flexible = list_groups_flexible(version)?;
    if version >= 4 {
        buf::put_array_len(buf, flexible, Some(states_filter.len()))?;
        for state in states_filter {
            buf::put_string(buf, flexible, Some(state.as_ref()))?;
        }
    }
    if version >= 5 {
        buf::put_array_len(buf, flexible, Some(types_filter.len()))?;
        for ty in types_filter {
            buf::put_string(buf, flexible, Some(ty.as_ref()))?;
        }
    }
    if flexible {
        buf::put_empty_tagged_fields(buf);
    }
    Ok(())
}

/// Decode a ListGroups request.
///
/// v0–v3 fill empty `states_filter`. v0–v4 fill empty `types_filter`.
pub fn decode_list_groups_request<B: Buf>(
    buf: &mut B,
    version: i16,
) -> Result<(Vec<String>, Vec<String>)> {
    let flexible = list_groups_flexible(version)?;
    let states_filter = if version >= 4 {
        let n = buf::get_array_len(buf, flexible)?.unwrap_or(0);
        let mut states_filter = Vec::with_capacity(n);
        for _ in 0..n {
            states_filter.push(buf::get_string(buf, flexible)?.unwrap_or_default());
        }
        states_filter
    } else {
        Vec::new()
    };
    let types_filter = if version >= 5 {
        let tn = buf::get_array_len(buf, flexible)?.unwrap_or(0);
        let mut types_filter = Vec::with_capacity(tn);
        for _ in 0..tn {
            types_filter.push(buf::get_string(buf, flexible)?.unwrap_or_default());
        }
        types_filter
    } else {
        Vec::new()
    };
    if flexible {
        buf::skip_tagged_fields(buf)?;
    }
    Ok((states_filter, types_filter))
}

/// Encode a ListGroups response (v0–5).
///
/// Throttle is the JSON default (`0`) on v1+.
pub fn encode_list_groups_response(
    buf: &mut BytesMut,
    version: i16,
    resp: &ListGroupsResponse,
) -> crate::error::Result<()> {
    encode_list_groups_response_with_throttle(buf, version, resp, 0)
}

/// Encode ListGroups v0–v5 with ThrottleTimeMs.
///
/// Below v1 ThrottleTimeMs is omitted even when the body has a non-zero
/// value. Decode fills `0`. v3+ is flexible. v4 writes GroupState. v5
/// writes GroupType.
pub fn encode_list_groups_response_with_throttle(
    buf: &mut BytesMut,
    version: i16,
    resp: &ListGroupsResponse,
    throttle_time_ms: i32,
) -> crate::error::Result<()> {
    let flexible = list_groups_flexible(version)?;
    if version >= 1 {
        buf.put_i32(throttle_time_ms);
    }
    buf.put_i16(resp.error_code);
    buf::put_array_len(buf, flexible, Some(resp.groups.len()))?;
    for g in &resp.groups {
        buf::put_string(buf, flexible, Some(&g.group_id))?;
        buf::put_string(buf, flexible, Some(&g.protocol_type))?;
        if version >= 4 {
            buf::put_string(buf, flexible, Some(&g.group_state))?;
        }
        if version >= 5 {
            buf::put_string(buf, flexible, Some(&g.group_type))?;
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

/// Decode a ListGroups response.
///
/// Returns `(response, throttle_time_ms)`. v0 has no throttle; decode
/// fills `0`. v0–v3 fill `group_state` = `""`. v0–v4 fill `group_type`
/// = `""`.
pub fn decode_list_groups_response<B: Buf>(
    buf: &mut B,
    version: i16,
) -> Result<(ListGroupsResponse, i32)> {
    let flexible = list_groups_flexible(version)?;
    let throttle_time_ms = if version >= 1 { buf::get_i32(buf)? } else { 0 };
    let error_code = buf::get_i16(buf)?;
    let n = buf::get_array_len(buf, flexible)?.unwrap_or(0);
    let mut groups = Vec::with_capacity(n);
    for _ in 0..n {
        let group_id = buf::get_string(buf, flexible)?.unwrap_or_default();
        let protocol_type = buf::get_string(buf, flexible)?.unwrap_or_default();
        let group_state = if version >= 4 {
            buf::get_string(buf, flexible)?.unwrap_or_default()
        } else {
            String::new()
        };
        let group_type = if version >= 5 {
            buf::get_string(buf, flexible)?.unwrap_or_default()
        } else {
            String::new()
        };
        if flexible {
            buf::skip_tagged_fields(buf)?;
        }
        groups.push(ListedGroup {
            group_id,
            protocol_type,
            group_state,
            group_type,
        });
    }
    if flexible {
        buf::skip_tagged_fields(buf)?;
    }
    Ok((ListGroupsResponse { error_code, groups }, throttle_time_ms))
}

/// One deletion result in DeleteGroups (api 42).
///
/// ErrorCode sits here after GroupId, not at the top of the response body.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DeletableGroupResult {
    /// Kafka `group.id`.
    pub group_id: String,
    /// Kafka error code (`0` is success).
    pub error_code: i16,
}

impl DeletableGroupResult {
    /// Construct [`Self`].
    pub fn new(group_id: impl Into<String>, error_code: i16) -> Self {
        Self {
            group_id: group_id.into(),
            error_code,
        }
    }

    /// Kafka `group.id`.
    #[must_use]
    pub fn group_id(&self) -> &str {
        self.group_id.as_str()
    }

    /// Kafka error code (`0` is success).
    #[must_use]
    pub fn error_code(&self) -> i16 {
        self.error_code
    }
}

/// Java `DeleteGroupsRequest` helpers.
pub struct DeleteGroupsRequest;

impl DeleteGroupsRequest {
    /// Java `DeleteGroupsRequest.getErrorResultCollection`.
    ///
    /// Each group is [`DeletableGroupResult::new`] (GroupId + ErrorCode).
    /// Throttle on the response is the JSON default (`0`).
    #[must_use]
    pub fn error_result_collection<I>(group_ids: I, error_code: i16) -> Vec<DeletableGroupResult>
    where
        I: IntoIterator,
        I::Item: Into<String>,
    {
        group_ids
            .into_iter()
            .map(|id| DeletableGroupResult::new(id, error_code))
            .collect()
    }

    /// Java `DeleteGroupsRequest.getErrorResponse`.
    ///
    /// Groups copy ids through [`Self::error_result_collection`].
    /// ThrottleTimeMs is JSON `0+` (written on every spoken version from
    /// `throttle_time_ms`). Convenience encode still writes `0`. Official
    /// Java `getErrorResponse` sets `throttleTimeMs` from the argument.
    /// This is not [`DeleteGroupsResponse::error_counts`] / ListGroups
    /// `getErrorResponse` / DescribeGroups `getErrorResponse`.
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
        encode_delete_groups_response_with_throttle(
            buf,
            version,
            &Self::error_result_collection(group_ids, error_code),
            throttle_time_ms,
        )
    }
}

/// `true` when DeleteGroups `version` is flexible.
///
/// v0–v1 are classic (same request/response layout). v2 is the first
/// flexible version. Kafka 4.0 `validVersions` is `0-2`. This crate
/// speaks 0–2. v3+ is not spoken.
fn delete_groups_flexible(version: i16) -> Result<bool> {
    match version {
        0..=1 => Ok(false),
        2 => Ok(true),
        other => Err(Error::protocol(format!(
            "DeleteGroups version {other} is not implemented"
        ))),
    }
}

/// Java `DeleteGroupsResponse` helpers.
pub struct DeleteGroupsResponse;

impl DeleteGroupsResponse {
    /// Java `DeleteGroupsResponse.shouldClientThrottle`.
    #[must_use]
    pub const fn should_client_throttle(version: i16) -> bool {
        version >= 1
    }

    /// Java `DeleteGroupsResponse.errorCounts`.
    ///
    /// Counts per-group error codes (including `NONE`).
    #[must_use]
    pub fn error_counts(results: &[DeletableGroupResult]) -> HashMap<i16, i32> {
        let mut counts = HashMap::new();
        for result in results {
            let count = counts.entry(result.error_code).or_insert(0);
            *count += 1;
        }
        counts
    }

    /// Java `DeleteGroupsResponse.errors`.
    ///
    /// Map of group id to per-group `errorCode` (including `NONE`).
    #[must_use]
    pub fn errors(results: &[DeletableGroupResult]) -> HashMap<String, i16> {
        results
            .iter()
            .map(|result| (result.group_id.clone(), result.error_code))
            .collect()
    }

    /// Java `DeleteGroupsResponse.get`.
    ///
    /// Per-group `errorCode` for `group`. Missing id is
    /// [`crate::Error::protocol`] (`could not find group` plus the id).
    pub fn get(results: &[DeletableGroupResult], group: &str) -> Result<i16> {
        results
            .iter()
            .find(|result| result.group_id == group)
            .map(|result| result.error_code)
            .ok_or_else(|| {
                Error::protocol(format!(
                    "could not find group {group} in the delete group response"
                ))
            })
    }
}

/// DeleteGroups v0–2 (classic through v1; flexible from v2).
///
/// Official Apache JSON (`apiKey: 42`, request `listeners: ["broker"]`,
/// `validVersions: "0-2"`, `flexibleVersions: "2+"`) and
/// kafka-protocol 0.18.0 (`DeleteGroupsRequest` /
/// `DeleteGroupsResponse`, `VERSIONS` min=0 max=2). Request encode
/// used `features = ["client"]`; response encode used `broker`.
/// Official listed errors (`DeleteGroupsResponse.java`):
/// `COORDINATOR_LOAD_IN_PROGRESS` (14), `COORDINATOR_NOT_AVAILABLE`
/// (15), `NOT_COORDINATOR` (16), `INVALID_GROUP_ID` (24),
/// `GROUP_AUTHORIZATION_FAILED` (30), `NON_EMPTY_GROUP` (68),
/// `GROUP_ID_NOT_FOUND` (69). Request: `GroupsNames` (classic STRING[]
/// through v1; compact v2+), tagged (v2+). Response: `ThrottleTimeMs`
/// INT32 (v0+), `Results` of `{GroupId, ErrorCode INT16, tagged
/// (v2+)}`, tagged (v2+). **ErrorCode is per-group**, the second field
/// of each DeletableGroupResult after GroupId — not a top-level code
/// after throttle. Measured independently on leftover-empty fixture
/// group `"g"` at **v2**: the first-group ErrorCode is the INT16 at
/// **bytes 7–8**, after throttle, the compact results length, and
/// compact GroupId `"g"` — not bytes 4–5 (ListGroups /
/// DescribeClientQuotas top-level) or 5–6 (DescribeGroups /
/// ConsumerGroupDescribe first-group first field) or 12–13
/// (DescribeProducers first partition). Because `NOT_COORDINATOR` (16)
/// is listed, this is a group-coordinator hop, not a controller hop
/// and not a partition-leader hop.
pub fn encode_delete_groups_request(
    buf: &mut BytesMut,
    version: i16,
    group_ids: &[String],
) -> crate::error::Result<()> {
    encode_delete_groups_ids(buf, version, group_ids)
}

/// Encode DeleteGroups from caller group ids.
pub(crate) fn encode_delete_groups_ids<T: AsRef<str>>(
    buf: &mut BytesMut,
    version: i16,
    group_ids: &[T],
) -> crate::error::Result<()> {
    let flexible = delete_groups_flexible(version)?;
    buf::put_array_len(buf, flexible, Some(group_ids.len()))?;
    for id in group_ids {
        buf::put_string(buf, flexible, Some(id.as_ref()))?;
    }
    if flexible {
        buf::put_empty_tagged_fields(buf);
    }
    Ok(())
}

/// Decode a DeleteGroups request.
pub fn decode_delete_groups_request<B: Buf>(buf: &mut B, version: i16) -> Result<Vec<String>> {
    let flexible = delete_groups_flexible(version)?;
    let n = buf::get_array_len(buf, flexible)?.unwrap_or(0);
    let mut group_ids = Vec::with_capacity(n);
    for _ in 0..n {
        group_ids.push(buf::get_string(buf, flexible)?.unwrap_or_default());
    }
    if flexible {
        buf::skip_tagged_fields(buf)?;
    }
    Ok(group_ids)
}

/// Encode a DeleteGroups response.
///
/// ThrottleTimeMs is the JSON default (`0`) on every spoken version
/// (JSON `0+`).
pub fn encode_delete_groups_response(
    buf: &mut BytesMut,
    version: i16,
    results: &[DeletableGroupResult],
) -> crate::error::Result<()> {
    encode_delete_groups_response_with_throttle(buf, version, results, 0)
}

/// Encode DeleteGroups v0–v2 with ThrottleTimeMs.
///
/// ThrottleTimeMs is JSON `0+`: written on every spoken version.
/// v0–v1 are classic. v2 is flexible. Kafka 4.0 `validVersions` is
/// `0-2`. This crate speaks 0–2. v3+ is not spoken. There is no
/// top-level ErrorCode.
pub fn encode_delete_groups_response_with_throttle(
    buf: &mut BytesMut,
    version: i16,
    results: &[DeletableGroupResult],
    throttle_time_ms: i32,
) -> crate::error::Result<()> {
    let flexible = delete_groups_flexible(version)?;
    buf.put_i32(throttle_time_ms);
    buf::put_array_len(buf, flexible, Some(results.len()))?;
    for r in results {
        buf::put_string(buf, flexible, Some(&r.group_id))?;
        buf.put_i16(r.error_code);
        if flexible {
            buf::put_empty_tagged_fields(buf);
        }
    }
    if flexible {
        buf::put_empty_tagged_fields(buf);
    }
    Ok(())
}

/// Decode a DeleteGroups response.
///
/// Returns `(results, throttle_time_ms)`. ThrottleTimeMs is JSON `0+`
/// (always on the wire). There is no top-level ErrorCode.
pub fn decode_delete_groups_response<B: Buf>(
    buf: &mut B,
    version: i16,
) -> Result<(Vec<DeletableGroupResult>, i32)> {
    let flexible = delete_groups_flexible(version)?;
    let throttle_time_ms = buf::get_i32(buf)?;
    let n = buf::get_array_len(buf, flexible)?.unwrap_or(0);
    let mut results = Vec::with_capacity(n);
    for _ in 0..n {
        let group_id = buf::get_string(buf, flexible)?.unwrap_or_default();
        let error_code = buf::get_i16(buf)?;
        if flexible {
            buf::skip_tagged_fields(buf)?;
        }
        results.push(DeletableGroupResult {
            group_id,
            error_code,
        });
    }
    if flexible {
        buf::skip_tagged_fields(buf)?;
    }
    Ok((results, throttle_time_ms))
}

#[cfg(test)]
mod tests;
