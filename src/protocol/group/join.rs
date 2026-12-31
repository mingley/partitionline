//! JoinGroup codec.

use super::topic_name::detect_invalid_topic_name;
use crate::error::{Error, Result};
use crate::protocol::buf;
use bytes::{Buf, BufMut, BytesMut};
use std::collections::HashMap;

/// `true` when JoinGroup `version` is flexible (v6+).
///
/// v2–v5 are classic. v6 is compact strings/bytes/arrays plus tagged fields
/// (Apache JSON `flexibleVersions: "6+"`). v4 second join with assigned id. v5
/// GroupInstanceId. v7 response ProtocolType / nullable ProtocolName (KIP-559).
/// v8 Reason (KIP-800). v9 SkipAssignment. This crate speaks 2–9. v0–v1 and
/// v10+ are not spoken.
fn join_group_flexible(version: i16) -> Result<bool> {
    match version {
        2..=5 => Ok(false),
        6..=9 => Ok(true),
        other => Err(Error::protocol(format!(
            "JoinGroup version {other} is not implemented"
        ))),
    }
}

/// JoinGroup request (classic v2–v5 or flexible v6–v9).
#[derive(Debug, Clone, Copy)]
pub struct JoinGroupRequest<'a> {
    /// Group id.
    pub group_id: &'a str,
    /// Session timeout.
    pub session_timeout_ms: i32,
    /// Rebalance timeout (JSON `1+`).
    ///
    /// Spoken v2–v9 always write the field. Classic Java `ClassicKafkaConsumer`
    /// sends `max.poll.interval.ms`.
    pub rebalance_timeout_ms: i32,
    /// Member id ([`Self::UNKNOWN_MEMBER_ID`] on first join).
    pub member_id: &'a str,
    /// Kafka `group.instance.id`.
    pub group_instance_id: Option<&'a str>,
    /// Protocol type (`"consumer"`).
    pub protocol_type: &'a str,
    /// Protocol name (`"range"`, `"sticky"`, `"cooperative-sticky"`).
    pub protocol_name: &'a str,
    /// Subscription metadata bytes.
    pub metadata: &'a [u8],
    /// Why the member (re-)joins (v8+, KIP-800). `None` is a null reason.
    pub reason: Option<&'a str>,
}

impl JoinGroupRequest<'_> {
    /// Java `JoinGroupRequest.UNKNOWN_MEMBER_ID`.
    pub const UNKNOWN_MEMBER_ID: &'static str = "";
    /// Java `JoinGroupRequest.UNKNOWN_GENERATION_ID`.
    pub const UNKNOWN_GENERATION_ID: i32 = -1;
    /// Java `JoinGroupRequest.UNKNOWN_PROTOCOL_NAME`.
    pub const UNKNOWN_PROTOCOL_NAME: &'static str = "";

    /// Java `JoinGroupRequest.maybeTruncateReason` (KIP-800; 255 chars).
    #[must_use]
    pub fn maybe_truncate_reason(reason: &str) -> String {
        const MAX: usize = 255;
        reason.chars().take(MAX).collect()
    }

    /// Java `JoinGroupRequest.joinReason`.
    ///
    /// Null or empty JoinGroup Reason is `"not provided"`. Encode still writes
    /// the stored field; this is the logged / reported reason (KIP-800).
    #[must_use]
    pub fn join_reason(reason: Option<&str>) -> &str {
        match reason {
            Some(r) if !r.is_empty() => r,
            _ => "not provided",
        }
    }

    /// Java `JoinGroupRequest.validateGroupInstanceId`.
    ///
    /// Java `Topic.validate` with prefix `"Group instance id"` (empty, `.`,
    /// `..`, UTF-16 length above 249, or characters other than ASCII
    /// alphanumerics / `.` / `_` / `-`). Encode does not call this; Java
    /// Builder does not either. See [`Topic::validate`](crate::protocol::group::Topic::validate) for the topic-name
    /// prefix.
    pub fn validate_group_instance_id(id: &str) -> Result<()> {
        match detect_invalid_topic_name(id) {
            Some(reason) => Err(Error::protocol(format!(
                "Group instance id is invalid: {reason}"
            ))),
            None => Ok(()),
        }
    }

    /// Java `JoinGroupRequest.requiresKnownMemberId(short)` (KIP-394; v4+).
    #[must_use]
    pub const fn requires_known_member_id(api_version: i16) -> bool {
        api_version >= 4
    }

    /// Java `JoinGroupRequest.requiresKnownMemberId(JoinGroupRequestData, short)`.
    ///
    /// Dynamic members on JoinGroup v4+ with [`Self::UNKNOWN_MEMBER_ID`] must
    /// rejoin after `MEMBER_ID_REQUIRED`. Static members (`group.instance.id`)
    /// and JoinGroup v2–v3 join in one RPC.
    #[must_use]
    pub fn requires_known_member_id_for(
        member_id: &str,
        group_instance_id: Option<&str>,
        api_version: i16,
    ) -> bool {
        group_instance_id.is_none()
            && member_id == Self::UNKNOWN_MEMBER_ID
            && Self::requires_known_member_id(api_version)
    }

    /// Java `JoinGroupRequest.supportsSkippingAssignment`.
    #[must_use]
    pub const fn supports_skipping_assignment(api_version: i16) -> bool {
        api_version >= 9
    }

    /// Java `JoinGroupRequest.getErrorResponse`.
    ///
    /// Generation is [`Self::UNKNOWN_GENERATION_ID`]. Protocol name is
    /// [`Self::UNKNOWN_PROTOCOL_NAME`] (encode writes null on v7+). Leader and
    /// member id are [`Self::UNKNOWN_MEMBER_ID`]. Members is empty. ProtocolType
    /// stays the JSON default (`null`) on v7+. SkipAssignment stays the JSON
    /// default (`false`) on v9+; official Java `getErrorResponse` does not set it.
    /// ThrottleTimeMs is written on every spoken version from `throttle_time_ms`
    /// (JSON `2+`; this crate does not speak v0–v1). Convenience encode still
    /// writes `0`. This crate speaks 2–9.
    pub fn error_response(
        buf: &mut BytesMut,
        version: i16,
        error_code: i16,
        throttle_time_ms: i32,
    ) -> crate::error::Result<()> {
        encode_join_group_response_with_throttle(
            buf,
            version,
            error_code,
            Self::UNKNOWN_GENERATION_ID,
            Self::UNKNOWN_PROTOCOL_NAME,
            Self::UNKNOWN_MEMBER_ID,
            Self::UNKNOWN_MEMBER_ID,
            &[],
            throttle_time_ms,
        )
    }

    /// Java `JoinGroupRequest.Builder.build`.
    ///
    /// A present `group.instance.id` below v5 is
    /// `UnsupportedVersionException` (Java `!= null`, so empty is still
    /// present). Encode still omits the field on those versions; this is
    /// the Builder check. This crate speaks JoinGroup v2–v9.
    pub fn build(version: i16, group_instance_id: Option<&str>) -> Result<()> {
        if group_instance_id.is_some() && version < 5 {
            return Err(Error::Unsupported(format!(
                "The broker join group protocol version {version} does not support usage of config group.instance.id."
            )));
        }
        Ok(())
    }
}

/// Java `JoinGroupResponse` helpers.
pub struct JoinGroupResponse;

impl JoinGroupResponse {
    /// Java `JoinGroupResponse.isLeader` (`memberId.equals(leader)`).
    #[must_use]
    pub fn is_leader(member_id: &str, leader: &str) -> bool {
        member_id == leader
    }

    /// Java `JoinGroupResponse.shouldClientThrottle`.
    #[must_use]
    pub const fn should_client_throttle(version: i16) -> bool {
        version >= 3
    }

    /// Java `JoinGroupResponse(JoinGroupResponseData, short)` ProtocolName rewrite.
    ///
    /// Below v7 a null name becomes empty (those versions have no nullable
    /// ProtocolName). v7+ an empty name becomes null. Other values stay
    /// as given. Encode of [`JoinGroupRequest::UNKNOWN_PROTOCOL_NAME`]
    /// already writes null on v7+.
    #[must_use]
    pub fn protocol_name(version: i16, protocol_name: Option<&str>) -> Option<&str> {
        if version < 7 && protocol_name.is_none() {
            Some("")
        } else if version >= 7 && protocol_name == Some("") {
            None
        } else {
            protocol_name
        }
    }

    /// Java `JoinGroupResponse.errorCounts`.
    ///
    /// Top-level `errorCode` only, including `NONE` (Java
    /// `Collections.singletonMap`). This is not Heartbeat / SyncGroup /
    /// InitProducerId / EndTxn / AddOffsetsToTxn `errorCounts`.
    #[must_use]
    pub fn error_counts(error_code: i16) -> HashMap<i16, i32> {
        HashMap::from([(error_code, 1)])
    }
}

/// One JoinGroup Protocols entry (Java `partition.assignment.strategy`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct JoinGroupProtocol<'a> {
    /// Protocol name (`"range"`, `"sticky"`, `"cooperative-sticky"`).
    pub name: &'a str,
    /// Subscription metadata bytes for this assignor.
    pub metadata: &'a [u8],
}

impl<'a> JoinGroupProtocol<'a> {
    /// Protocol `name` with `metadata`.
    #[must_use]
    pub fn new(name: &'a str, metadata: &'a [u8]) -> Self {
        Self { name, metadata }
    }
}

/// Owned JoinGroup Protocols entry (decode).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct JoinGroupProtocolOwned {
    /// Protocol name.
    pub name: String,
    /// Subscription metadata bytes for this assignor.
    pub metadata: Vec<u8>,
}

/// JoinGroup request with Protocols of N.
#[derive(Debug, Clone, Copy)]
pub struct JoinGroupProtocolsRequest<'a> {
    /// Group id.
    pub group_id: &'a str,
    /// Session timeout.
    pub session_timeout_ms: i32,
    /// Rebalance timeout (JSON `1+`). Spoken v2–v9 always write the field.
    pub rebalance_timeout_ms: i32,
    /// Member id ([`JoinGroupRequest::UNKNOWN_MEMBER_ID`] on first join).
    pub member_id: &'a str,
    /// Kafka `group.instance.id`.
    pub group_instance_id: Option<&'a str>,
    /// Protocol type (`"consumer"`).
    pub protocol_type: &'a str,
    /// Assignors in preference order (Java `partition.assignment.strategy`).
    pub protocols: &'a [JoinGroupProtocol<'a>],
    /// Why the member (re-)joins (v8+, KIP-800). `None` is a null reason.
    pub reason: Option<&'a str>,
}

/// Encode JoinGroup v2–v9.
///
/// Kafka 4.0 JSON: `validVersions: "2-9"`, `flexibleVersions: "6+"`.
/// v2–v4 are GroupId, SessionTimeoutMs, RebalanceTimeoutMs, MemberId,
/// ProtocolType, and Protocols (v2 and v3 match). v5 GroupInstanceId.
/// v6 flexible. v8 Reason. This crate speaks 2–9. v0–v1 and v10+ are
/// not spoken. Protocols of 1.
pub fn encode_join_group_request(
    buf: &mut BytesMut,
    version: i16,
    req: &JoinGroupRequest<'_>,
) -> crate::error::Result<()> {
    encode_join_group_protocols_request(
        buf,
        version,
        &JoinGroupProtocolsRequest {
            group_id: req.group_id,
            session_timeout_ms: req.session_timeout_ms,
            rebalance_timeout_ms: req.rebalance_timeout_ms,
            member_id: req.member_id,
            group_instance_id: req.group_instance_id,
            protocol_type: req.protocol_type,
            protocols: &[JoinGroupProtocol::new(req.protocol_name, req.metadata)],
            reason: req.reason,
        },
    )
}

/// Encode JoinGroup with Protocols of N (v2–v9).
pub fn encode_join_group_protocols_request(
    buf: &mut BytesMut,
    version: i16,
    req: &JoinGroupProtocolsRequest<'_>,
) -> crate::error::Result<()> {
    let flexible = join_group_flexible(version)?;
    buf::put_string(buf, flexible, Some(req.group_id))?;
    buf.put_i32(req.session_timeout_ms);
    buf.put_i32(req.rebalance_timeout_ms);
    buf::put_string(buf, flexible, Some(req.member_id))?;
    if version >= 5 {
        buf::put_string(buf, flexible, req.group_instance_id)?;
    }
    buf::put_string(buf, flexible, Some(req.protocol_type))?;
    buf::put_array_len(buf, flexible, Some(req.protocols.len()))?;
    for p in req.protocols {
        buf::put_string(buf, flexible, Some(p.name))?;
        buf::put_bytes(buf, flexible, Some(p.metadata))?;
        if flexible {
            buf::put_empty_tagged_fields(buf);
        }
    }
    if version >= 8 {
        buf::put_string(buf, true, req.reason)?;
    }
    if flexible {
        buf::put_empty_tagged_fields(buf);
    }
    Ok(())
}

/// Decode JoinGroup: `(group_id, member_id, instance_id, metadata, reason)`.
///
/// `reason` is `None` below v8 (KIP-800). `metadata` is the first Protocols
/// entry; use [`decode_join_group_request_protocols`] for Protocols of N.
#[expect(
    clippy::type_complexity,
    reason = "decoded JoinGroup is group, member, instance, metadata, reason"
)]
pub fn decode_join_group_request<B: Buf>(
    buf: &mut B,
    version: i16,
) -> Result<(String, String, Option<String>, Vec<u8>, Option<String>)> {
    let (group_id, member_id, instance, protocols, reason, ..) =
        decode_join_group_request_protocols(buf, version)?;
    let metadata = protocols
        .first()
        .map(|p| p.metadata.clone())
        .unwrap_or_default();
    Ok((group_id, member_id, instance, metadata, reason))
}

/// Decode JoinGroup Protocols of N (v2–v9).
///
/// Returns `(group_id, member_id, instance_id, protocols, reason,
/// session_timeout_ms, rebalance_timeout_ms, protocol_type)`. SessionTimeoutMs
/// is JSON `0+` (INT32 after GroupId; official Java
/// `JoinGroupRequestData.sessionTimeoutMs`). RebalanceTimeoutMs is JSON
/// `1+` (INT32 after SessionTimeoutMs; spoken v2–v9 always on the wire;
/// official Java `JoinGroupRequestData.rebalanceTimeoutMs`). ProtocolType
/// is JSON `0+` (STRING after GroupInstanceId on v5+ / after MemberId
/// below v5; official Java `JoinGroupRequestData.protocolType`).
#[expect(
    clippy::type_complexity,
    reason = "decoded JoinGroup is group, member, instance, protocols, reason, session timeout, rebalance timeout, and protocol type together"
)]
pub fn decode_join_group_request_protocols<B: Buf>(
    buf: &mut B,
    version: i16,
) -> Result<(
    String,
    String,
    Option<String>,
    Vec<JoinGroupProtocolOwned>,
    Option<String>,
    i32,
    i32,
    String,
)> {
    let flexible = join_group_flexible(version)?;
    let group_id = buf::get_string(buf, flexible)?.unwrap_or_default();
    let session_timeout_ms = buf::get_i32(buf)?;
    let rebalance_timeout_ms = buf::get_i32(buf)?;
    let member_id = buf::get_string(buf, flexible)?.unwrap_or_default();
    let instance = if version >= 5 {
        buf::get_string(buf, flexible)?
    } else {
        None
    };
    let protocol_type = buf::get_string(buf, flexible)?.unwrap_or_default();
    let n = buf::get_array_len(buf, flexible)?.unwrap_or(0);
    let mut protocols = Vec::with_capacity(n);
    for _ in 0..n {
        let name = buf::get_string(buf, flexible)?.unwrap_or_default();
        let metadata = buf::get_bytes(buf, flexible)?.unwrap_or_default();
        if flexible {
            buf::skip_tagged_fields(buf)?;
        }
        protocols.push(JoinGroupProtocolOwned { name, metadata });
    }
    let reason = if version >= 8 {
        buf::get_string(buf, true)?
    } else {
        None
    };
    if flexible {
        buf::skip_tagged_fields(buf)?;
    }
    Ok((
        group_id,
        member_id,
        instance,
        protocols,
        reason,
        session_timeout_ms,
        rebalance_timeout_ms,
        protocol_type,
    ))
}

/// One member in a JoinGroup response (leader sees all).
#[derive(Debug, Clone)]
pub struct JoinMember {
    /// Member id.
    pub member_id: String,
    /// Group instance id (JSON `5+`; default null).
    pub group_instance_id: Option<String>,
    /// Subscription metadata bytes.
    pub metadata: Vec<u8>,
}

/// Encode JoinGroup: generation, protocol, leader, members.
///
/// Java `JoinGroupResponse` writes empty [`JoinGroupRequest::UNKNOWN_PROTOCOL_NAME`]
/// as a null ProtocolName on v7+ (nullable) and as an empty string below v7.
/// ProtocolType is the JSON default (`null`) on v7+.
#[expect(
    clippy::too_many_arguments,
    reason = "JoinGroup response fields match the Apache JSON layout"
)]
pub fn encode_join_group_response(
    buf: &mut BytesMut,
    version: i16,
    error_code: i16,
    generation_id: i32,
    protocol_name: &str,
    leader: &str,
    member_id: &str,
    members: &[JoinMember],
) -> crate::error::Result<()> {
    encode_join_group_response_with_protocol_type(
        buf,
        version,
        error_code,
        generation_id,
        protocol_name,
        leader,
        member_id,
        members,
        None,
    )
}

/// Encode JoinGroup v2–v9 with ProtocolType.
///
/// Below v7 ProtocolType is omitted even when the body has a value.
/// Decode fills `None`. Empty string is still present (Java `!= null`).
/// [`encode_join_group_response`] still writes null. ProtocolName empty
/// still becomes null on v7+. ThrottleTimeMs is the JSON default (`0`)
/// (JSON `2+`).
#[expect(
    clippy::too_many_arguments,
    reason = "JoinGroup response fields match the Apache JSON layout plus ProtocolType"
)]
pub fn encode_join_group_response_with_protocol_type(
    buf: &mut BytesMut,
    version: i16,
    error_code: i16,
    generation_id: i32,
    protocol_name: &str,
    leader: &str,
    member_id: &str,
    members: &[JoinMember],
    protocol_type: Option<&str>,
) -> crate::error::Result<()> {
    encode_join_group_response_fields(
        buf,
        version,
        error_code,
        generation_id,
        protocol_name,
        leader,
        member_id,
        members,
        protocol_type,
        0,
        false,
    )
}

/// Encode JoinGroup v2–v9 with ThrottleTimeMs.
///
/// ThrottleTimeMs is JSON `2+`: written on every spoken version (this crate
/// does not speak v0–v1). v2–v5 are classic. v6–v9 are flexible. v5
/// GroupInstanceId is on members (`JoinMember.group_instance_id`; below v5
/// omitted even when Some; decode fills `None`). v7 ProtocolType / nullable
/// ProtocolName. v8 is the same layout as v7 (Reason is on the request). v9
/// SkipAssignment. This crate speaks 2–9. v0–v1 and v10+ are not spoken.
/// ProtocolType stays the JSON default (`null`). SkipAssignment stays the JSON
/// default (`false`) ([`encode_join_group_response_with_skip_assignment`]).
#[expect(
    clippy::too_many_arguments,
    reason = "JoinGroup response fields match the Apache JSON layout plus ThrottleTimeMs"
)]
pub fn encode_join_group_response_with_throttle(
    buf: &mut BytesMut,
    version: i16,
    error_code: i16,
    generation_id: i32,
    protocol_name: &str,
    leader: &str,
    member_id: &str,
    members: &[JoinMember],
    throttle_time_ms: i32,
) -> crate::error::Result<()> {
    encode_join_group_response_fields(
        buf,
        version,
        error_code,
        generation_id,
        protocol_name,
        leader,
        member_id,
        members,
        None,
        throttle_time_ms,
        false,
    )
}

/// Encode JoinGroup v2–v9 with SkipAssignment (JSON `9+`).
///
/// Below v9 the flag is omitted even when true; decode fills `false`.
/// [`encode_join_group_response`] still writes `false`. ProtocolType stays
/// null. ThrottleTimeMs stays `0`. This is not member GroupInstanceId /
/// ProtocolType / ThrottleTimeMs.
#[expect(
    clippy::too_many_arguments,
    reason = "JoinGroup response fields match the Apache JSON layout plus SkipAssignment"
)]
pub fn encode_join_group_response_with_skip_assignment(
    buf: &mut BytesMut,
    version: i16,
    error_code: i16,
    generation_id: i32,
    protocol_name: &str,
    leader: &str,
    member_id: &str,
    members: &[JoinMember],
    skip_assignment: bool,
) -> crate::error::Result<()> {
    encode_join_group_response_fields(
        buf,
        version,
        error_code,
        generation_id,
        protocol_name,
        leader,
        member_id,
        members,
        None,
        0,
        skip_assignment,
    )
}

#[expect(
    clippy::too_many_arguments,
    reason = "JoinGroup response fields match the Apache JSON layout plus ProtocolType, ThrottleTimeMs, and SkipAssignment"
)]
fn encode_join_group_response_fields(
    buf: &mut BytesMut,
    version: i16,
    error_code: i16,
    generation_id: i32,
    protocol_name: &str,
    leader: &str,
    member_id: &str,
    members: &[JoinMember],
    protocol_type: Option<&str>,
    throttle_time_ms: i32,
    skip_assignment: bool,
) -> crate::error::Result<()> {
    let flexible = join_group_flexible(version)?;
    buf.put_i32(throttle_time_ms);
    buf.put_i16(error_code);
    buf.put_i32(generation_id);
    if version >= 7 {
        buf::put_string(buf, true, protocol_type)?;
    }
    let protocol_name = if version >= 7 && protocol_name.is_empty() {
        None
    } else {
        Some(protocol_name)
    };
    buf::put_string(buf, flexible, protocol_name)?;
    buf::put_string(buf, flexible, Some(leader))?;
    if JoinGroupRequest::supports_skipping_assignment(version) {
        buf.put_u8(u8::from(skip_assignment));
    }
    buf::put_string(buf, flexible, Some(member_id))?;
    buf::put_array_len(buf, flexible, Some(members.len()))?;
    for m in members {
        buf::put_string(buf, flexible, Some(&m.member_id))?;
        if version >= 5 {
            buf::put_string(buf, flexible, m.group_instance_id.as_deref())?;
        }
        buf::put_bytes(buf, flexible, Some(&m.metadata))?;
        if flexible {
            buf::put_empty_tagged_fields(buf);
        }
    }
    if flexible {
        buf::put_empty_tagged_fields(buf);
    }
    Ok(())
}

/// Decode JoinGroup: `(error, generation, protocol, leader, member_id,
/// skip_assignment, members, protocol_type, throttle_time_ms)`.
///
/// Below v7 ProtocolType is omitted; decode fills `None`. ThrottleTimeMs is
/// JSON `2+` (always on the wire for spoken versions).
#[expect(
    clippy::type_complexity,
    reason = "JoinGroup response is error, generation, protocol, leader, member, skip, members, protocol type, throttle"
)]
pub fn decode_join_group_response<B: Buf>(
    buf: &mut B,
    version: i16,
) -> Result<(
    i16,
    i32,
    String,
    String,
    String,
    bool,
    Vec<JoinMember>,
    Option<String>,
    i32,
)> {
    let flexible = join_group_flexible(version)?;
    let throttle_time_ms = buf::get_i32(buf)?;
    let error = buf::get_i16(buf)?;
    let generation = buf::get_i32(buf)?;
    let protocol_type = if version >= 7 {
        buf::get_string(buf, true)?
    } else {
        None
    };
    let protocol = buf::get_string(buf, flexible)?.unwrap_or_default();
    let leader = buf::get_string(buf, flexible)?.unwrap_or_default();
    let skip_assignment = if JoinGroupRequest::supports_skipping_assignment(version) {
        buf::get_bool(buf)?
    } else {
        false
    };
    let member_id = buf::get_string(buf, flexible)?.unwrap_or_default();
    let n = buf::get_array_len(buf, flexible)?.unwrap_or(0);
    let mut members = Vec::with_capacity(n);
    for _ in 0..n {
        let mid = buf::get_string(buf, flexible)?.unwrap_or_default();
        let group_instance_id = if version >= 5 {
            buf::get_string(buf, flexible)?
        } else {
            None
        };
        let metadata = buf::get_bytes(buf, flexible)?.unwrap_or_default();
        if flexible {
            buf::skip_tagged_fields(buf)?;
        }
        members.push(JoinMember {
            member_id: mid,
            group_instance_id,
            metadata,
        });
    }
    if flexible {
        buf::skip_tagged_fields(buf)?;
    }
    Ok((
        error,
        generation,
        protocol,
        leader,
        member_id,
        skip_assignment,
        members,
        protocol_type,
        throttle_time_ms,
    ))
}

#[cfg(test)]
mod tests;
