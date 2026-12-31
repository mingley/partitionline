//! LeaveGroup codec.

use crate::error::{Error, Result};
use crate::protocol::buf;
use bytes::{Buf, BufMut, BytesMut};
use std::collections::HashMap;

/// Encode LeaveGroup v0 (group id + one member id).
pub fn encode_leave_group_request(
    buf: &mut BytesMut,
    group_id: &str,
    member_id: &str,
) -> crate::error::Result<()> {
    buf::put_string(buf, false, Some(group_id))?;
    buf::put_string(buf, false, Some(member_id))?;
    Ok(())
}

/// One member in LeaveGroup v3+ (KIP-345). `reason` is v5+ (KIP-800).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LeaveGroupMember {
    /// Kafka member id, or empty when removing by [`Self::group_instance_id`].
    pub member_id: String,
    /// Kafka `group.instance.id`, when present.
    pub group_instance_id: Option<String>,
    /// Why the member left (LeaveGroup v5+). `None` is a null reason.
    pub reason: Option<String>,
}

/// Per-member LeaveGroup v3+ result.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LeaveGroupMemberResult {
    /// Kafka member id.
    pub member_id: String,
    /// Kafka `group.instance.id`, when present.
    pub group_instance_id: Option<String>,
    /// Per-member error code (`0` is success).
    pub error_code: i16,
}

/// `true` when LeaveGroup `version` is flexible (v4+).
///
/// v0–v3 are classic. v4 is compact arrays/strings plus tagged fields
/// (Apache JSON `flexibleVersions: "4+"`). v5 adds per-member `Reason`
/// (KIP-800).
fn leave_group_flexible(version: i16) -> Result<bool> {
    match version {
        0..=3 => Ok(false),
        4 | 5 => Ok(true),
        other => Err(Error::protocol(format!(
            "LeaveGroup version {other} is not implemented"
        ))),
    }
}

/// Encode LeaveGroup v0–v5.
///
/// Kafka 4.0 JSON: `validVersions: "0-5"`, `flexibleVersions: "4+"`. v0–v2 are
/// GroupId + MemberId (v1 and v2 match v0). v3 Members + GroupInstanceId. v4
/// flexible. v5 Reason (KIP-800). This crate speaks 0–5.
///
/// Java `LeaveGroupRequest.Builder` rejects an empty member list and rejects
/// more than one member below v3. Instance id and reason on v0–v2 are omitted
/// (not an error).
pub fn encode_leave_group_request_members(
    buf: &mut BytesMut,
    version: i16,
    group_id: &str,
    members: &[LeaveGroupMember],
) -> crate::error::Result<()> {
    let flexible = leave_group_flexible(version)?;
    if members.is_empty() {
        return Err(Error::protocol("leaving members should not be empty"));
    }
    if version < 3 && members.len() != 1 {
        return Err(Error::Unsupported(format!(
            "Version {version} leave group request only supports single member instance than {} members",
            members.len()
        )));
    }
    buf::put_string(buf, flexible, Some(group_id))?;
    if version >= 3 {
        buf::put_array_len(buf, flexible, Some(members.len()))?;
        for m in members {
            buf::put_string(buf, flexible, Some(&m.member_id))?;
            buf::put_string(buf, flexible, m.group_instance_id.as_deref())?;
            if version >= 5 {
                buf::put_string(buf, flexible, m.reason.as_deref())?;
            }
            if flexible {
                buf::put_empty_tagged_fields(buf);
            }
        }
        if flexible {
            buf::put_empty_tagged_fields(buf);
        }
        return Ok(());
    }
    let member_id = members.first().map(|m| m.member_id.as_str()).unwrap_or("");
    buf::put_string(buf, flexible, Some(member_id))?;
    Ok(())
}

/// Decode LeaveGroup: `(group_id, member_id)` (v0 body).
pub fn decode_leave_group_request<B: Buf>(buf: &mut B) -> Result<(String, String)> {
    let (g, members) = decode_leave_group_request_version(buf, 0)?;
    Ok((
        g,
        members
            .into_iter()
            .next()
            .map(|m| m.member_id)
            .unwrap_or_default(),
    ))
}

/// Decode LeaveGroup v0–v5: `(group_id, members)`.
pub fn decode_leave_group_request_version<B: Buf>(
    buf: &mut B,
    version: i16,
) -> Result<(String, Vec<LeaveGroupMember>)> {
    let flexible = leave_group_flexible(version)?;
    let group_id = buf::get_string(buf, flexible)?.unwrap_or_default();
    if version >= 3 {
        let n = buf::get_array_len(buf, flexible)?.unwrap_or(0);
        let mut members = Vec::with_capacity(n);
        for _ in 0..n {
            let member_id = buf::get_string(buf, flexible)?.unwrap_or_default();
            let group_instance_id = buf::get_string(buf, flexible)?;
            let reason = if version >= 5 {
                buf::get_string(buf, flexible)?
            } else {
                None
            };
            if flexible {
                buf::skip_tagged_fields(buf)?;
            }
            members.push(LeaveGroupMember {
                member_id,
                group_instance_id,
                reason,
            });
        }
        if flexible {
            buf::skip_tagged_fields(buf)?;
        }
        return Ok((group_id, members));
    }
    // Official JSON: "Version 1 and 2 are the same as version 0."
    // MemberId is v0–v2. GroupInstanceId lives on Members (v3+).
    let member_id = buf::get_string(buf, flexible)?.unwrap_or_default();
    Ok((
        group_id,
        vec![LeaveGroupMember {
            member_id,
            group_instance_id: None,
            reason: None,
        }],
    ))
}

/// Encode LeaveGroup v0: error code only.
pub fn encode_leave_group_response(
    buf: &mut BytesMut,
    error_code: i16,
) -> crate::error::Result<()> {
    encode_leave_group_response_version(buf, 0, error_code, &[])
}

/// Encode LeaveGroup v0–v5. Throttle is `0` on v1+. Members are v3+.
/// v4+ is flexible. v5 response body matches v4.
pub fn encode_leave_group_response_version(
    buf: &mut BytesMut,
    version: i16,
    error_code: i16,
    members: &[LeaveGroupMemberResult],
) -> crate::error::Result<()> {
    encode_leave_group_response_with_throttle(buf, version, error_code, members, 0)
}

/// Encode LeaveGroup v0–v5 with ThrottleTimeMs.
///
/// Below v1 ThrottleTimeMs is omitted even when the body has a non-zero
/// value. Decode fills `0`. Members are v3+. v4+ is flexible.
pub fn encode_leave_group_response_with_throttle(
    buf: &mut BytesMut,
    version: i16,
    error_code: i16,
    members: &[LeaveGroupMemberResult],
    throttle_time_ms: i32,
) -> crate::error::Result<()> {
    let flexible = leave_group_flexible(version)?;
    if version >= 1 {
        buf.put_i32(throttle_time_ms);
    }
    buf.put_i16(error_code);
    if version >= 3 {
        buf::put_array_len(buf, flexible, Some(members.len()))?;
        for m in members {
            buf::put_string(buf, flexible, Some(&m.member_id))?;
            buf::put_string(buf, flexible, m.group_instance_id.as_deref())?;
            buf.put_i16(m.error_code);
            if flexible {
                buf::put_empty_tagged_fields(buf);
            }
        }
    }
    if flexible {
        buf::put_empty_tagged_fields(buf);
    }
    Ok(())
}

/// Decode LeaveGroup v0: error code.
pub fn decode_leave_group_response<B: Buf>(buf: &mut B) -> Result<i16> {
    Ok(decode_leave_group_response_version(buf, 0)?.0)
}

/// Decode LeaveGroup v0–v5: `(error_code, members, throttle_time_ms)`.
///
/// Members are empty below v3. Below v1 ThrottleTimeMs is omitted; decode
/// fills `0`.
pub fn decode_leave_group_response_version<B: Buf>(
    buf: &mut B,
    version: i16,
) -> Result<(i16, Vec<LeaveGroupMemberResult>, i32)> {
    let flexible = leave_group_flexible(version)?;
    let throttle_time_ms = if version >= 1 { buf::get_i32(buf)? } else { 0 };
    let error_code = buf::get_i16(buf)?;
    let mut members = Vec::new();
    if version >= 3 {
        let n = buf::get_array_len(buf, flexible)?.unwrap_or(0);
        for _ in 0..n {
            let member_id = buf::get_string(buf, flexible)?.unwrap_or_default();
            let group_instance_id = buf::get_string(buf, flexible)?;
            let err = buf::get_i16(buf)?;
            if flexible {
                buf::skip_tagged_fields(buf)?;
            }
            members.push(LeaveGroupMemberResult {
                member_id,
                group_instance_id,
                error_code: err,
            });
        }
    }
    if flexible {
        buf::skip_tagged_fields(buf)?;
    }
    Ok((error_code, members, throttle_time_ms))
}

/// Java `LeaveGroupRequest` helpers.
pub struct LeaveGroupRequest;

impl LeaveGroupRequest {
    /// Java `LeaveGroupRequest.getErrorResponse`.
    ///
    /// Members stay empty (request members are not copied). ThrottleTimeMs
    /// is written on v1+ from `throttle_time_ms`. Below v1 the field is
    /// omitted even when that value is non-zero. Decode fills `0`.
    pub fn error_response(
        buf: &mut BytesMut,
        version: i16,
        error_code: i16,
        throttle_time_ms: i32,
    ) -> crate::error::Result<()> {
        encode_leave_group_response_with_throttle(buf, version, error_code, &[], throttle_time_ms)
    }

    /// Java `LeaveGroupRequest.members`.
    ///
    /// v0–v2 is a singleton of the first member's `member_id` (Java
    /// `data.memberId()`); instance id and reason stay unset. Empty
    /// members is a singleton with empty `member_id` (JSON default).
    /// v3+ is the request Members list.
    #[must_use]
    pub fn members(version: i16, members: &[LeaveGroupMember]) -> Vec<LeaveGroupMember> {
        if version <= 2 {
            let member_id = members
                .first()
                .map(|m| m.member_id.clone())
                .unwrap_or_default();
            vec![LeaveGroupMember {
                member_id,
                group_instance_id: None,
                reason: None,
            }]
        } else {
            members.to_vec()
        }
    }

    /// Java `LeaveGroupRequest.Builder.build`.
    ///
    /// Empty members is `IllegalArgumentException` (Java the Builder
    /// constructor). More than one member below v3 is
    /// `UnsupportedVersionException`. Encode still rejects those cases;
    /// this is the Builder rewrite. Below v3 the body is the first
    /// member's `memberId` only (instance id and reason stay unset).
    /// v3+ is the Members list as-is. This crate speaks 0–5. This is
    /// not [`Self::members`] / [`Self::error_response`] / JoinGroup
    /// `Builder.build`.
    pub fn build(version: i16, members: &[LeaveGroupMember]) -> Result<Vec<LeaveGroupMember>> {
        if members.is_empty() {
            return Err(Error::protocol("leaving members should not be empty"));
        }
        if version < 3 && members.len() != 1 {
            return Err(Error::Unsupported(format!(
                "Version {version} leave group request only supports single member instance than {} members",
                members.len()
            )));
        }
        Ok(Self::members(version, members))
    }
}

/// Java `LeaveGroupResponse` helpers.
pub struct LeaveGroupResponse;

impl LeaveGroupResponse {
    /// Java `LeaveGroupResponse.shouldClientThrottle`.
    #[must_use]
    pub const fn should_client_throttle(version: i16) -> bool {
        version >= 2
    }

    /// Java `LeaveGroupResponse.errorCounts`.
    ///
    /// Counts the top-level `errorCode` (including `NONE`) plus each
    /// member-level code (including `NONE`). Members are empty below v3,
    /// so that case is the top-level code alone.
    #[must_use]
    pub fn error_counts(error_code: i16, members: &[LeaveGroupMemberResult]) -> HashMap<i16, i32> {
        let mut counts = HashMap::new();
        let count = counts.entry(error_code).or_insert(0);
        *count += 1;
        for member in members {
            let count = counts.entry(member.error_code).or_insert(0);
            *count += 1;
        }
        counts
    }

    /// Java `LeaveGroupResponse.error`.
    ///
    /// Top-level `errorCode` when it is not `NONE`; otherwise the first
    /// member-level non-`NONE` code; otherwise `NONE`.
    #[must_use]
    pub fn error(error_code: i16, members: &[LeaveGroupMemberResult]) -> i16 {
        if error_code != 0 {
            return error_code;
        }
        for member in members {
            if member.error_code != 0 {
                return member.error_code;
            }
        }
        0
    }

    /// Java `LeaveGroupResponse(LeaveGroupResponseData, short)`.
    ///
    /// v3+ keeps `error_code` and `members`. Below v3, a non-`NONE`
    /// top-level code drops members and keeps that code. `NONE` at the
    /// top requires exactly one member (`UnsupportedVersionException`
    /// otherwise) and copies that member's `errorCode` onto the
    /// top-level; members are dropped. Throttle is the JSON default
    /// (`0`) on v1+ (Java `new LeaveGroupResponseData()` does not copy
    /// throttle).
    pub fn for_version(
        version: i16,
        error_code: i16,
        members: &[LeaveGroupMemberResult],
    ) -> Result<(i16, Vec<LeaveGroupMemberResult>)> {
        if version >= 3 {
            return Ok((error_code, members.to_vec()));
        }
        if error_code != 0 {
            return Ok((error_code, Vec::new()));
        }
        match members {
            [member] => Ok((member.error_code, Vec::new())),
            _ => Err(Error::Unsupported(format!(
                "LeaveGroup response version {version} can only contain one member, got {} members.",
                members.len()
            ))),
        }
    }

    /// Java `LeaveGroupResponse(List, Errors, int, short)`.
    ///
    /// v3+ keeps `error_code` and `members`. v0–v2 fold [`Self::error`]
    /// into the top-level code and drop members (zero or many members
    /// are allowed; unlike [`Self::for_version`] this does not require
    /// exactly one). Throttle is the JSON default (`0`) on v1+ (omitted
    /// on v0). [`Self::encode_from_members`] writes the Java
    /// `throttleTimeMs` argument.
    #[must_use]
    pub fn from_members(
        version: i16,
        error_code: i16,
        members: &[LeaveGroupMemberResult],
    ) -> (i16, Vec<LeaveGroupMemberResult>) {
        if version <= 2 {
            (Self::error(error_code, members), Vec::new())
        } else {
            (error_code, members.to_vec())
        }
    }

    /// Java `LeaveGroupResponse(List, Errors, int, short)` encode.
    ///
    /// Body is [`Self::from_members`]. ThrottleTimeMs is written on v1+
    /// from `throttle_time_ms`. Below v1 the field is omitted even when
    /// that value is non-zero. Decode fills `0`. Convenience
    /// [`encode_leave_group_response_version`] still writes throttle `0`.
    /// This crate speaks 0–5. This is not [`Self::from_members`] /
    /// [`Self::for_version`] / [`LeaveGroupRequest::error_response`].
    pub fn encode_from_members(
        buf: &mut BytesMut,
        version: i16,
        error_code: i16,
        members: &[LeaveGroupMemberResult],
        throttle_time_ms: i32,
    ) -> crate::error::Result<()> {
        let (error_code, members) = Self::from_members(version, error_code, members);
        encode_leave_group_response_with_throttle(
            buf,
            version,
            error_code,
            &members,
            throttle_time_ms,
        )
    }
}

#[cfg(test)]
mod tests;
