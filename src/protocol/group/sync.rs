//! SyncGroup codec.

use crate::error::{Error, Result};
use crate::protocol::buf;
use bytes::{Buf, BufMut, BytesMut};
use std::collections::HashMap;

/// `true` when SyncGroup `version` is flexible (v4+).
///
/// v0–v3 are classic. v4 is compact strings/bytes/arrays plus tagged fields
/// (Apache JSON `flexibleVersions: "4+"`). v5 adds ProtocolType / ProtocolName
/// (KIP-559). v1+ ThrottleTimeMs. v3 GroupInstanceId. This crate speaks 0–5.
fn sync_group_flexible(version: i16) -> Result<bool> {
    match version {
        0..=3 => Ok(false),
        4..=5 => Ok(true),
        other => Err(Error::protocol(format!(
            "SyncGroup version {other} is not implemented"
        ))),
    }
}

/// SyncGroup request (classic v0–v3 or flexible v4–v5).
#[derive(Debug, Clone, Copy)]
pub struct SyncGroupRequest<'a> {
    /// Group id.
    pub group_id: &'a str,
    /// Generation id from JoinGroup.
    pub generation_id: i32,
    /// Member id assigned by the coordinator.
    pub member_id: &'a str,
    /// Kafka `group.instance.id`.
    pub group_instance_id: Option<&'a str>,
    /// Protocol type (`"consumer"`). Written on v5+ (KIP-559).
    pub protocol_type: &'a str,
    /// Protocol name (`"range"`, `"sticky"`, `"cooperative-sticky"`).
    /// Written on v5+ (KIP-559).
    pub protocol_name: &'a str,
    /// Member assignments (`member_id` → assignment bytes). Empty for
    /// followers.
    pub assignments: &'a [(String, Vec<u8>)],
}

impl SyncGroupRequest<'_> {
    /// Java `SyncGroupRequest.areMandatoryProtocolTypeAndNamePresent`.
    ///
    /// ProtocolType and ProtocolName are mandatory since version 5. Below v5
    /// this is always `true`. On v5+, both must be present (`Some`). Empty
    /// string is present: Java checks `!= null`, not empty. This crate's
    /// request type stores `&str` (never JSON-null); pass `None` here to
    /// model a null STRING. Encode still writes the stored fields.
    #[must_use]
    pub const fn are_mandatory_protocol_type_and_name_present(
        version: i16,
        protocol_type: Option<&str>,
        protocol_name: Option<&str>,
    ) -> bool {
        if version >= 5 {
            protocol_type.is_some() && protocol_name.is_some()
        } else {
            true
        }
    }

    /// Java `SyncGroupRequest.getErrorResponse`.
    ///
    /// Assignment is empty. ProtocolType / ProtocolName stay the JSON default
    /// (null) on v5+. ThrottleTimeMs is written on v1+ from `throttle_time_ms`.
    /// Below v1 the field is omitted even when that value is non-zero. Decode
    /// fills `0`.
    pub fn error_response(
        buf: &mut BytesMut,
        version: i16,
        error_code: i16,
        throttle_time_ms: i32,
    ) -> crate::error::Result<()> {
        encode_sync_group_response_with_throttle(buf, version, error_code, &[], throttle_time_ms)
    }

    /// Java `SyncGroupRequest.groupAssignments`.
    ///
    /// Member id to assignment bytes. A later assignment for the same
    /// member overwrites (Java `HashMap.put`).
    #[must_use]
    pub fn group_assignments(assignments: &[(String, Vec<u8>)]) -> HashMap<String, Vec<u8>> {
        let mut map = HashMap::with_capacity(assignments.len());
        for (member_id, assignment) in assignments {
            let _prev = map.insert(member_id.clone(), assignment.clone());
        }
        map
    }

    /// Java `SyncGroupRequest.Builder.build`.
    ///
    /// A present `group.instance.id` below v3 is
    /// `UnsupportedVersionException` (Java `!= null`, so empty is still
    /// present). Encode still omits the field on those versions; this is
    /// the Builder check.
    pub fn build(version: i16, group_instance_id: Option<&str>) -> Result<()> {
        if group_instance_id.is_some() && version < 3 {
            return Err(Error::Unsupported(format!(
                "The broker sync group protocol version {version} does not support usage of config group.instance.id."
            )));
        }
        Ok(())
    }
}

/// Java `SyncGroupResponse` helpers.
pub struct SyncGroupResponse;

impl SyncGroupResponse {
    /// Java `SyncGroupResponse.shouldClientThrottle`.
    #[must_use]
    pub const fn should_client_throttle(version: i16) -> bool {
        version >= 2
    }

    /// Java `SyncGroupResponse.errorCounts`.
    ///
    /// Top-level `errorCode` only, including `NONE` (Java
    /// `Collections.singletonMap`). This is not Heartbeat / InitProducerId /
    /// EndTxn / AddOffsetsToTxn / JoinGroup `errorCounts`.
    #[must_use]
    pub fn error_counts(error_code: i16) -> HashMap<i16, i32> {
        HashMap::from([(error_code, 1)])
    }
}

/// Encode SyncGroup v0–v5.
///
/// Kafka 4.0 JSON: `validVersions: "0-5"`, `flexibleVersions: "4+"`. v0–v2 are
/// GroupId + GenerationId + MemberId + Assignments (v1 and v2 match v0). v3
/// GroupInstanceId. Below v3 GroupInstanceId is omitted even when the body has
/// an instance id; decode fills `None`. v4 flexible. v5 ProtocolType /
/// ProtocolName (KIP-559). Below v5 those fields are omitted even when the body
/// has values; decode fills `None`. GenerationId is JSON `0+` (INT32 after
/// GroupId; decode returns it last). This crate speaks 0–5.
pub fn encode_sync_group_request(
    buf: &mut BytesMut,
    version: i16,
    req: &SyncGroupRequest<'_>,
) -> crate::error::Result<()> {
    let flexible = sync_group_flexible(version)?;
    buf::put_string(buf, flexible, Some(req.group_id))?;
    buf.put_i32(req.generation_id);
    buf::put_string(buf, flexible, Some(req.member_id))?;
    if version >= 3 {
        buf::put_string(buf, flexible, req.group_instance_id)?;
    }
    if version >= 5 {
        buf::put_string(buf, true, Some(req.protocol_type))?;
        buf::put_string(buf, true, Some(req.protocol_name))?;
    }
    buf::put_array_len(buf, flexible, Some(req.assignments.len()))?;
    for (id, bytes) in req.assignments {
        buf::put_string(buf, flexible, Some(id))?;
        buf::put_bytes(buf, flexible, Some(bytes))?;
        if flexible {
            buf::put_empty_tagged_fields(buf);
        }
    }
    if flexible {
        buf::put_empty_tagged_fields(buf);
    }
    Ok(())
}

/// Decode SyncGroup: `(group_id, member_id, assignments, group_instance_id,
/// protocol_type, protocol_name, generation_id)`.
///
/// GenerationId is JSON `0+` (always on the wire; last). Below v3
/// GroupInstanceId is omitted; decode fills `None`. Below v5 ProtocolType
/// / ProtocolName are omitted; decode fills `None`.
#[expect(
    clippy::type_complexity,
    reason = "SyncGroup decode is group, member, assignments, instance, protocol type, protocol name, generation"
)]
pub fn decode_sync_group_request<B: Buf>(
    buf: &mut B,
    version: i16,
) -> Result<(
    String,
    String,
    Vec<(String, Vec<u8>)>,
    Option<String>,
    Option<String>,
    Option<String>,
    i32,
)> {
    let flexible = sync_group_flexible(version)?;
    let group_id = buf::get_string(buf, flexible)?.unwrap_or_default();
    let generation_id = buf::get_i32(buf)?;
    let member_id = buf::get_string(buf, flexible)?.unwrap_or_default();
    let inst = if version >= 3 {
        buf::get_string(buf, flexible)?
    } else {
        None
    };
    let (ptype, pname) = if version >= 5 {
        (buf::get_string(buf, true)?, buf::get_string(buf, true)?)
    } else {
        (None, None)
    };
    let n = buf::get_array_len(buf, flexible)?.unwrap_or(0);
    let mut assignments = Vec::with_capacity(n);
    for _ in 0..n {
        let id = buf::get_string(buf, flexible)?.unwrap_or_default();
        let bytes = buf::get_bytes(buf, flexible)?.unwrap_or_default();
        if flexible {
            buf::skip_tagged_fields(buf)?;
        }
        assignments.push((id, bytes));
    }
    if flexible {
        buf::skip_tagged_fields(buf)?;
    }
    Ok((
        group_id,
        member_id,
        assignments,
        inst,
        ptype,
        pname,
        generation_id,
    ))
}

/// Encode SyncGroup v0–v5. Throttle is `0` on v1+. ProtocolType /
/// ProtocolName are the JSON default (`null`) on v5+.
pub fn encode_sync_group_response(
    buf: &mut BytesMut,
    version: i16,
    error_code: i16,
    assignment: &[u8],
) -> crate::error::Result<()> {
    encode_sync_group_response_with_throttle(buf, version, error_code, assignment, 0)
}

/// Encode SyncGroup v0–v5 with ThrottleTimeMs.
///
/// Below v1 ThrottleTimeMs is omitted even when the body has a non-zero
/// value. Decode fills `0`. ProtocolType / ProtocolName stay the JSON
/// default (`null`) on v5+. v4+ is flexible.
pub fn encode_sync_group_response_with_throttle(
    buf: &mut BytesMut,
    version: i16,
    error_code: i16,
    assignment: &[u8],
    throttle_time_ms: i32,
) -> crate::error::Result<()> {
    write_sync_group_response(
        buf,
        version,
        error_code,
        assignment,
        None,
        None,
        throttle_time_ms,
    )
}

/// Encode SyncGroup v0–v5 with ProtocolType / ProtocolName.
///
/// Below v5 those fields are omitted even when the body has values.
/// Decode fills `None`. Throttle is `0` on v1+. v5 is flexible.
pub fn encode_sync_group_response_with_protocol(
    buf: &mut BytesMut,
    version: i16,
    error_code: i16,
    assignment: &[u8],
    protocol_type: Option<&str>,
    protocol_name: Option<&str>,
) -> crate::error::Result<()> {
    write_sync_group_response(
        buf,
        version,
        error_code,
        assignment,
        protocol_type,
        protocol_name,
        0,
    )
}

fn write_sync_group_response(
    buf: &mut BytesMut,
    version: i16,
    error_code: i16,
    assignment: &[u8],
    protocol_type: Option<&str>,
    protocol_name: Option<&str>,
    throttle_time_ms: i32,
) -> crate::error::Result<()> {
    let flexible = sync_group_flexible(version)?;
    if version >= 1 {
        buf.put_i32(throttle_time_ms);
    }
    buf.put_i16(error_code);
    if version >= 5 {
        buf::put_string(buf, true, protocol_type)?;
        buf::put_string(buf, true, protocol_name)?;
    }
    buf::put_bytes(buf, flexible, Some(assignment))?;
    if flexible {
        buf::put_empty_tagged_fields(buf);
    }
    Ok(())
}

/// Decode SyncGroup: `(error_code, assignment, protocol_type, protocol_name, throttle_time_ms)`.
///
/// Below v1 ThrottleTimeMs is omitted; decode fills `0`. Below v5
/// ProtocolType / ProtocolName are omitted; decode fills `None`.
#[expect(
    clippy::type_complexity,
    reason = "SyncGroup decode returns error, assignment, protocol type, protocol name, and throttle together"
)]
pub fn decode_sync_group_response<B: Buf>(
    buf: &mut B,
    version: i16,
) -> Result<(i16, Vec<u8>, Option<String>, Option<String>, i32)> {
    let flexible = sync_group_flexible(version)?;
    let throttle_time_ms = if version >= 1 { buf::get_i32(buf)? } else { 0 };
    let error = buf::get_i16(buf)?;
    let (ptype, pname) = if version >= 5 {
        (buf::get_string(buf, true)?, buf::get_string(buf, true)?)
    } else {
        (None, None)
    };
    let assignment = buf::get_bytes(buf, flexible)?.unwrap_or_default();
    if flexible {
        buf::skip_tagged_fields(buf)?;
    }
    Ok((error, assignment, ptype, pname, throttle_time_ms))
}

#[cfg(test)]
mod tests;
