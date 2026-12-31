//! Heartbeat codec.

use crate::error::{Error, Result};
use crate::protocol::buf;
use bytes::{Buf, BufMut, BytesMut};
use std::collections::HashMap;

/// `true` when Heartbeat `version` is flexible (v4+).
///
/// v0–v3 are classic. v4 is compact strings plus tagged fields (Apache JSON
/// `flexibleVersions: "4+"`). v1+ ThrottleTimeMs. v3 GroupInstanceId. This
/// crate speaks 0–4.
fn heartbeat_flexible(version: i16) -> Result<bool> {
    match version {
        0..=3 => Ok(false),
        4 => Ok(true),
        other => Err(Error::protocol(format!(
            "Heartbeat version {other} is not implemented"
        ))),
    }
}

/// Java `HeartbeatResponse` helpers.
pub struct HeartbeatResponse;

impl HeartbeatResponse {
    /// Java `HeartbeatResponse.shouldClientThrottle`.
    #[must_use]
    pub const fn should_client_throttle(version: i16) -> bool {
        version >= 2
    }

    /// Java `HeartbeatResponse.errorCounts`.
    ///
    /// Top-level `errorCode` only, including `NONE` (Java
    /// `Collections.singletonMap`). This is not InitProducerId / EndTxn /
    /// AddOffsetsToTxn / JoinGroup / SyncGroup `errorCounts`.
    #[must_use]
    pub fn error_counts(error_code: i16) -> HashMap<i16, i32> {
        HashMap::from([(error_code, 1)])
    }
}

/// Java `HeartbeatRequest` helpers.
pub struct HeartbeatRequest;

impl HeartbeatRequest {
    /// Java `HeartbeatRequest.Builder.build`.
    ///
    /// A present `group.instance.id` below v3 is
    /// `UnsupportedVersionException` (Java `!= null`, so empty is still
    /// present). Encode still omits the field on those versions; this is
    /// the Builder check.
    pub fn build(version: i16, group_instance_id: Option<&str>) -> Result<()> {
        if group_instance_id.is_some() && version < 3 {
            return Err(Error::Unsupported(format!(
                "The broker heartbeat protocol version {version} does not support usage of config group.instance.id."
            )));
        }
        Ok(())
    }

    /// Java `HeartbeatRequest.getErrorResponse`.
    ///
    /// ThrottleTimeMs is written on v1+ from `throttle_time_ms`. Below v1
    /// the field is omitted even when that value is non-zero. Decode fills
    /// `0`.
    pub fn error_response(
        buf: &mut BytesMut,
        version: i16,
        error_code: i16,
        throttle_time_ms: i32,
    ) -> crate::error::Result<()> {
        encode_heartbeat_response_with_throttle(buf, version, error_code, throttle_time_ms)
    }
}

/// Encode Heartbeat v0–v4.
///
/// Kafka 4.0 JSON: `validVersions: "0-4"`, `flexibleVersions: "4+"`. v0–v2 are
/// GroupId + GenerationId + MemberId (v1 and v2 match v0). v3 GroupInstanceId.
/// v4 flexible. This crate speaks 0–4. Below v3 GroupInstanceId is omitted even
/// when the body has an instance id. Decode fills `None`.
pub fn encode_heartbeat_request(
    buf: &mut BytesMut,
    version: i16,
    group_id: &str,
    generation_id: i32,
    member_id: &str,
    group_instance_id: Option<&str>,
) -> crate::error::Result<()> {
    let flexible = heartbeat_flexible(version)?;
    buf::put_string(buf, flexible, Some(group_id))?;
    buf.put_i32(generation_id);
    buf::put_string(buf, flexible, Some(member_id))?;
    if version >= 3 {
        buf::put_string(buf, flexible, group_instance_id)?;
    }
    if flexible {
        buf::put_empty_tagged_fields(buf);
    }
    Ok(())
}

/// Decode Heartbeat: `(group_id, generation_id, member_id, group_instance_id)`.
///
/// Below v3 GroupInstanceId is omitted; decode fills `None`.
pub fn decode_heartbeat_request<B: Buf>(
    buf: &mut B,
    version: i16,
) -> Result<(String, i32, String, Option<String>)> {
    let flexible = heartbeat_flexible(version)?;
    let g = buf::get_string(buf, flexible)?.unwrap_or_default();
    let gen = buf::get_i32(buf)?;
    let m = buf::get_string(buf, flexible)?.unwrap_or_default();
    let inst = if version >= 3 {
        buf::get_string(buf, flexible)?
    } else {
        None
    };
    if flexible {
        buf::skip_tagged_fields(buf)?;
    }
    Ok((g, gen, m, inst))
}

/// Encode Heartbeat v0–v4. Throttle is `0` on v1+.
pub fn encode_heartbeat_response(
    buf: &mut BytesMut,
    version: i16,
    error_code: i16,
) -> crate::error::Result<()> {
    encode_heartbeat_response_with_throttle(buf, version, error_code, 0)
}

/// Encode Heartbeat v0–v4 with ThrottleTimeMs.
///
/// Below v1 ThrottleTimeMs is omitted even when the body has a non-zero
/// value. Decode fills `0`. v4 is flexible.
pub fn encode_heartbeat_response_with_throttle(
    buf: &mut BytesMut,
    version: i16,
    error_code: i16,
    throttle_time_ms: i32,
) -> crate::error::Result<()> {
    let flexible = heartbeat_flexible(version)?;
    if version >= 1 {
        buf.put_i32(throttle_time_ms);
    }
    buf.put_i16(error_code);
    if flexible {
        buf::put_empty_tagged_fields(buf);
    }
    Ok(())
}

/// Decode Heartbeat: `(error_code, throttle_time_ms)`.
///
/// Below v1 ThrottleTimeMs is omitted; decode fills `0`.
pub fn decode_heartbeat_response<B: Buf>(buf: &mut B, version: i16) -> Result<(i16, i32)> {
    let flexible = heartbeat_flexible(version)?;
    let throttle_time_ms = if version >= 1 { buf::get_i32(buf)? } else { 0 };
    let err = buf::get_i16(buf)?;
    if flexible {
        buf::skip_tagged_fields(buf)?;
    }
    Ok((err, throttle_time_ms))
}

#[cfg(test)]
mod tests;
