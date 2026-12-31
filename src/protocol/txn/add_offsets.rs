//! AddOffsetsToTxn codec.

use crate::error::{Error, Result};
use crate::protocol::buf;
use bytes::{Buf, BufMut, BytesMut};
use std::collections::HashMap;

/// `true` when AddOffsetsToTxn `version` is flexible (v3+).
///
/// v0–v2 are classic. v3–v4 are compact strings plus tagged fields (Apache JSON
/// `flexibleVersions: "3+"`). v4 is TRANSACTION_ABORTABLE (KIP-890; same layout
/// as v3).
fn add_offsets_to_txn_flexible(version: i16) -> Result<bool> {
    match version {
        0..=2 => Ok(false),
        3..=4 => Ok(true),
        other => Err(Error::protocol(format!(
            "AddOffsetsToTxn version {other} is not implemented"
        ))),
    }
}

/// Java `AddOffsetsToTxnResponse` helpers.
pub struct AddOffsetsToTxnResponse;

impl AddOffsetsToTxnResponse {
    /// Java `AddOffsetsToTxnResponse.shouldClientThrottle`.
    #[must_use]
    pub const fn should_client_throttle(version: i16) -> bool {
        version >= 1
    }

    /// Java `AddOffsetsToTxnResponse.errorCounts`.
    ///
    /// Top-level `errorCode` only, including `NONE` (Java
    /// `Collections.singletonMap`). This is not EndTxn / Heartbeat /
    /// SyncGroup / JoinGroup / InitProducerId `errorCounts`.
    #[must_use]
    pub fn error_counts(error_code: i16) -> HashMap<i16, i32> {
        HashMap::from([(error_code, 1)])
    }
}

/// Java `AddOffsetsToTxnRequest` helpers.
pub struct AddOffsetsToTxnRequest;

impl AddOffsetsToTxnRequest {
    /// Java `AddOffsetsToTxnRequest.getErrorResponse`.
    ///
    /// ThrottleTimeMs is `throttle_time_ms` on every spoken version
    /// (JSON `0+`). ErrorCode is `error_code`. Convenience encode still
    /// writes throttle `0`. This crate speaks 0–4. This is not
    /// [`AddOffsetsToTxnResponse::error_counts`] / EndTxn /
    /// AddPartitionsToTxn getErrorResponse.
    pub fn error_response(
        buf: &mut BytesMut,
        version: i16,
        error_code: i16,
        throttle_time_ms: i32,
    ) -> Result<()> {
        encode_add_offsets_to_txn_response_with_throttle(buf, version, error_code, throttle_time_ms)
    }
}

/// Encode AddOffsetsToTxn v0–v2 (classic) or v3–v4 (flexible).
pub fn encode_add_offsets_to_txn_request(
    buf: &mut BytesMut,
    version: i16,
    transactional_id: &str,
    producer_id: i64,
    producer_epoch: i16,
    group_id: &str,
) -> crate::error::Result<()> {
    let flexible = add_offsets_to_txn_flexible(version)?;
    buf::put_string(buf, flexible, Some(transactional_id))?;
    buf.put_i64(producer_id);
    buf.put_i16(producer_epoch);
    buf::put_string(buf, flexible, Some(group_id))?;
    if flexible {
        buf::put_empty_tagged_fields(buf);
    }
    Ok(())
}

/// Decode AddOffsetsToTxn: `(transactional_id, group_id, producer_id, producer_epoch)`.
pub fn decode_add_offsets_to_txn_request<B: Buf>(
    buf: &mut B,
    version: i16,
) -> Result<(String, String, i64, i16)> {
    let flexible = add_offsets_to_txn_flexible(version)?;
    let tid = buf::get_string(buf, flexible)?.unwrap_or_default();
    let producer_id = buf::get_i64(buf)?;
    let producer_epoch = buf::get_i16(buf)?;
    let gid = buf::get_string(buf, flexible)?.unwrap_or_default();
    if flexible {
        buf::skip_tagged_fields(buf)?;
    }
    Ok((tid, gid, producer_id, producer_epoch))
}

/// Encode AddOffsetsToTxn: throttle `0` plus error code.
///
/// ThrottleTimeMs is the JSON default (`0`) on every spoken version
/// (JSON `0+`).
pub fn encode_add_offsets_to_txn_response(
    buf: &mut BytesMut,
    version: i16,
    error: i16,
) -> Result<()> {
    encode_add_offsets_to_txn_response_with_throttle(buf, version, error, 0)
}

/// Encode AddOffsetsToTxn v0–v4 with ThrottleTimeMs.
///
/// ThrottleTimeMs is JSON `0+`: written on every spoken version. v0–v2 are
/// classic. v3–v4 are flexible. v4 is the same layout (KIP-890
/// TRANSACTION_ABORTABLE). This crate speaks 0–4.
pub fn encode_add_offsets_to_txn_response_with_throttle(
    buf: &mut BytesMut,
    version: i16,
    error: i16,
    throttle_time_ms: i32,
) -> Result<()> {
    let flexible = add_offsets_to_txn_flexible(version)?;
    buf.put_i32(throttle_time_ms);
    buf.put_i16(error);
    if flexible {
        buf::put_empty_tagged_fields(buf);
    }
    Ok(())
}

/// Decode AddOffsetsToTxn: `(error_code, throttle_time_ms)`.
///
/// ThrottleTimeMs is JSON `0+` (always on the wire).
pub fn decode_add_offsets_to_txn_response<B: Buf>(buf: &mut B, version: i16) -> Result<(i16, i32)> {
    let flexible = add_offsets_to_txn_flexible(version)?;
    let throttle_time_ms = buf::get_i32(buf)?;
    let err = buf::get_i16(buf)?;
    if flexible {
        buf::skip_tagged_fields(buf)?;
    }
    Ok((err, throttle_time_ms))
}

#[cfg(test)]
mod tests;
