//! EndTxn codec.

use crate::error::{Error, Result};
use crate::protocol::buf;
use crate::protocol::records::RecordBatch;
use bytes::{Buf, BufMut, BytesMut};
use std::collections::HashMap;
use std::fmt;

/// Java `EndTxnRequest` version helpers (KIP-890 transaction V2).
pub struct EndTxnRequest;

impl EndTxnRequest {
    /// Java `EndTxnRequest.LAST_STABLE_VERSION_BEFORE_TRANSACTION_V2`.
    pub const LAST_STABLE_VERSION_BEFORE_TRANSACTION_V2: i16 = 4;

    /// Java `EndTxnRequest.getErrorResponse`.
    ///
    /// Producer id / epoch stay the JSON defaults ([`RecordBatch::NO_PRODUCER_ID`]
    /// / [`RecordBatch::NO_PRODUCER_EPOCH`]) on v5+. ThrottleTimeMs is written on
    /// every spoken version from `throttle_time_ms` (JSON `0+`; Java always calls
    /// `setThrottleTimeMs`). Convenience encode still writes `0`. This crate speaks
    /// 0–5.
    pub fn error_response(
        buf: &mut BytesMut,
        version: i16,
        error_code: i16,
        throttle_time_ms: i32,
    ) -> Result<()> {
        encode_end_txn_response_with_throttle(
            buf,
            version,
            error_code,
            RecordBatch::NO_PRODUCER_ID,
            RecordBatch::NO_PRODUCER_EPOCH,
            throttle_time_ms,
        )
    }

    /// Java `EndTxnRequest.Builder.build`.
    ///
    /// `!isTransactionV2Enabled` caps the returned version at
    /// [`Self::LAST_STABLE_VERSION_BEFORE_TRANSACTION_V2`]. This crate
    /// speaks 0–5. This is not [`Self::error_response`] / TxnOffsetCommit
    /// `Builder.build` / [`TransactionResult`].
    #[must_use]
    pub fn build(version: i16, is_transaction_v2_enabled: bool) -> i16 {
        if is_transaction_v2_enabled {
            version
        } else {
            version.min(Self::LAST_STABLE_VERSION_BEFORE_TRANSACTION_V2)
        }
    }
}

/// Java `EndTxnResponse` helpers.
pub struct EndTxnResponse;

impl EndTxnResponse {
    /// Java `EndTxnResponse.shouldClientThrottle`.
    #[must_use]
    pub const fn should_client_throttle(version: i16) -> bool {
        version >= 1
    }

    /// Java `EndTxnResponse.errorCounts`.
    ///
    /// Top-level `errorCode` only, including `NONE` (Java
    /// `Collections.singletonMap`). This is not Heartbeat / SyncGroup /
    /// JoinGroup / InitProducerId / AddOffsetsToTxn `errorCounts`.
    #[must_use]
    pub fn error_counts(error_code: i16) -> HashMap<i16, i32> {
        HashMap::from([(error_code, 1)])
    }
}

/// Java `TransactionResult` (EndTxn committed flag / WriteTxnMarkers
/// `transactionResult`).
///
/// [`std::fmt::Display`] is Java `TransactionResult.toString` (`ABORT` / `COMMIT`).
/// [`Self::id`] is the public Java `id` field. [`Self::from_id`] is Java
/// `TransactionResult.forId`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum TransactionResult {
    /// Java `ABORT` (`id` false).
    Abort,
    /// Java `COMMIT` (`id` true).
    Commit,
}

impl TransactionResult {
    /// Java `TransactionResult.id`.
    #[must_use]
    pub const fn id(self) -> bool {
        matches!(self, Self::Commit)
    }

    /// Java `TransactionResult.forId`.
    #[must_use]
    pub const fn from_id(id: bool) -> Self {
        if id {
            Self::Commit
        } else {
            Self::Abort
        }
    }

    /// Java `TransactionResult.toString` (`ABORT` / `COMMIT`).
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Abort => "ABORT",
            Self::Commit => "COMMIT",
        }
    }
}

impl fmt::Display for TransactionResult {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// `true` when EndTxn `version` is flexible (v3+).
///
/// v0–v2 are classic. v3–v5 are compact strings plus tagged fields (Apache JSON
/// `flexibleVersions: "3+"`). v4 is TRANSACTION_ABORTABLE (KIP-890; same
/// request layout as v3). v5 adds ProducerId / ProducerEpoch on the response
/// (KIP-890 Part 2 epoch bump).
fn end_txn_flexible(version: i16) -> Result<bool> {
    match version {
        0..=2 => Ok(false),
        3..=5 => Ok(true),
        other => Err(Error::protocol(format!(
            "EndTxn version {other} is not implemented"
        ))),
    }
}

/// Encode EndTxn v0–v2 (classic) or v3–v5 (flexible).
pub fn encode_end_txn_request(
    buf: &mut BytesMut,
    version: i16,
    transactional_id: &str,
    producer_id: i64,
    producer_epoch: i16,
    committed: bool,
) -> crate::error::Result<()> {
    let flexible = end_txn_flexible(version)?;
    // Upper bound, so a cold buffer grows once.
    buf.reserve(transactional_id.len() + 17);
    buf::put_string(buf, flexible, Some(transactional_id))?;
    buf.put_i64(producer_id);
    buf.put_i16(producer_epoch);
    buf.put_u8(u8::from(committed));
    if flexible {
        buf::put_empty_tagged_fields(buf);
    }
    Ok(())
}

/// Decode EndTxn: `(transactional_id, producer_id, producer_epoch, committed)`.
pub fn decode_end_txn_request<B: Buf>(
    buf: &mut B,
    version: i16,
) -> Result<(String, i64, i16, bool)> {
    let flexible = end_txn_flexible(version)?;
    let tid = buf::get_string(buf, flexible)?.unwrap_or_default();
    let pid = buf::get_i64(buf)?;
    let epoch = buf::get_i16(buf)?;
    let committed = buf::get_bool(buf)?;
    if flexible {
        buf::skip_tagged_fields(buf)?;
    }
    Ok((tid, pid, epoch, committed))
}

/// Encode EndTxn: throttle `0`, error code, and v5+ producer id / epoch.
///
/// ThrottleTimeMs is the JSON default (`0`) on every spoken version
/// (JSON `0+`). Java `EndTxnResponseData` defaults ProducerId /
/// ProducerEpoch to [`RecordBatch::NO_PRODUCER_ID`] /
/// [`RecordBatch::NO_PRODUCER_EPOCH`].
pub fn encode_end_txn_response(
    buf: &mut BytesMut,
    version: i16,
    error: i16,
    producer_id: i64,
    producer_epoch: i16,
) -> Result<()> {
    encode_end_txn_response_with_throttle(buf, version, error, producer_id, producer_epoch, 0)
}

/// Encode EndTxn v0–v5 with ThrottleTimeMs.
///
/// ThrottleTimeMs is JSON `0+`: written on every spoken version. v0–v2 are
/// classic. v3–v5 are flexible. v4 is the same layout (KIP-890
/// TRANSACTION_ABORTABLE). v5 adds ProducerId / ProducerEpoch (KIP-890 Part 2).
/// This crate speaks 0–5.
pub fn encode_end_txn_response_with_throttle(
    buf: &mut BytesMut,
    version: i16,
    error: i16,
    producer_id: i64,
    producer_epoch: i16,
    throttle_time_ms: i32,
) -> Result<()> {
    let flexible = end_txn_flexible(version)?;
    buf.put_i32(throttle_time_ms);
    buf.put_i16(error);
    if version > EndTxnRequest::LAST_STABLE_VERSION_BEFORE_TRANSACTION_V2 {
        buf.put_i64(producer_id);
        buf.put_i16(producer_epoch);
    }
    if flexible {
        buf::put_empty_tagged_fields(buf);
    }
    Ok(())
}

/// Decode EndTxn: `(error, producer_id, producer_epoch, throttle_time_ms)`.
///
/// Below v5, producer id and epoch are [`RecordBatch::NO_PRODUCER_ID`] /
/// [`RecordBatch::NO_PRODUCER_EPOCH`] (JSON default `-1`). ThrottleTimeMs is
/// JSON `0+` (always on the wire).
pub fn decode_end_txn_response<B: Buf>(buf: &mut B, version: i16) -> Result<(i16, i64, i16, i32)> {
    let flexible = end_txn_flexible(version)?;
    let throttle_time_ms = buf::get_i32(buf)?;
    let err = buf::get_i16(buf)?;
    let (producer_id, producer_epoch) =
        if version > EndTxnRequest::LAST_STABLE_VERSION_BEFORE_TRANSACTION_V2 {
            (buf::get_i64(buf)?, buf::get_i16(buf)?)
        } else {
            (RecordBatch::NO_PRODUCER_ID, RecordBatch::NO_PRODUCER_EPOCH)
        };
    if flexible {
        buf::skip_tagged_fields(buf)?;
    }
    Ok((err, producer_id, producer_epoch, throttle_time_ms))
}

#[cfg(test)]
mod tests;
