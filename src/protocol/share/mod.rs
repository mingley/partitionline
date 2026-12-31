//! Share groups (KIP-932): ShareGroupHeartbeat (76), ShareFetch (78), and
//! ShareAcknowledge (79). Heartbeat speaks v0–v1. Fetch and Acknowledge
//! speak v0–v2, retaining historical v0 helpers. Apache Kafka 4.3.1 adds
//! ShareAcquireMode to Fetch and IsRenewAck / acknowledgement type 4 to
//! both requests (KIP-1206 / KIP-1222). Acknowledge v2 also returns
//! AcquisitionLockTimeoutMs; Fetch v2 retains the v1 response fields.

mod acknowledge;
mod fetch;
mod heartbeat;
#[cfg(test)]
mod tests;

use crate::error::{Error, Result};
use crate::protocol::buf;
use bytes::{Buf, BufMut, BytesMut};

pub(crate) use acknowledge::encode_one_share_acknowledge;
pub use acknowledge::{
    check_share_acknowledge_version, decode_share_acknowledge_request,
    decode_share_acknowledge_request_with_renew, decode_share_acknowledge_response,
    decode_share_acknowledge_topics_response,
    decode_share_acknowledge_topics_response_with_lock_timeout, encode_share_acknowledge_request,
    encode_share_acknowledge_response, encode_share_acknowledge_topics,
    encode_share_acknowledge_topics_response,
    encode_share_acknowledge_topics_response_with_endpoints,
    encode_share_acknowledge_topics_response_with_error_message,
    encode_share_acknowledge_topics_response_with_lock_timeout,
    encode_share_acknowledge_topics_response_with_throttle,
    encode_share_acknowledge_topics_with_renew, ShareAckTopic, ShareAcknowledgeRequest,
    ShareAcknowledgeResponse, ShareAcknowledgeResponsePartition, ShareAcknowledgeResponseTopic,
};
pub(crate) use fetch::decode_share_fetch_response_reusing;
pub use fetch::{
    check_share_fetch_version, decode_share_fetch_request, decode_share_fetch_request_with_options,
    decode_share_fetch_response, decode_share_fetch_response_with_limit, encode_share_fetch_error,
    encode_share_fetch_error_with_throttle, encode_share_fetch_request,
    encode_share_fetch_request_with_batch_size, encode_share_fetch_request_with_forgotten,
    encode_share_fetch_request_with_options, encode_share_fetch_response,
    encode_share_fetch_response_with_acquisition_lock_timeout,
    encode_share_fetch_response_with_endpoints, encode_share_fetch_response_with_error_code,
    encode_share_fetch_response_with_error_message, encode_share_fetch_response_with_throttle,
    AcquiredRange, ShareFetchPartition, ShareFetchRequest, ShareFetchRequestOptions,
    ShareFetchResponse, ShareFetchTopic, ShareFetchedPartition, ShareFetchedTopic,
    ShareForgottenTopic,
};
pub use heartbeat::{
    decode_share_group_heartbeat_request, decode_share_group_heartbeat_response,
    encode_share_group_heartbeat_request, encode_share_group_heartbeat_response,
    ShareGroupHeartbeatRequest, ShareGroupHeartbeatResponse,
};

/// Gap in an acknowledgement batch.
pub const ACK_GAP: i8 = 0;

/// Accept an acquired record.
pub const ACK_ACCEPT: i8 = 1;

/// Release an acquired record back to available.
pub const ACK_RELEASE: i8 = 2;

/// Reject an acquired record.
pub const ACK_REJECT: i8 = 3;

/// Renew an acquired record's lock (ShareFetch / ShareAcknowledge v2+).
pub const ACK_RENEW: i8 = 4;

/// Newest ShareFetch version in the pinned Apache Kafka 4.3.1 schemas.
pub const SHARE_FETCH_UPSTREAM_MAX_VERSION: i16 = 2;

/// Newest ShareAcknowledge version in the pinned Apache Kafka 4.3.1 schemas.
pub const SHARE_ACKNOWLEDGE_UPSTREAM_MAX_VERSION: i16 = 2;

/// Newest ShareFetch wire version implemented by this crate.
pub const SHARE_FETCH_CRATE_MAX_VERSION: i16 = 2;

/// Newest ShareAcknowledge wire version implemented by this crate.
pub const SHARE_ACKNOWLEDGE_CRATE_MAX_VERSION: i16 = 2;

/// ShareFetch wire versions, including historical Kafka 4.0 v0.
pub const SHARE_FETCH_SUPPORTED_VERSIONS: [i16; 3] = [0, 1, 2];

/// ShareAcknowledge wire versions, including historical Kafka 4.0 v0.
pub const SHARE_ACKNOWLEDGE_SUPPORTED_VERSIONS: [i16; 3] = [0, 1, 2];

fn check_renew_version(version: i16, is_renew_ack: bool) -> Result<()> {
    if is_renew_ack && version < 2 {
        return Err(Error::Unsupported(
            "Renew acknowledgements require share protocol v2".into(),
        ));
    }
    Ok(())
}

/// Topic UUID plus partition indexes in a share-group assignment.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ShareTopicPartitions {
    /// Topic id (UUID).
    pub topic_id: [u8; 16],
    /// Assigned partition indexes.
    pub partitions: Vec<i32>,
}

/// One contiguous offset range in ShareAcknowledge / ShareFetch acks.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AcknowledgementBatch {
    /// First offset in the range.
    pub first_offset: i64,
    /// Last offset in the range (inclusive).
    pub last_offset: i64,
    /// Per-offset ack type ([`ACK_ACCEPT`], [`ACK_RELEASE`], [`ACK_REJECT`], [`ACK_GAP`]).
    pub types: Vec<i8>,
}

fn encode_one_ack_batch(buf: &mut BytesMut, batch: &AcknowledgementBatch) -> Result<()> {
    buf.put_i64(batch.first_offset);
    buf.put_i64(batch.last_offset);
    buf::put_array_len(buf, true, Some(batch.types.len()))?;
    for kind in &batch.types {
        buf.put_i8(*kind);
    }
    buf::put_empty_tagged_fields(buf);
    Ok(())
}

fn encode_ack_batches(
    buf: &mut BytesMut,
    batches: &[AcknowledgementBatch],
) -> crate::error::Result<()> {
    buf::put_array_len(buf, true, Some(batches.len()))?;
    for batch in batches {
        encode_one_ack_batch(buf, batch)?;
    }
    Ok(())
}

fn decode_ack_batches<B: Buf>(buf: &mut B) -> Result<Vec<AcknowledgementBatch>> {
    let n = buf::get_array_len(buf, true)?.unwrap_or(0);
    let mut out = Vec::with_capacity(n);
    for _ in 0..n {
        let first_offset = buf::get_i64(buf)?;
        let last_offset = buf::get_i64(buf)?;
        let tn = buf::get_array_len(buf, true)?.unwrap_or(0);
        let mut types = Vec::with_capacity(tn);
        for _ in 0..tn {
            types.push(buf::get_i8(buf)?);
        }
        buf::skip_tagged_fields(buf)?;
        out.push(AcknowledgementBatch {
            first_offset,
            last_offset,
            types,
        });
    }
    Ok(out)
}

fn add_share_len(total: usize, next: usize) -> Result<usize> {
    total
        .checked_add(next)
        .ok_or_else(|| Error::protocol("share fetch request size overflow"))
}

fn share_array_len(len: usize) -> Result<usize> {
    let value = buf::u32_from_usize(len)?
        .checked_add(1)
        .ok_or_else(|| Error::protocol("compact array overflow"))?;
    Ok(buf::unsigned_varint_size(value))
}

fn share_string_len(value: &str) -> Result<usize> {
    share_nullable_string_len(Some(value))
}

fn share_nullable_string_len(value: Option<&str>) -> Result<usize> {
    let Some(value) = value else {
        return Ok(buf::unsigned_varint_size(0));
    };
    let encoded = buf::u32_from_usize(value.len())?
        .checked_add(1)
        .ok_or_else(|| Error::protocol("compact string overflow"))?;
    Ok(buf::unsigned_varint_size(encoded).saturating_add(value.len()))
}

fn encode_leader(buf: &mut BytesMut, leader_id: i32, leader_epoch: i32) {
    buf.put_i32(leader_id);
    buf.put_i32(leader_epoch);
    buf::put_empty_tagged_fields(buf);
}

fn decode_leader<B: Buf>(buf: &mut B) -> Result<(i32, i32)> {
    let id = buf::get_i32(buf)?;
    let epoch = buf::get_i32(buf)?;
    buf::skip_tagged_fields(buf)?;
    Ok((id, epoch))
}

fn reserve_share_body(buf: &mut BytesMut, planned: usize) {
    let needed = buf.len().saturating_add(planned);
    if buf.capacity() < needed {
        buf.reserve(needed - buf.len());
    }
}
