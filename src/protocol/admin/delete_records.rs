//! DeleteRecords codec.

use std::collections::HashMap;

use bytes::{Buf, BufMut, BytesMut};

use super::response_vec;
use crate::error::{Error, Result};
use crate::protocol::buf;

/// `true` when DeleteRecords `version` is flexible.
///
/// v0–v1 are classic. ThrottleTimeMs is JSON `0+` (on the wire for every
/// spoken version). [`DeleteRecordsResponse::should_client_throttle`] is
/// v1+ (KIP-219). v2 is the first flexible version. Kafka 4.0
/// `validVersions` is `0-2`. This crate speaks 0–2. v3+ is not spoken.
fn delete_records_flexible(version: i16) -> Result<bool> {
    match version {
        0 | 1 => Ok(false),
        2 => Ok(true),
        other => Err(Error::protocol(format!(
            "DeleteRecords version {other} is not implemented"
        ))),
    }
}

/// Java `DeleteRecordsRequest` offset sentinels.
pub struct DeleteRecordsRequest;

impl DeleteRecordsRequest {
    /// Java `DeleteRecordsRequest.HIGH_WATERMARK`.
    pub const HIGH_WATERMARK: i64 = -1;

    /// Java `DeleteRecordsRequest.getErrorResponse`.
    ///
    /// Each topic name and partition index is written from the caller.
    /// Each partition low watermark is
    /// [`DeletedRecordsPartition::INVALID_LOW_WATERMARK`]. Request offsets
    /// are not written. ThrottleTimeMs is written on every spoken version
    /// from `throttle_time_ms` (Java always calls `setThrottleTimeMs`).
    pub fn error_response(
        buf: &mut BytesMut,
        version: i16,
        topics: &[DeleteRecordsTopic],
        error_code: i16,
        throttle_time_ms: i32,
    ) -> crate::error::Result<()> {
        encode_delete_records_error_response(buf, version, topics, error_code, throttle_time_ms)
    }
}

/// Java `DeleteRecordsResponse` helpers.
pub struct DeleteRecordsResponse;

impl DeleteRecordsResponse {
    /// Java `DeleteRecordsResponse.shouldClientThrottle`.
    #[must_use]
    pub const fn should_client_throttle(version: i16) -> bool {
        version >= 1
    }

    /// Java `DeleteRecordsResponse.errorCounts`.
    ///
    /// Counts partition-level error codes (including `NONE`).
    #[must_use]
    pub fn error_counts(topics: &[DeletedRecordsTopic]) -> HashMap<i16, i32> {
        let mut counts = HashMap::new();
        for topic in topics {
            for partition in &topic.partitions {
                let count = counts.entry(partition.error_code).or_insert(0);
                *count += 1;
            }
        }
        counts
    }
}

/// One partition in a DeleteRecords request (v0–2).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DeleteRecordsPartition {
    /// Partition index.
    pub partition: i32,
    /// Delete records with offset strictly below this value.
    pub offset: i64,
}

/// Topic + partitions for DeleteRecords (v0–2).
///
/// [`Self::error_result`] is Java `DeleteRecordsRequest.getErrorResponse` one
/// topic.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DeleteRecordsTopic {
    /// Topic name.
    pub topic: String,
    /// Partitions and before-offsets.
    pub partitions: Vec<DeleteRecordsPartition>,
}

impl DeleteRecordsTopic {
    /// Java `DeleteRecordsRequest.getErrorResponse` one topic.
    ///
    /// Each partition is [`DeletedRecordsPartition::error`]. ThrottleTimeMs
    /// is a top-level field ([`DeleteRecordsRequest::error_response`]).
    #[must_use]
    pub fn error_result(&self, error_code: i16) -> DeletedRecordsTopic {
        DeletedRecordsTopic {
            topic: self.topic.clone(),
            partitions: self
                .partitions
                .iter()
                .map(|p| DeletedRecordsPartition::error(p.partition, error_code))
                .collect(),
        }
    }
}

/// One partition in a DeleteRecords response (v0–2).
///
/// [`Self::INVALID_LOW_WATERMARK`] is Java
/// `DeleteRecordsResponse.INVALID_LOW_WATERMARK`.
/// [`Self::error`] is Java `DeleteRecordsRequest.getErrorResponse` partition
/// body (`INVALID_LOW_WATERMARK`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DeletedRecordsPartition {
    /// Partition index.
    pub partition: i32,
    /// New log start offset after the delete.
    pub low_watermark: i64,
    /// Kafka error code (`0` is success).
    pub error_code: i16,
}

impl DeletedRecordsPartition {
    /// Java `DeleteRecordsResponse.INVALID_LOW_WATERMARK`.
    pub const INVALID_LOW_WATERMARK: i64 = -1;

    /// Java `DeleteRecordsRequest.getErrorResponse` partition body.
    ///
    /// Fills [`Self::INVALID_LOW_WATERMARK`].
    #[must_use]
    pub fn error(partition: i32, error_code: i16) -> Self {
        Self {
            partition,
            low_watermark: Self::INVALID_LOW_WATERMARK,
            error_code,
        }
    }
}

/// Topic + partition results from DeleteRecords (v0–2).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DeletedRecordsTopic {
    /// Topic name.
    pub topic: String,
    /// Per-partition low watermarks and errors.
    pub partitions: Vec<DeletedRecordsPartition>,
}

/// Encode a DeleteRecords request (v0–2; classic through v1; flexible from v2).
pub fn encode_delete_records_request(
    buf: &mut BytesMut,
    version: i16,
    topic: &str,
    partition: i32,
    offset: i64,
    timeout_ms: i32,
) -> crate::error::Result<()> {
    let flexible = delete_records_flexible(version)?;
    buf::put_array_len(buf, flexible, Some(1))?;
    buf::put_string(buf, flexible, Some(topic))?;
    buf::put_array_len(buf, flexible, Some(1))?;
    buf.put_i32(partition);
    buf.put_i64(offset);
    if flexible {
        buf::put_empty_tagged_fields(buf);
        buf::put_empty_tagged_fields(buf);
    }
    buf.put_i32(timeout_ms);
    if flexible {
        buf::put_empty_tagged_fields(buf);
    }
    Ok(())
}

/// Encode DeleteRecords v0–2 with a Topics array of N (Java `deleteRecords(Map)`).
pub fn encode_delete_records_topics_request(
    buf: &mut BytesMut,
    version: i16,
    topics: &[DeleteRecordsTopic],
    timeout_ms: i32,
) -> crate::error::Result<()> {
    let flexible = delete_records_flexible(version)?;
    buf::put_array_len(buf, flexible, Some(topics.len()))?;
    for topic in topics {
        buf::put_string(buf, flexible, Some(&topic.topic))?;
        let partitions = &topic.partitions;
        buf::put_array_len(buf, flexible, Some(partitions.len()))?;
        for p in partitions {
            buf.put_i32(p.partition);
            buf.put_i64(p.offset);
            if flexible {
                buf::put_empty_tagged_fields(buf);
            }
        }
        if flexible {
            buf::put_empty_tagged_fields(buf);
        }
    }
    buf.put_i32(timeout_ms);
    if flexible {
        buf::put_empty_tagged_fields(buf);
    }
    Ok(())
}

/// Decode a DeleteRecords request (first topic/partition).
pub fn decode_delete_records_request<B: Buf>(
    buf: &mut B,
    version: i16,
) -> Result<(String, i32, i64, i32)> {
    let (topics, timeout_ms) = decode_delete_records_topics_request(buf, version)?;
    let mut topic = String::new();
    let mut partition = 0i32;
    let mut offset = 0i64;
    if let Some(t) = topics.into_iter().next() {
        topic = t.topic;
        if let Some(p) = t.partitions.into_iter().next() {
            partition = p.partition;
            offset = p.offset;
        }
    }
    Ok((topic, partition, offset, timeout_ms))
}

/// Decode DeleteRecords v0–2: every topic/partition plus TimeoutMs.
pub fn decode_delete_records_topics_request<B: Buf>(
    buf: &mut B,
    version: i16,
) -> Result<(Vec<DeleteRecordsTopic>, i32)> {
    let flexible = delete_records_flexible(version)?;
    let tn = buf::get_array_len(buf, flexible)?.unwrap_or(0);
    let mut topics = Vec::with_capacity(tn);
    for _ in 0..tn {
        let topic = buf::get_string(buf, flexible)?.unwrap_or_default();
        let pn = buf::get_array_len(buf, flexible)?.unwrap_or(0);
        let mut partitions = Vec::with_capacity(pn);
        for _ in 0..pn {
            let partition = buf::get_i32(buf)?;
            let offset = buf::get_i64(buf)?;
            if flexible {
                buf::skip_tagged_fields(buf)?;
            }
            partitions.push(DeleteRecordsPartition { partition, offset });
        }
        if flexible {
            buf::skip_tagged_fields(buf)?;
        }
        topics.push(DeleteRecordsTopic { topic, partitions });
    }
    let timeout_ms = buf::get_i32(buf)?;
    if flexible {
        buf::skip_tagged_fields(buf)?;
    }
    Ok((topics, timeout_ms))
}

/// Encode a DeleteRecords response (one topic/partition).
///
/// ThrottleTimeMs is the JSON default (`0`) on every spoken version
/// (JSON `0+`). v2 adds compact arrays/strings plus tagged fields.
pub fn encode_delete_records_response(
    buf: &mut BytesMut,
    version: i16,
    topic: &str,
    partition: i32,
    low_watermark: i64,
    error_code: i16,
) -> crate::error::Result<()> {
    let flexible = delete_records_flexible(version)?;
    buf.put_i32(0);
    buf::put_array_len(buf, flexible, Some(1))?;
    buf::put_string(buf, flexible, Some(topic))?;
    buf::put_array_len(buf, flexible, Some(1))?;
    buf.put_i32(partition);
    buf.put_i64(low_watermark);
    buf.put_i16(error_code);
    if flexible {
        buf::put_empty_tagged_fields(buf);
        buf::put_empty_tagged_fields(buf);
        buf::put_empty_tagged_fields(buf);
    }
    Ok(())
}

/// Encode DeleteRecords v0–2 for every topic/partition.
///
/// Throttle is the JSON default (`0`).
pub fn encode_delete_records_topics_response(
    buf: &mut BytesMut,
    version: i16,
    topics: &[DeletedRecordsTopic],
) -> crate::error::Result<()> {
    encode_delete_records_topics_response_with_throttle(buf, version, topics, 0)
}

/// Encode DeleteRecords v0–v2 with ThrottleTimeMs.
///
/// ThrottleTimeMs is JSON `0+`: written on every spoken version,
/// including v0. KIP-219 only changes
/// [`DeleteRecordsResponse::should_client_throttle`] (v1+). v2 is
/// flexible.
pub fn encode_delete_records_topics_response_with_throttle(
    buf: &mut BytesMut,
    version: i16,
    topics: &[DeletedRecordsTopic],
    throttle_time_ms: i32,
) -> crate::error::Result<()> {
    let flexible = delete_records_flexible(version)?;
    buf.put_i32(throttle_time_ms);
    buf::put_array_len(buf, flexible, Some(topics.len()))?;
    for t in topics {
        buf::put_string(buf, flexible, Some(&t.topic))?;
        buf::put_array_len(buf, flexible, Some(t.partitions.len()))?;
        for p in &t.partitions {
            buf.put_i32(p.partition);
            buf.put_i64(p.low_watermark);
            buf.put_i16(p.error_code);
            if flexible {
                buf::put_empty_tagged_fields(buf);
            }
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

/// DeleteRecords error body written from the request topics.
///
/// The bytes match [`DeleteRecordsTopic::error_result`]: each partition
/// low watermark is [`DeletedRecordsPartition::INVALID_LOW_WATERMARK`].
fn encode_delete_records_error_response(
    buf: &mut BytesMut,
    version: i16,
    topics: &[DeleteRecordsTopic],
    error_code: i16,
    throttle_time_ms: i32,
) -> crate::error::Result<()> {
    let flexible = delete_records_flexible(version)?;
    buf.put_i32(throttle_time_ms);
    buf::put_array_len(buf, flexible, Some(topics.len()))?;
    for topic in topics {
        buf::put_string(buf, flexible, Some(&topic.topic))?;
        buf::put_array_len(buf, flexible, Some(topic.partitions.len()))?;
        for partition in &topic.partitions {
            buf.put_i32(partition.partition);
            buf.put_i64(DeletedRecordsPartition::INVALID_LOW_WATERMARK);
            buf.put_i16(error_code);
            if flexible {
                buf::put_empty_tagged_fields(buf);
            }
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

/// Decode a DeleteRecords response (first partition).
pub fn decode_delete_records_response<B: Buf>(
    buf: &mut B,
    version: i16,
) -> Result<(i32, i64, i16)> {
    let (topics, ..) = decode_delete_records_topics_response(buf, version)?;
    let mut partition = 0i32;
    let mut low_watermark = 0i64;
    let mut error_code = 0i16;
    if let Some(t) = topics.into_iter().next() {
        if let Some(p) = t.partitions.into_iter().next() {
            partition = p.partition;
            low_watermark = p.low_watermark;
            error_code = p.error_code;
        }
    }
    Ok((partition, low_watermark, error_code))
}

/// Decode DeleteRecords v0–2: every topic/partition.
///
/// Returns `(topics, throttle_time_ms)`. ThrottleTimeMs is JSON `0+`
/// (always on the wire). Does not fail on a non-zero partition ErrorCode;
/// callers decide.
pub fn decode_delete_records_topics_response<B: Buf>(
    buf: &mut B,
    version: i16,
) -> Result<(Vec<DeletedRecordsTopic>, i32)> {
    let flexible = delete_records_flexible(version)?;
    let throttle_time_ms = buf::get_i32(buf)?;
    let tn = buf::get_array_len(buf, flexible)?.unwrap_or(0);
    let mut topics = response_vec(tn);
    for _ in 0..tn {
        let topic = buf::get_string(buf, flexible)?.unwrap_or_default();
        let pn = buf::get_array_len(buf, flexible)?.unwrap_or(0);
        let mut partitions = response_vec(pn);
        for _ in 0..pn {
            let partition = buf::get_i32(buf)?;
            let low_watermark = buf::get_i64(buf)?;
            let error_code = buf::get_i16(buf)?;
            if flexible {
                buf::skip_tagged_fields(buf)?;
            }
            partitions.push(DeletedRecordsPartition {
                partition,
                low_watermark,
                error_code,
            });
        }
        if flexible {
            buf::skip_tagged_fields(buf)?;
        }
        topics.push(DeletedRecordsTopic { topic, partitions });
    }
    if flexible {
        buf::skip_tagged_fields(buf)?;
    }
    Ok((topics, throttle_time_ms))
}

#[cfg(test)]
mod tests;
