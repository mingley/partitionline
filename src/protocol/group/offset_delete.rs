//! OffsetDelete codec.

use super::merge_named_topics;
use crate::error::Result;
use crate::protocol::buf;
use bytes::{Buf, BufMut, BytesMut};
use std::collections::HashMap;

/// Topic + partitions for OffsetDelete (api 47) v0.
///
/// [`Self::error_result`] is Java `OffsetDeleteResponse.Builder.addPartitions`
/// one topic.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OffsetDeleteTopic {
    /// Topic name.
    pub topic: String,
    /// Partition indexes to delete.
    pub partitions: Vec<i32>,
}

impl OffsetDeleteTopic {
    /// Construct [`Self`].
    #[must_use]
    pub fn new(topic: impl Into<String>, partitions: Vec<i32>) -> Self {
        Self {
            topic: topic.into(),
            partitions,
        }
    }

    /// Topic name.
    #[must_use]
    pub fn topic(&self) -> &str {
        self.topic.as_str()
    }

    /// Partition indexes to delete.
    #[must_use]
    pub fn partitions(&self) -> &[i32] {
        &self.partitions
    }

    /// Java `OffsetDeleteResponse.Builder.addPartitions` one topic.
    ///
    /// Each partition is [`OffsetDeleteResult::new`]. Throttle on the response is
    /// the JSON default (`0`).
    #[must_use]
    pub fn error_result(&self, error_code: i16) -> Vec<OffsetDeleteResult> {
        self.partitions
            .iter()
            .map(|&partition| OffsetDeleteResult::new(self.topic.clone(), partition, error_code))
            .collect()
    }
}

/// One partition result from OffsetDelete (api 47) v0.
///
/// [`Self::new`] is Java `OffsetDeleteResponse.Builder.addPartition`
/// partition body (`PartitionIndex` / `ErrorCode`) plus the topic name
/// (this crate stores a flat list).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OffsetDeleteResult {
    /// Topic name.
    pub topic: String,
    /// Partition index.
    pub partition: i32,
    /// Kafka error code (`0` is success).
    pub error_code: i16,
}

impl OffsetDeleteResult {
    /// Java `OffsetDeleteResponse.Builder.addPartition` partition body.
    #[must_use]
    pub fn new(topic: impl Into<String>, partition: i32, error_code: i16) -> Self {
        Self {
            topic: topic.into(),
            partition,
            error_code,
        }
    }

    /// Topic name.
    #[must_use]
    pub fn topic(&self) -> &str {
        self.topic.as_str()
    }

    /// Partition index.
    #[must_use]
    pub fn partition(&self) -> i32 {
        self.partition
    }

    /// Kafka error code (`0` is success).
    #[must_use]
    pub fn error_code(&self) -> i16 {
        self.error_code
    }
}

/// Java `OffsetDeleteRequest` helpers.
pub struct OffsetDeleteRequest;

impl OffsetDeleteRequest {
    /// Java `OffsetDeleteRequest.getErrorResponse`.
    ///
    /// Writes only the top-level ErrorCode. Topics stay empty (request partitions
    /// are not copied). ThrottleTimeMs is written on spoken v0 from
    /// `throttle_time_ms` (Java always calls `setThrottleTimeMs`; ErrorCode is
    /// encoded before throttle). Convenience encode still writes `0`. This crate
    /// speaks 0.
    pub fn error_response(
        buf: &mut BytesMut,
        error_code: i16,
        throttle_time_ms: i32,
    ) -> crate::error::Result<()> {
        encode_offset_delete_response_with_throttle(buf, error_code, &[], throttle_time_ms)
    }
}

/// Java `OffsetDeleteResponse` helpers.
///
/// [`Self::merge`] is Java `OffsetDeleteResponse.Builder.merge`.
pub struct OffsetDeleteResponse;

fn offset_delete_group_results(results: &[OffsetDeleteResult]) -> Vec<(String, Vec<(i32, i16)>)> {
    let mut groups: Vec<(String, Vec<(i32, i16)>)> = Vec::new();
    let mut slots: HashMap<&str, usize> = HashMap::new();
    for result in results {
        if let Some(&slot) = slots.get(result.topic.as_str()) {
            if let Some((_, parts)) = groups.get_mut(slot) {
                parts.push((result.partition, result.error_code));
                continue;
            }
        }
        let slot = groups.len();
        let _ = slots.insert(result.topic.as_str(), slot);
        groups.push((
            result.topic.clone(),
            vec![(result.partition, result.error_code)],
        ));
    }
    groups
}

fn offset_delete_flatten_results(
    groups: Vec<(String, Vec<(i32, i16)>)>,
) -> Vec<OffsetDeleteResult> {
    let mut out = Vec::new();
    for (mut topic, parts) in groups {
        let count = parts.len();
        for (index, (partition, error_code)) in parts.into_iter().enumerate() {
            let name = if index.saturating_add(1) == count {
                std::mem::take(&mut topic)
            } else {
                topic.clone()
            };
            out.push(OffsetDeleteResult::new(name, partition, error_code));
        }
    }
    out
}

impl OffsetDeleteResponse {
    /// Java `OffsetDeleteResponse.shouldClientThrottle`.
    #[must_use]
    pub const fn should_client_throttle(version: i16) -> bool {
        version >= 0
    }

    /// Java `OffsetDeleteResponse.errorCounts`.
    ///
    /// Counts the top-level `errorCode` (including `NONE`) plus each
    /// partition-level code (including `NONE`).
    #[must_use]
    pub fn error_counts(error_code: i16, results: &[OffsetDeleteResult]) -> HashMap<i16, i32> {
        let mut counts = HashMap::new();
        let count = counts.entry(error_code).or_insert(0);
        *count += 1;
        for result in results {
            let count = counts.entry(result.error_code).or_insert(0);
            *count += 1;
        }
        counts
    }

    /// Java `OffsetDeleteResponse.Builder.merge`.
    ///
    /// If `new_error` is not `NONE`, the result is `new_results` (current
    /// Topics are discarded). If `current` has no topics, the result is
    /// `new_results`. Otherwise new topics are appended and partitions of
    /// an existing topic are appended to that topic. Java does not check
    /// for overlapping partitions. Topic order is first-seen.
    #[must_use]
    pub fn merge(
        current_error: i16,
        current: &[OffsetDeleteResult],
        new_error: i16,
        new_results: &[OffsetDeleteResult],
    ) -> (i16, Vec<OffsetDeleteResult>) {
        if new_error != crate::error::NONE || current.is_empty() {
            return (new_error, new_results.to_vec());
        }
        let current_groups = offset_delete_group_results(current);
        let new_groups = offset_delete_group_results(new_results);
        let groups = merge_named_topics(
            &current_groups,
            &new_groups,
            |group| group.0.as_str(),
            |existing, new_group| existing.1.extend(new_group.1.iter().copied()),
        );
        (current_error, offset_delete_flatten_results(groups))
    }
}

/// OffsetDelete v0 (classic; error_code is *before* throttle).
pub fn encode_offset_delete_request(
    buf: &mut BytesMut,
    group_id: &str,
    topics: &[OffsetDeleteTopic],
) -> crate::error::Result<()> {
    buf::put_classic_nullable_string(buf, Some(group_id))?;
    buf::put_array_len(buf, false, Some(topics.len()))?;
    for topic in topics {
        buf::put_classic_nullable_string(buf, Some(&topic.topic))?;
        let partitions = &topic.partitions;
        buf::put_array_len(buf, false, Some(partitions.len()))?;
        for p in partitions {
            buf.put_i32(*p);
        }
    }
    Ok(())
}

/// Decode OffsetDelete: `(group_id, topics)`.
pub fn decode_offset_delete_request<B: Buf>(
    buf: &mut B,
) -> Result<(String, Vec<OffsetDeleteTopic>)> {
    let group = buf::get_classic_nullable_string(buf)?.unwrap_or_default();
    let n = buf::get_array_len(buf, false)?.unwrap_or(0);
    let mut topics = Vec::with_capacity(n);
    for _ in 0..n {
        let topic = buf::get_classic_nullable_string(buf)?.unwrap_or_default();
        let pn = buf::get_array_len(buf, false)?.unwrap_or(0);
        let mut partitions = Vec::with_capacity(pn);
        for _ in 0..pn {
            partitions.push(buf::get_i32(buf)?);
        }
        topics.push(OffsetDeleteTopic { topic, partitions });
    }
    Ok((group, topics))
}

/// Encode OffsetDelete (error code before throttle).
///
/// ThrottleTimeMs is the JSON default (`0`) on the spoken version
/// (JSON `0+`, second field). ErrorCode is first.
pub fn encode_offset_delete_response(
    buf: &mut BytesMut,
    error_code: i16,
    results: &[OffsetDeleteResult],
) -> crate::error::Result<()> {
    encode_offset_delete_response_with_throttle(buf, error_code, results, 0)
}

/// Encode OffsetDelete v0 with ThrottleTimeMs.
///
/// ThrottleTimeMs is JSON `0+` (INT32, ignorable) but **after** ErrorCode (not
/// first). Classic only (`flexibleVersions: "none"`). This crate speaks 0.
/// Empty-Topics only one version.
pub fn encode_offset_delete_response_with_throttle(
    buf: &mut BytesMut,
    error_code: i16,
    results: &[OffsetDeleteResult],
    throttle_time_ms: i32,
) -> crate::error::Result<()> {
    let mut groups: Vec<(&str, Vec<(i32, i16)>)> = Vec::new();
    let mut slots: HashMap<&str, usize> = HashMap::new();
    for result in results {
        remember_offset_delete_result(&mut groups, &mut slots, result);
    }
    buf.put_i16(error_code);
    buf.put_i32(throttle_time_ms);
    buf::put_array_len(buf, false, Some(groups.len()))?;
    for (name, parts) in &groups {
        write_offset_delete_topic(buf, name, parts)?;
    }
    Ok(())
}

fn remember_offset_delete_result<'a>(
    groups: &mut Vec<(&'a str, Vec<(i32, i16)>)>,
    slots: &mut HashMap<&'a str, usize>,
    result: &'a OffsetDeleteResult,
) {
    let topic = result.topic.as_str();
    if let Some(&slot) = slots.get(topic) {
        if let Some((_, parts)) = groups.get_mut(slot) {
            parts.push((result.partition, result.error_code));
            return;
        }
    }
    let slot = groups.len();
    let _ = slots.insert(topic, slot);
    groups.push((topic, vec![(result.partition, result.error_code)]));
}

fn write_offset_delete_topic(buf: &mut BytesMut, name: &str, parts: &[(i32, i16)]) -> Result<()> {
    buf::put_classic_nullable_string(buf, Some(name))?;
    buf::put_array_len(buf, false, Some(parts.len()))?;
    for (partition, err) in parts {
        write_offset_delete_partition(buf, *partition, *err);
    }
    Ok(())
}

fn write_offset_delete_partition(buf: &mut BytesMut, partition: i32, error_code: i16) {
    buf.put_i32(partition);
    buf.put_i16(error_code);
}

/// Decode OffsetDelete: `(error_code, results, throttle_time_ms)`.
///
/// ThrottleTimeMs is JSON `0+` (always on the wire) after ErrorCode.
pub fn decode_offset_delete_response<B: Buf>(
    buf: &mut B,
) -> Result<(i16, Vec<OffsetDeleteResult>, i32)> {
    let error_code = buf::get_i16(buf)?;
    let throttle_time_ms = buf::get_i32(buf)?;
    let n = buf::get_array_len(buf, false)?.unwrap_or(0);
    let mut out = Vec::new();
    for _ in 0..n {
        let mut topic = buf::get_classic_nullable_string(buf)?.unwrap_or_default();
        let pn = buf::get_array_len(buf, false)?.unwrap_or(0);
        for index in 0..pn {
            let partition = buf::get_i32(buf)?;
            let part_err = buf::get_i16(buf)?;
            let name = if index.saturating_add(1) == pn {
                std::mem::take(&mut topic)
            } else {
                topic.clone()
            };
            out.push(OffsetDeleteResult {
                topic: name,
                partition,
                error_code: part_err,
            });
        }
    }
    Ok((error_code, out, throttle_time_ms))
}

#[cfg(test)]
mod tests;
