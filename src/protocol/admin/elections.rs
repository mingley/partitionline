//! ElectLeaders codec.

use std::collections::HashMap;

use bytes::{Buf, BufMut, BytesMut};

use crate::error::{Error, Result};
use crate::protocol::buf;

/// ElectLeaders election type: elect the preferred replica (KIP-460
/// `ElectionType.PREFERRED`).
pub const ELECTION_PREFERRED: i8 = 0;

/// ElectLeaders election type: elect the first live replica when no
/// in-sync replica remains (KIP-460 `ElectionType/UNCLEAN`).
pub const ELECTION_UNCLEAN: i8 = 1;

/// ElectLeaders `TimeoutMs` JSON default (`60000`, the Java field default).
pub const ELECT_LEADERS_DEFAULT_TIMEOUT_MS: i32 = 60_000;

/// One topic's partitions in an ElectLeaders request.
///
/// Java `ElectLeadersRequestData.TopicPartitions` (`Topic` then
/// `Partitions`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ElectLeadersTopic {
    /// Topic name.
    pub topic: String,
    /// Partitions of this topic whose leader should be elected.
    pub partitions: Vec<i32>,
}

impl ElectLeadersTopic {
    /// Topic plus partitions.
    #[must_use]
    pub fn new(topic: impl Into<String>, partitions: Vec<i32>) -> Self {
        Self {
            topic: topic.into(),
            partitions,
        }
    }
}

/// ElectLeaders request body (api 43, KIP-460).
///
/// Java `ElectLeadersRequestData` (`ElectionType`, nullable
/// `TopicPartitions`, `TimeoutMs`). [`Self::topics`] is `None` when the
/// wire array is null, which elects leaders for all partitions (Java
/// `topicPartitions() == null`); `Some(vec![])` is an explicitly empty
/// election set (Java default, not null).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ElectLeadersRequest {
    /// Election type ([`ELECTION_PREFERRED`] / [`ELECTION_UNCLEAN`]).
    /// v1+ on the wire; v0 omits it.
    pub election_type: i8,
    /// Topics to elect leaders for, or `None` for all partitions.
    pub topics: Option<Vec<ElectLeadersTopic>>,
    /// Broker-side operation timeout in milliseconds.
    pub timeout_ms: i32,
}

impl ElectLeadersRequest {
    /// Java `ElectLeadersRequest.getErrorResponse`.
    ///
    /// Each request topic name and partition id is written from the
    /// caller. Every partition entry (and the top-level code on v1+)
    /// carries `error_code` with `error_message` (Java `ApiError.message`,
    /// which is null when the throwable has no message). A null (`None`)
    /// TopicPartitions yields empty results (Java skips the loop).
    /// ThrottleTimeMs is written on all versions from
    /// `throttle_time_ms`. Below v1 the top-level ErrorCode is omitted
    /// even when `error_code` is non-zero (Java only writes it when
    /// `version() >= 1`). Decode fills `0`.
    pub fn error_response(
        buf: &mut BytesMut,
        version: i16,
        topics: Option<&[ElectLeadersTopic]>,
        error_code: i16,
        error_message: Option<&str>,
        throttle_time_ms: i32,
    ) -> crate::error::Result<()> {
        encode_elect_leaders_error_response(
            buf,
            version,
            topics.unwrap_or(&[]),
            error_code,
            error_message,
            throttle_time_ms,
        )
    }
}

/// One partition's leader-election result.
///
/// Java `ElectLeadersResponseData.PartitionResult` (`PartitionId`,
/// `ErrorCode`, nullable `ErrorMessage`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ElectLeadersPartitionResult {
    /// Partition id.
    pub partition_id: i32,
    /// Per-partition error code (`0` is success).
    pub error_code: i16,
    /// Broker error message, when present.
    pub error_message: Option<String>,
}

/// One topic's leader-election results.
///
/// Java `ElectLeadersResponseData.ReplicaElectionResult` (`Topic` then
/// `PartitionResult`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ElectLeadersResult {
    /// Topic name.
    pub topic: String,
    /// Results for each partition.
    pub partitions: Vec<ElectLeadersPartitionResult>,
}

/// ElectLeaders response body (api 43, KIP-460).
///
/// Java `ElectLeadersResponseData` (`ThrottleTimeMs`, `ErrorCode` on
/// v1+, `ReplicaElectionResults`). v0 has no top-level ErrorCode:
/// decode fills `0`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ElectLeadersResponse {
    /// Throttle time in milliseconds.
    pub throttle_time_ms: i32,
    /// Top-level error code (`0` is success). v1+ on the wire.
    pub error_code: i16,
    /// Election results per topic.
    pub results: Vec<ElectLeadersResult>,
}

impl ElectLeadersResponse {
    /// Construct [`Self`].
    #[must_use]
    pub fn new(throttle_time_ms: i32, error_code: i16, results: Vec<ElectLeadersResult>) -> Self {
        Self {
            throttle_time_ms,
            error_code,
            results,
        }
    }

    /// Throttle time in milliseconds.
    #[must_use]
    pub fn throttle_time_ms(&self) -> i32 {
        self.throttle_time_ms
    }

    /// Top-level error code (`0` is success).
    #[must_use]
    pub fn error_code(&self) -> i16 {
        self.error_code
    }

    /// Java `ElectLeadersResponse.shouldClientThrottle` (constant `true`).
    #[must_use]
    pub const fn should_client_throttle(_version: i16) -> bool {
        true
    }

    /// Java `ElectLeadersResponse.errorCounts`.
    ///
    /// Counts the top-level error code plus every per-partition error
    /// code, skipping `NONE` (Java `updateErrorCounts` ignores `0`).
    /// Success is an empty map.
    #[must_use]
    pub fn error_counts(&self) -> HashMap<i16, i32> {
        let mut counts = HashMap::new();
        if self.error_code != 0 {
            let count = counts.entry(self.error_code).or_insert(0);
            *count += 1;
        }
        for result in &self.results {
            for partition in &result.partitions {
                if partition.error_code != 0 {
                    let count = counts.entry(partition.error_code).or_insert(0);
                    *count += 1;
                }
            }
        }
        counts
    }
}

/// `true` when ElectLeaders `version` is flexible.
///
/// v0–v1 are classic. v2 is the first flexible version (Apache JSON
/// `validVersions: "0-2"`, `flexibleVersions: "2+"`; identical in Kafka
/// 3.9.1 and 4.1.0). v1 adds `ElectionType` (KIP-460) and the top-level
/// response `ErrorCode`. v3+ is not spoken.
fn elect_leaders_flexible(version: i16) -> Result<bool> {
    match version {
        0..=1 => Ok(false),
        2 => Ok(true),
        other => Err(Error::protocol(format!(
            "ElectLeaders version {other} is not implemented"
        ))),
    }
}

/// Encode an ElectLeaders request (v0–2).
///
/// v0 omits `ElectionType` even when [`ElectLeadersRequest::election_type`]
/// is set (Java only writes it when `version() >= 1`). A `None` topics
/// set writes a null array (elect all partitions); `Some(vec![])` writes
/// an empty array.
pub fn encode_elect_leaders_request(
    buf: &mut BytesMut,
    version: i16,
    req: &ElectLeadersRequest,
) -> crate::error::Result<()> {
    let timeout_ms = req.timeout_ms;
    let topics = req.topics.as_deref();
    let election_type = req.election_type;
    let flexible = elect_leaders_flexible(version)?;
    if version >= 1 {
        buf.put_i8(election_type);
    }
    buf::put_array_len(buf, flexible, topics.map(<[ElectLeadersTopic]>::len))?;
    for topic in topics.unwrap_or(&[]) {
        buf::put_string(buf, flexible, Some(&topic.topic))?;
        let partitions = &topic.partitions;
        buf::put_array_len(buf, flexible, Some(partitions.len()))?;
        for partition in partitions {
            buf.put_i32(*partition);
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

/// Decode an ElectLeaders request (v0–2).
///
/// v0 omits `ElectionType`; decode fills [`ELECTION_PREFERRED`] (the
/// Java field default). A null `TopicPartitions` array decodes to
/// `None` (elect all partitions).
pub fn decode_elect_leaders_request<B: Buf>(
    buf: &mut B,
    version: i16,
) -> Result<ElectLeadersRequest> {
    let flexible = elect_leaders_flexible(version)?;
    let election_type = if version >= 1 {
        buf::get_i8(buf)?
    } else {
        ELECTION_PREFERRED
    };
    let topics = match buf::get_array_len(buf, flexible)? {
        None => None,
        Some(n) => {
            let mut out = Vec::with_capacity(n);
            for _ in 0..n {
                let topic = buf::get_string(buf, flexible)?.unwrap_or_default();
                let pn = buf::get_array_len(buf, flexible)?.unwrap_or(0);
                let mut partitions = Vec::with_capacity(pn);
                for _ in 0..pn {
                    partitions.push(buf::get_i32(buf)?);
                }
                if flexible {
                    buf::skip_tagged_fields(buf)?;
                }
                out.push(ElectLeadersTopic { topic, partitions });
            }
            Some(out)
        }
    };
    let timeout_ms = buf::get_i32(buf)?;
    if flexible {
        buf::skip_tagged_fields(buf)?;
    }
    Ok(ElectLeadersRequest {
        election_type,
        topics,
        timeout_ms,
    })
}

/// Encode an ElectLeaders response.
///
/// Throttle is the JSON default (`0`).
pub fn encode_elect_leaders_response(
    buf: &mut BytesMut,
    version: i16,
    resp: &ElectLeadersResponse,
) -> crate::error::Result<()> {
    encode_elect_leaders_response_with_throttle(buf, version, resp)
}

/// Encode an ElectLeaders response (v0–2).
///
/// Below v1 the top-level ErrorCode is omitted even when
/// [`ElectLeadersResponse::error_code`] is non-zero. Decode fills `0`.
/// `ReplicaElectionResults` is never null on the wire.
fn encode_elect_leaders_response_with_throttle(
    buf: &mut BytesMut,
    version: i16,
    resp: &ElectLeadersResponse,
) -> crate::error::Result<()> {
    let flexible = elect_leaders_flexible(version)?;
    buf.put_i32(resp.throttle_time_ms);
    if version >= 1 {
        buf.put_i16(resp.error_code);
    }
    buf::put_array_len(buf, flexible, Some(resp.results.len()))?;
    for result in &resp.results {
        buf::put_string(buf, flexible, Some(&result.topic))?;
        buf::put_array_len(buf, flexible, Some(result.partitions.len()))?;
        for partition in &result.partitions {
            buf.put_i32(partition.partition_id);
            buf.put_i16(partition.error_code);
            buf::put_string(buf, flexible, partition.error_message.as_deref())?;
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

/// ElectLeaders error body written from the request topics.
///
/// The bytes match the previous result list: the same error code and
/// message on every partition, and a top-level error code on v1+.
fn encode_elect_leaders_error_response(
    buf: &mut BytesMut,
    version: i16,
    topics: &[ElectLeadersTopic],
    error_code: i16,
    error_message: Option<&str>,
    throttle_time_ms: i32,
) -> crate::error::Result<()> {
    let flexible = elect_leaders_flexible(version)?;
    buf.put_i32(throttle_time_ms);
    if version >= 1 {
        buf.put_i16(error_code);
    }
    buf::put_array_len(buf, flexible, Some(topics.len()))?;
    for topic in topics {
        buf::put_string(buf, flexible, Some(&topic.topic))?;
        buf::put_array_len(buf, flexible, Some(topic.partitions.len()))?;
        for partition_id in &topic.partitions {
            buf.put_i32(*partition_id);
            buf.put_i16(error_code);
            buf::put_string(buf, flexible, error_message)?;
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

/// Decode an ElectLeaders response (v0–2).
///
/// Below v1 the top-level ErrorCode is omitted; decode fills `0`.
pub fn decode_elect_leaders_response<B: Buf>(
    buf: &mut B,
    version: i16,
) -> Result<ElectLeadersResponse> {
    let flexible = elect_leaders_flexible(version)?;
    let throttle_time_ms = buf::get_i32(buf)?;
    let error_code = if version >= 1 { buf::get_i16(buf)? } else { 0 };
    let n = buf::get_array_len(buf, flexible)?.unwrap_or(0);
    let mut results = Vec::with_capacity(n);
    for _ in 0..n {
        let topic = buf::get_string(buf, flexible)?.unwrap_or_default();
        let pn = buf::get_array_len(buf, flexible)?.unwrap_or(0);
        let mut partitions = Vec::with_capacity(pn);
        for _ in 0..pn {
            let partition_id = buf::get_i32(buf)?;
            let error_code = buf::get_i16(buf)?;
            let error_message = buf::get_string(buf, flexible)?;
            if flexible {
                buf::skip_tagged_fields(buf)?;
            }
            partitions.push(ElectLeadersPartitionResult {
                partition_id,
                error_code,
                error_message,
            });
        }
        if flexible {
            buf::skip_tagged_fields(buf)?;
        }
        results.push(ElectLeadersResult { topic, partitions });
    }
    if flexible {
        buf::skip_tagged_fields(buf)?;
    }
    Ok(ElectLeadersResponse {
        throttle_time_ms,
        error_code,
        results,
    })
}

#[cfg(test)]
mod tests;
