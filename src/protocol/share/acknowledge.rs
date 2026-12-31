//! ShareAcknowledge codec.

use super::{
    check_renew_version, decode_ack_batches, decode_leader, encode_ack_batches, encode_leader,
    AcknowledgementBatch, ACK_RENEW, SHARE_ACKNOWLEDGE_SUPPORTED_VERSIONS,
};
use crate::error::{Error, Result};
use crate::protocol::api::NodeEndpoint;
use crate::protocol::buf;
use bytes::{Buf, BufMut, BytesMut};
use std::collections::HashMap;

/// Reject versions outside the implemented ShareAcknowledge v0–v2 range.
pub fn check_share_acknowledge_version(version: i16) -> Result<i16> {
    if SHARE_ACKNOWLEDGE_SUPPORTED_VERSIONS.contains(&version) {
        Ok(version)
    } else {
        Err(Error::protocol(format!(
            "ShareAcknowledge version {version} is not implemented (crate speaks 0-2)"
        )))
    }
}

/// One partition in a ShareAcknowledge response.
///
/// [`Self::partition_response`] is Java
/// `ShareAcknowledgeResponse.partitionResponse` (`PartitionIndex` and
/// `ErrorCode`). Crate encode writes ErrorMessage from the partition fields
/// (JSON default null), CurrentLeader from the partition fields (JSON default
/// 0/0). NodeEndpoints stay empty on
/// [`encode_share_acknowledge_topics_response`];
/// [`encode_share_acknowledge_topics_response_with_endpoints`] writes a
/// non-empty list. Top-level ErrorCode stays 0 (crate encode of this factory).
/// ThrottleTimeMs is JSON `0+`
/// ([`encode_share_acknowledge_topics_response_with_throttle`];
/// [`encode_share_acknowledge_topics_response`] still writes `0`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ShareAcknowledgeResponsePartition {
    /// Partition index.
    pub partition: i32,
    /// Kafka error code (`0` is success).
    pub error_code: i16,
    /// ShareAcknowledge partition `ErrorMessage` (JSON `0+` nullable compact
    /// STRING). JSON default is null. This is not the top-level
    /// `ErrorMessage`.
    pub error_message: Option<String>,
    /// ShareAcknowledge CurrentLeader `LeaderId` (JSON `0+` untagged nested
    /// `LeaderIdAndEpoch`). JSON default is `0` (`-1` means unknown).
    pub current_leader_id: i32,
    /// ShareAcknowledge CurrentLeader `LeaderEpoch` (JSON `0+` untagged nested
    /// `LeaderIdAndEpoch`). JSON default is `0`.
    pub current_leader_epoch: i32,
}

impl ShareAcknowledgeResponsePartition {
    /// Java `ShareAcknowledgeResponse.partitionResponse(int, Errors)`.
    ///
    /// Sets `PartitionIndex` and `ErrorCode`. Crate encode writes ErrorMessage from
    /// the partition fields (JSON default null), CurrentLeader from the partition
    /// fields (JSON default 0/0). NodeEndpoints stay empty on
    /// [`encode_share_acknowledge_topics_response`];
    /// [`encode_share_acknowledge_topics_response_with_endpoints`] writes a
    /// non-empty list. Top-level ErrorCode stays 0 (crate encode of this factory).
    /// ThrottleTimeMs is JSON `0+`
    /// ([`encode_share_acknowledge_topics_response_with_throttle`];
    /// [`encode_share_acknowledge_topics_response`] still writes `0`).
    #[must_use]
    pub fn partition_response(partition: i32, error_code: i16) -> Self {
        Self {
            partition,
            error_code,
            error_message: None,
            current_leader_id: 0,
            current_leader_epoch: 0,
        }
    }
}

/// One topic in a ShareAcknowledge response.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ShareAcknowledgeResponseTopic {
    /// Topic id (UUID).
    pub topic_id: [u8; 16],
    /// Partition bodies.
    pub partitions: Vec<ShareAcknowledgeResponsePartition>,
}

/// Java `ShareAcknowledgeResponse` helpers.
pub struct ShareAcknowledgeResponse;

impl ShareAcknowledgeResponse {
    /// Java `ShareAcknowledgeResponse.errorCounts`.
    ///
    /// Counts the top-level `errorCode` (including `NONE`) plus each
    /// partition-level code (including `NONE`).
    #[must_use]
    pub fn error_counts(
        error_code: i16,
        topics: &[ShareAcknowledgeResponseTopic],
    ) -> HashMap<i16, i32> {
        let mut counts = HashMap::new();
        let count = counts.entry(error_code).or_insert(0);
        *count += 1;
        for topic in topics {
            for partition in &topic.partitions {
                let count = counts.entry(partition.error_code).or_insert(0);
                *count += 1;
            }
        }
        counts
    }

    /// Java `ShareAcknowledgeResponse.toMessage` Responses grouping.
    ///
    /// `entries` are `(topic_id, partition)` plus a body. Java
    /// `setPartitionIndex` copies the key partition onto each body.
    /// Topics are grouped by id in first-seen order (Java
    /// `LinkedHashMap`). A later entry for an already-seen topic is
    /// appended, including when another topic sits in between. Throttle
    /// and top-level error stay with crate encode (`0`). NodeEndpoints
    /// stay empty on [`encode_share_acknowledge_topics_response`];
    /// [`encode_share_acknowledge_topics_response_with_endpoints`] writes
    /// a non-empty list. [`Self::of`] writes throttle, ErrorCode, and
    /// NodeEndpoints from its arguments.
    #[must_use]
    pub fn to_message(
        entries: &[([u8; 16], i32, ShareAcknowledgeResponsePartition)],
    ) -> Vec<ShareAcknowledgeResponseTopic> {
        let mut topics: Vec<ShareAcknowledgeResponseTopic> = Vec::with_capacity(entries.len());
        let mut slots: HashMap<[u8; 16], usize> = HashMap::with_capacity(entries.len());
        for (topic_id, partition, body) in entries {
            let mut body = body.clone();
            body.partition = *partition;
            if let Some(&slot) = slots.get(topic_id) {
                if let Some(topic) = topics.get_mut(slot) {
                    topic.partitions.push(body);
                }
                continue;
            }
            let slot = topics.len();
            let _previous = slots.insert(*topic_id, slot);
            topics.push(ShareAcknowledgeResponseTopic {
                topic_id: *topic_id,
                partitions: vec![body],
            });
        }
        topics
    }

    /// Java `ShareAcknowledgeResponse.of`.
    ///
    /// Responses from [`Self::to_message`]. ThrottleTimeMs and ErrorCode
    /// are the arguments. ErrorMessage stays the generated Java default
    /// (null). NodeEndpoints are the `endpoints` argument (Java `of`
    /// always takes that list; convenience encode still writes empty).
    /// [`encode_share_acknowledge_topics_response`] still writes throttle
    /// `0`. This crate speaks 0–2. This is not [`Self::to_message`] /
    /// [`encode_share_acknowledge_topics_response_with_throttle`] /
    /// [`encode_share_acknowledge_topics_response_with_endpoints`] /
    /// [`ShareAcknowledgeRequest::error_response`].
    pub fn of(
        buf: &mut BytesMut,
        version: i16,
        error_code: i16,
        throttle_time_ms: i32,
        entries: &[([u8; 16], i32, ShareAcknowledgeResponsePartition)],
        endpoints: &[NodeEndpoint],
    ) -> Result<()> {
        let topics = Self::to_message(entries);
        encode_share_acknowledge_topics_response_full(
            buf,
            version,
            error_code,
            &topics,
            endpoints,
            throttle_time_ms,
            None,
        )
    }
}

fn share_acknowledge_flexible(version: i16) -> Result<bool> {
    check_share_acknowledge_version(version).map(|_| true)
}

/// Encode ShareAcknowledge for one topic (`version` 0–2).
pub fn encode_share_acknowledge_request(
    buf: &mut BytesMut,
    version: i16,
    group_id: &str,
    member_id: &str,
    share_session_epoch: i32,
    topic_id: [u8; 16],
    partitions: &[(i32, Vec<AcknowledgementBatch>)],
) -> crate::error::Result<()> {
    if partitions.is_empty() {
        return encode_share_acknowledge_topics(
            buf,
            version,
            group_id,
            member_id,
            share_session_epoch,
            &[],
        );
    }
    let flexible = share_acknowledge_flexible(version)?;
    let is_renew_ack = partitions
        .iter()
        .any(|(_, batches)| batches.iter().any(|batch| batch.types.contains(&ACK_RENEW)));
    check_renew_version(version, is_renew_ack)?;
    buf::put_string(buf, flexible, Some(group_id))?;
    buf::put_string(buf, flexible, Some(member_id))?;
    buf.put_i32(share_session_epoch);
    if version >= 2 {
        buf.put_u8(u8::from(is_renew_ack));
    }
    buf::put_array_len(buf, flexible, Some(1))?;
    buf.extend_from_slice(&topic_id);
    buf::put_array_len(buf, flexible, Some(partitions.len()))?;
    for (partition, batches) in partitions {
        buf.put_i32(*partition);
        encode_ack_batches(buf, batches)?;
        if flexible {
            buf::put_empty_tagged_fields(buf);
        }
    }
    if flexible {
        buf::put_empty_tagged_fields(buf);
        buf::put_empty_tagged_fields(buf);
    }
    Ok(())
}

/// One topic in a multi-topic ShareAcknowledge request.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ShareAckTopic {
    /// Topic id (UUID).
    pub topic_id: [u8; 16],
    /// `(partition, acknowledgement batches)`.
    pub partitions: Vec<(i32, Vec<AcknowledgementBatch>)>,
}

/// Java `ShareAcknowledgeRequest` helpers.
pub struct ShareAcknowledgeRequest;

impl ShareAcknowledgeRequest {
    /// Java `ShareAcknowledgeRequest.Builder.forConsumer` Topics.
    ///
    /// Groups `(topic id, partition, batches)` by topic id (Java
    /// `HashMap`; first-seen id order — `HashMap.forEach` order is
    /// unspecified). A later partition for the same id appends in
    /// first-seen partition order. Duplicate `(id, partition)`
    /// **replaces** the batches (Java `setAcknowledgementBatches`, last
    /// wins). Empty is empty. Topic name is not used (Java
    /// `TopicIdPartition.topicId` / `partition` only). GroupId,
    /// MemberId, and ShareSessionEpoch stay with the encode caller.
    /// Encode still writes the caller's Topics as-is. Distinct from
    /// [`ShareAcknowledgeResponse::to_message`], which groups response
    /// bodies and overwrites the partition index from the key.
    #[must_use]
    pub fn for_consumer<I>(acknowledgements: I) -> Vec<ShareAckTopic>
    where
        I: IntoIterator<Item = ([u8; 16], i32, Vec<AcknowledgementBatch>)>,
    {
        let mut topic_order = Vec::new();
        let mut by_id = HashMap::new();
        for (topic_id, partition, batches) in acknowledgements {
            let (part_order, part_map) = by_id.entry(topic_id).or_insert_with(|| {
                topic_order.push(topic_id);
                (Vec::new(), HashMap::new())
            });
            if part_map.insert(partition, batches).is_none() {
                part_order.push(partition);
            }
        }
        let mut topics = Vec::with_capacity(topic_order.len());
        for topic_id in topic_order {
            let Some((part_order, mut part_map)) = by_id.remove(&topic_id) else {
                continue;
            };
            let mut partitions = Vec::with_capacity(part_order.len());
            for partition in part_order {
                if let Some(batches) = part_map.remove(&partition) {
                    partitions.push((partition, batches));
                }
            }
            topics.push(ShareAckTopic {
                topic_id,
                partitions,
            });
        }
        topics
    }

    /// Java `ShareAcknowledgeRequest.getErrorResponse`.
    ///
    /// Empty Responses. ThrottleTimeMs is `throttle_time_ms` (JSON `0+`). Top-level
    /// ErrorCode is `error_code`. [`encode_share_acknowledge_response`] still
    /// writes `0`. This crate speaks 0–2. This is not
    /// [`ShareAcknowledgeResponsePartition::partition_response`] /
    /// [`ShareAcknowledgeResponse::error_counts`] / ShareFetch getErrorResponse.
    pub fn error_response(
        buf: &mut BytesMut,
        version: i16,
        error_code: i16,
        throttle_time_ms: i32,
    ) -> crate::error::Result<()> {
        encode_share_acknowledge_topics_response_with_throttle(
            buf,
            version,
            error_code,
            &[],
            throttle_time_ms,
        )
    }
}

/// ShareAcknowledge with several topics in one request (`version` 0–2).
///
/// Kafka 4.0 JSON (`apiKey: 79`, `validVersions: "0"`,
/// `flexibleVersions: "0+"`, `latestVersionUnstable: true`) and Kafka
/// 4.1 JSON (`validVersions: "1"` — v0 removed). Request and response
/// v0/v1 fields are identical. v2 adds IsRenewAck to the request and
/// AcquisitionLockTimeoutMs to the response. This crate speaks 0–2.
pub fn encode_share_acknowledge_topics(
    buf: &mut BytesMut,
    version: i16,
    group_id: &str,
    member_id: &str,
    share_session_epoch: i32,
    topics: &[ShareAckTopic],
) -> crate::error::Result<()> {
    encode_share_acknowledge_topics_with_renew(
        buf,
        version,
        group_id,
        member_id,
        share_session_epoch,
        topics,
        false,
    )
}

/// Encode ShareAcknowledge with the v2 IsRenewAck flag. Renew is also inferred
/// from type-4 batches; older versions reject Renew before writing bytes.
pub fn encode_share_acknowledge_topics_with_renew(
    buf: &mut BytesMut,
    version: i16,
    group_id: &str,
    member_id: &str,
    share_session_epoch: i32,
    topics: &[ShareAckTopic],
    is_renew_ack: bool,
) -> crate::error::Result<()> {
    let flexible = share_acknowledge_flexible(version)?;
    let is_renew_ack = is_renew_ack
        || topics.iter().any(|t| {
            t.partitions
                .iter()
                .any(|(_, batches)| batches.iter().any(|b| b.types.contains(&ACK_RENEW)))
        });
    check_renew_version(version, is_renew_ack)?;
    buf::put_string(buf, flexible, Some(group_id))?;
    buf::put_string(buf, flexible, Some(member_id))?;
    buf.put_i32(share_session_epoch);
    if version >= 2 {
        buf.put_u8(u8::from(is_renew_ack));
    }
    buf::put_array_len(buf, flexible, Some(topics.len()))?;
    for t in topics {
        buf.extend_from_slice(&t.topic_id);
        buf::put_array_len(buf, flexible, Some(t.partitions.len()))?;
        for (partition, batches) in &t.partitions {
            buf.put_i32(*partition);
            encode_ack_batches(buf, batches)?;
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

/// Encode one ShareAcknowledge topic partition from batches the caller still owns.
///
/// The bytes match [`encode_share_acknowledge_topics`] for a single topic and
/// partition. The caller can retry from the same batches.
#[expect(
    clippy::too_many_arguments,
    reason = "one ShareAcknowledge partition is encoded from the caller's existing batches"
)]
pub(crate) fn encode_one_share_acknowledge(
    buf: &mut BytesMut,
    version: i16,
    group_id: &str,
    member_id: &str,
    share_session_epoch: i32,
    topic_id: &[u8; 16],
    partition: i32,
    batches: &[AcknowledgementBatch],
) -> crate::error::Result<()> {
    let flexible = share_acknowledge_flexible(version)?;
    let is_renew_ack = batches.iter().any(|batch| batch.types.contains(&ACK_RENEW));
    check_renew_version(version, is_renew_ack)?;
    buf::put_string(buf, flexible, Some(group_id))?;
    buf::put_string(buf, flexible, Some(member_id))?;
    buf.put_i32(share_session_epoch);
    if version >= 2 {
        buf.put_u8(u8::from(is_renew_ack));
    }
    buf::put_array_len(buf, flexible, Some(1))?;
    buf.extend_from_slice(topic_id);
    buf::put_array_len(buf, flexible, Some(1))?;
    buf.put_i32(partition);
    encode_ack_batches(buf, batches)?;
    if flexible {
        buf::put_empty_tagged_fields(buf);
        buf::put_empty_tagged_fields(buf);
        buf::put_empty_tagged_fields(buf);
    }
    Ok(())
}

#[expect(
    clippy::type_complexity,
    reason = "ack request is group, member, epoch, and topic-partition batches"
)]
/// Decode a ShareAcknowledge request (`version` 0–2).
///
/// Returns `(group_id, member_id, epoch, topic-partition batches)`.
pub fn decode_share_acknowledge_request<B: Buf>(
    buf: &mut B,
    version: i16,
) -> Result<(
    String,
    String,
    i32,
    Vec<([u8; 16], i32, Vec<AcknowledgementBatch>)>,
)> {
    let (group, member, epoch, topics, _) =
        decode_share_acknowledge_request_with_renew(buf, version)?;
    Ok((group, member, epoch, topics))
}

/// Decode ShareAcknowledge including the v2 IsRenewAck flag (false on v0/v1).
#[expect(
    clippy::type_complexity,
    reason = "Preserves existing decoded request fields plus the v2 flag"
)]
pub fn decode_share_acknowledge_request_with_renew<B: Buf>(
    buf: &mut B,
    version: i16,
) -> Result<(
    String,
    String,
    i32,
    Vec<([u8; 16], i32, Vec<AcknowledgementBatch>)>,
    bool,
)> {
    let flexible = share_acknowledge_flexible(version)?;
    let group_id = buf::get_string(buf, flexible)?.unwrap_or_default();
    let member_id = buf::get_string(buf, flexible)?.unwrap_or_default();
    let epoch = buf::get_i32(buf)?;
    let is_renew_ack = version >= 2 && buf::get_bool(buf)?;
    let n = buf::get_array_len(buf, flexible)?.unwrap_or(0);
    let mut topics = Vec::new();
    for _ in 0..n {
        let topic_id = buf::get_uuid(buf)?;
        let pn = buf::get_array_len(buf, flexible)?.unwrap_or(0);
        for _ in 0..pn {
            let partition = buf::get_i32(buf)?;
            let batches = decode_ack_batches(buf)?;
            if flexible {
                buf::skip_tagged_fields(buf)?;
            }
            topics.push((topic_id, partition, batches));
        }
        if flexible {
            buf::skip_tagged_fields(buf)?;
        }
    }
    if flexible {
        buf::skip_tagged_fields(buf)?;
    }
    Ok((group_id, member_id, epoch, topics, is_renew_ack))
}

/// Encode a ShareAcknowledge response (`version` 0–2): throttle `0` plus
/// top-level error code and empty Responses.
///
/// This helper still writes ThrottleTimeMs `0`. For partition bodies, use
/// [`encode_share_acknowledge_topics_response`] with
/// [`ShareAcknowledgeResponsePartition::partition_response`].
pub fn encode_share_acknowledge_response(
    buf: &mut BytesMut,
    version: i16,
    error_code: i16,
) -> crate::error::Result<()> {
    encode_share_acknowledge_topics_response(buf, version, error_code, &[])
}

/// Encode a ShareAcknowledge response (`version` 0–2) with topic/partition
/// bodies.
///
/// ThrottleTimeMs is JSON `0+` ([`encode_share_acknowledge_topics_response_with_throttle`];
/// this helper still writes `0`). Top-level ErrorMessage is JSON `0+`
/// ([`encode_share_acknowledge_topics_response_with_error_message`]; this
/// helper still writes null).
/// Each partition is PartitionIndex and ErrorCode; ErrorMessage is taken
/// from the partition fields (JSON default null) and CurrentLeader is
/// taken from the partition fields (JSON default id 0 epoch 0).
/// NodeEndpoints stay empty
/// ([`encode_share_acknowledge_topics_response_with_endpoints`]
/// writes a non-empty list). NodeEndpoints is JSON `0+` (untagged compact
/// array, not Fetch v16 tagged field 0). CurrentLeader is JSON `0+`
/// (untagged nested `LeaderIdAndEpoch`, not Fetch v12+ tagged field 1).
/// Partition ErrorMessage is JSON `0+` (nullable compact STRING, not the
/// top-level ErrorMessage).
/// [`ShareAcknowledgeResponsePartition::partition_response`] is
/// Java `ShareAcknowledgeResponse.partitionResponse`.
pub fn encode_share_acknowledge_topics_response(
    buf: &mut BytesMut,
    version: i16,
    error_code: i16,
    topics: &[ShareAcknowledgeResponseTopic],
) -> crate::error::Result<()> {
    encode_share_acknowledge_topics_response_with_endpoints(buf, version, error_code, topics, &[])
}

/// Encode ShareAcknowledge plus NodeEndpoints.
///
/// NodeEndpoints is JSON `0+` (on the wire for every spoken version).
/// Inner layout matches Produce / Fetch / ShareFetch (`NodeId` INT32 +
/// `Host` compact STRING + `Port` INT32 + `Rack` compact nullable STRING +
/// nested tagged fields). [`encode_share_acknowledge_topics_response`]
/// still writes empty. v0 and v1 bodies match. This is not Fetch v16
/// tagged field 0. CurrentLeader is JSON `0+` (untagged nested
/// `LeaderIdAndEpoch` from each partition, not Fetch v12+ tagged field 1).
/// Partition ErrorMessage is JSON `0+` (nullable compact STRING from each
/// partition, not the top-level ErrorMessage). ThrottleTimeMs is JSON `0+`
/// ([`encode_share_acknowledge_topics_response_with_throttle`]; this
/// helper still writes `0`). Top-level ErrorMessage is JSON `0+`
/// ([`encode_share_acknowledge_topics_response_with_error_message`]; this
/// helper still writes null).
pub fn encode_share_acknowledge_topics_response_with_endpoints(
    buf: &mut BytesMut,
    version: i16,
    error_code: i16,
    topics: &[ShareAcknowledgeResponseTopic],
    endpoints: &[NodeEndpoint],
) -> crate::error::Result<()> {
    encode_share_acknowledge_topics_response_with_lock_timeout(
        buf, version, error_code, topics, endpoints, 0, None, 0,
    )
}

/// Encode ShareAcknowledge v0–v2 with ThrottleTimeMs.
///
/// ThrottleTimeMs is JSON `0+`: written on every spoken version.
/// [`encode_share_acknowledge_topics_response`] still writes `0`.
/// NodeEndpoints stay empty on this helper
/// ([`encode_share_acknowledge_topics_response_with_endpoints`] writes a
/// non-empty list and still writes ThrottleTimeMs `0`). v0 and v1 bodies
/// match. This is not the top-level ErrorMessage and not ShareFetch
/// ThrottleTimeMs (ShareFetch v1 still adds AcquisitionLockTimeoutMs).
pub fn encode_share_acknowledge_topics_response_with_throttle(
    buf: &mut BytesMut,
    version: i16,
    error_code: i16,
    topics: &[ShareAcknowledgeResponseTopic],
    throttle_time_ms: i32,
) -> crate::error::Result<()> {
    encode_share_acknowledge_topics_response_with_lock_timeout(
        buf,
        version,
        error_code,
        topics,
        &[],
        throttle_time_ms,
        None,
        0,
    )
}

/// Encode ShareAcknowledge v0–v2 with top-level ErrorMessage.
///
/// ErrorMessage is JSON `0+` (nullable compact STRING on every spoken version).
/// JSON default is null. [`encode_share_acknowledge_topics_response`] still
/// writes null. ThrottleTimeMs stays `0` and NodeEndpoints stay empty. v0 and
/// v1 bodies match. This is not partition ErrorMessage and not ShareFetch
/// top-level ErrorMessage (ShareFetch v1 still adds AcquisitionLockTimeoutMs).
pub fn encode_share_acknowledge_topics_response_with_error_message(
    buf: &mut BytesMut,
    version: i16,
    error_code: i16,
    topics: &[ShareAcknowledgeResponseTopic],
    error_message: Option<&str>,
) -> crate::error::Result<()> {
    encode_share_acknowledge_topics_response_with_lock_timeout(
        buf,
        version,
        error_code,
        topics,
        &[],
        0,
        error_message,
        0,
    )
}

fn encode_share_acknowledge_topics_response_full(
    buf: &mut BytesMut,
    version: i16,
    error_code: i16,
    topics: &[ShareAcknowledgeResponseTopic],
    endpoints: &[NodeEndpoint],
    throttle_time_ms: i32,
    error_message: Option<&str>,
) -> Result<()> {
    encode_share_acknowledge_topics_response_with_lock_timeout(
        buf,
        version,
        error_code,
        topics,
        endpoints,
        throttle_time_ms,
        error_message,
        0,
    )
}

/// Encode all ShareAcknowledge response fields, including the v2 lock timeout.
/// AcquisitionLockTimeoutMs is ignorable on v0/v1 and omitted there.
#[expect(
    clippy::too_many_arguments,
    reason = "Acknowledgement response fields are a single wire body"
)]
pub fn encode_share_acknowledge_topics_response_with_lock_timeout(
    buf: &mut BytesMut,
    version: i16,
    error_code: i16,
    topics: &[ShareAcknowledgeResponseTopic],
    endpoints: &[NodeEndpoint],
    throttle_time_ms: i32,
    error_message: Option<&str>,
    acquisition_lock_timeout_ms: i32,
) -> crate::error::Result<()> {
    let flexible = share_acknowledge_flexible(version)?;
    buf.put_i32(throttle_time_ms);
    buf.put_i16(error_code);
    buf::put_string(buf, flexible, error_message)?;
    if version >= 2 {
        buf.put_i32(acquisition_lock_timeout_ms);
    }
    buf::put_array_len(buf, flexible, Some(topics.len()))?;
    for t in topics {
        buf.extend_from_slice(&t.topic_id);
        buf::put_array_len(buf, flexible, Some(t.partitions.len()))?;
        for part in &t.partitions {
            write_share_ack_partition(buf, flexible, part)?;
        }
        if flexible {
            buf::put_empty_tagged_fields(buf);
        }
    }
    crate::protocol::api::put_compact_node_endpoints(buf, endpoints)?;
    if flexible {
        buf::put_empty_tagged_fields(buf);
    }
    Ok(())
}

fn write_share_ack_partition(
    buf: &mut BytesMut,
    flexible: bool,
    part: &ShareAcknowledgeResponsePartition,
) -> Result<()> {
    buf.put_i32(part.partition);
    buf.put_i16(part.error_code);
    buf::put_string(buf, flexible, part.error_message.as_deref())?;
    encode_leader(buf, part.current_leader_id, part.current_leader_epoch);
    if flexible {
        buf::put_empty_tagged_fields(buf);
    }
    Ok(())
}

/// Decode a ShareAcknowledge response (`version` 0–2): error code.
///
/// Does not fail on a non-zero top-level ErrorCode. Topic/partition
/// bodies are decoded and discarded. For those, use
/// [`decode_share_acknowledge_topics_response`].
pub fn decode_share_acknowledge_response<B: Buf>(buf: &mut B, version: i16) -> Result<i16> {
    let (error_code, ..) = decode_share_acknowledge_topics_response(buf, version)?;
    Ok(error_code)
}

/// Decode a ShareAcknowledge response (`version` 0–2):
/// `(error_code, topics, node_endpoints, throttle_time_ms, error_message)`.
///
/// Does not fail on a non-zero top-level or partition ErrorCode; callers
/// decide. ThrottleTimeMs is JSON `0+` (always on the wire). Top-level
/// ErrorMessage is JSON `0+` (nullable compact STRING). Partition
/// ErrorMessage is JSON `0+` (nullable compact STRING). CurrentLeader is
/// JSON `0+` (untagged nested `LeaderIdAndEpoch`). NodeEndpoints is JSON
/// `0+` (untagged compact array).
#[expect(
    clippy::type_complexity,
    reason = "ShareAcknowledge response decode returns error, topics, node endpoints, throttle, and top-level ErrorMessage together"
)]
pub fn decode_share_acknowledge_topics_response<B: Buf>(
    buf: &mut B,
    version: i16,
) -> Result<(
    i16,
    Vec<ShareAcknowledgeResponseTopic>,
    Vec<NodeEndpoint>,
    i32,
    Option<String>,
)> {
    let (code, topics, endpoints, throttle, message, _) =
        decode_share_acknowledge_topics_response_with_lock_timeout(buf, version)?;
    Ok((code, topics, endpoints, throttle, message))
}

/// Decode all ShareAcknowledge fields, including AcquisitionLockTimeoutMs.
/// The lock timeout is present on v2 and defaults to 0 on older versions.
#[expect(
    clippy::type_complexity,
    reason = "Preserves the existing response tuple plus the v2 lock timeout"
)]
pub fn decode_share_acknowledge_topics_response_with_lock_timeout<B: Buf>(
    buf: &mut B,
    version: i16,
) -> Result<(
    i16,
    Vec<ShareAcknowledgeResponseTopic>,
    Vec<NodeEndpoint>,
    i32,
    Option<String>,
    i32,
)> {
    let flexible = share_acknowledge_flexible(version)?;
    let throttle_time_ms = buf::get_i32(buf)?;
    let error_code = buf::get_i16(buf)?;
    let error_message = buf::get_string(buf, flexible)?;
    let acquisition_lock_timeout_ms = if version >= 2 { buf::get_i32(buf)? } else { 0 };
    let n = buf::get_array_len(buf, flexible)?.unwrap_or(0);
    let mut topics = Vec::with_capacity(n);
    for _ in 0..n {
        let topic_id = buf::get_uuid(buf)?;
        let pn = buf::get_array_len(buf, flexible)?.unwrap_or(0);
        let mut partitions = Vec::with_capacity(pn);
        for _ in 0..pn {
            let partition = buf::get_i32(buf)?;
            let part_error = buf::get_i16(buf)?;
            let error_message = buf::get_string(buf, flexible)?;
            let (current_leader_id, current_leader_epoch) = decode_leader(buf)?;
            if flexible {
                buf::skip_tagged_fields(buf)?;
            }
            partitions.push(ShareAcknowledgeResponsePartition {
                partition,
                error_code: part_error,
                error_message,
                current_leader_id,
                current_leader_epoch,
            });
        }
        if flexible {
            buf::skip_tagged_fields(buf)?;
        }
        topics.push(ShareAcknowledgeResponseTopic {
            topic_id,
            partitions,
        });
    }
    let endpoints = crate::protocol::api::get_compact_node_endpoints(buf)?;
    if flexible {
        buf::skip_tagged_fields(buf)?;
    }
    Ok((
        error_code,
        topics,
        endpoints,
        throttle_time_ms,
        error_message,
        acquisition_lock_timeout_ms,
    ))
}

#[cfg(test)]
mod tests;
