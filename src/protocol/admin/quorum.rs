//! DescribeQuorum codec.

use std::collections::HashMap;

use bytes::{Buf, BufMut, BytesMut};

use crate::error::{Error, Result};
use crate::protocol::buf;

/// DescribeQuorum `ReplicaState` timestamp for "unknown" (JSON default
/// `-1`): the leader's own `LastFetchTimestamp`, and any voter/observer
/// whose fetch or catch-up time the leader has not observed (KIP-836).
pub const DESCRIBE_QUORUM_UNKNOWN_TIMESTAMP: i64 = -1;

/// One topic's partitions in a DescribeQuorum request.
///
/// Java `DescribeQuorumRequestData.TopicData` (`TopicName` then
/// `Partitions`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DescribeQuorumTopic {
    /// Topic name.
    pub topic: String,
    /// Partitions of this topic to describe.
    pub partitions: Vec<i32>,
}

impl DescribeQuorumTopic {
    /// Topic plus partitions.
    #[must_use]
    pub fn new(topic: impl Into<String>, partitions: Vec<i32>) -> Self {
        Self {
            topic: topic.into(),
            partitions,
        }
    }
}

/// DescribeQuorum request body (api 55, KIP-595).
///
/// Java `DescribeQuorumRequestData` (`Topics`). The request is unchanged
/// across v0–v2 and is always flexible (`flexibleVersions: "0+"`), so the
/// same topic set encodes to identical bytes on every version.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DescribeQuorumRequest {
    /// Topics to describe.
    pub topics: Vec<DescribeQuorumTopic>,
}

impl DescribeQuorumRequest {
    /// Java `DescribeQuorumRequest.singletonRequest`.
    #[must_use]
    pub fn singleton(topic: impl Into<String>, partition: i32) -> Self {
        Self {
            topics: vec![DescribeQuorumTopic::new(topic, vec![partition])],
        }
    }

    /// Java `DescribeQuorumRequest.getErrorResponse`.
    ///
    /// `getErrorResponse` ignores its throttle argument (the response has
    /// no throttle field) and returns
    /// `getTopLevelErrorResponse(Errors.forException(...))`: the error is
    /// top-level only, with empty topics and nodes. Below v2 the
    /// `ErrorMessage` is omitted from the wire even when `error_message`
    /// is set; decode fills `None`.
    pub fn error_response(
        buf: &mut BytesMut,
        version: i16,
        error_code: i16,
        error_message: Option<&str>,
    ) -> crate::error::Result<()> {
        encode_describe_quorum_top_level_error(buf, version, error_code, error_message)
    }

    /// Java `DescribeQuorumRequest.getPartitionLevelErrorResponse`.
    ///
    /// Each request topic name and partition id is written from the
    /// caller. Every partition entry carries `error_code` with
    /// `error_message`, and leader/epoch/watermark stay at the Java
    /// fresh-object zeros with empty voter/observer lists (verified
    /// against the pinned 4.1.0 class). The top-level code stays `0`;
    /// the top-level message is the Java ignorable-field empty-string
    /// default, which encodes as an empty (not null) string on v2+.
    /// Below v2 the messages are omitted from the wire; decode fills
    /// `None`.
    pub fn partition_error_response(
        buf: &mut BytesMut,
        version: i16,
        topics: &[DescribeQuorumTopic],
        error_code: i16,
        error_message: Option<&str>,
    ) -> crate::error::Result<()> {
        encode_describe_quorum_partition_errors(buf, version, topics, error_code, error_message)
    }
}

/// One voter's or observer's replication state.
///
/// Java `DescribeQuorumResponseData.ReplicaState` (`ReplicaId`,
/// `ReplicaDirectoryId` on v2+, `LogEndOffset`, `LastFetchTimestamp` and
/// `LastCaughtUpTimestamp` on v1+).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DescribeQuorumReplicaState {
    /// Replica broker id.
    pub replica_id: i32,
    /// Replica directory id (KIP-853). v2+ on the wire; decode fills zero.
    pub replica_directory_id: [u8; 16],
    /// Last known log end offset of the replica (`-1` if unknown).
    pub log_end_offset: i64,
    /// Leader wall-clock time of the replica's last fetch (KIP-836). v1+
    /// on the wire; [`DESCRIBE_QUORUM_UNKNOWN_TIMESTAMP`] when the replica
    /// is the leader or the time is unknown.
    pub last_fetch_timestamp: i64,
    /// Leader wall-clock append time of the offset of the replica's most
    /// recent fetch (KIP-836). v1+ on the wire; same unknown sentinel.
    pub last_caught_up_timestamp: i64,
}

/// One partition's quorum description.
///
/// Java `DescribeQuorumResponseData.PartitionData` (`PartitionIndex`,
/// `ErrorCode`, `ErrorMessage` on v2+, `LeaderId`, `LeaderEpoch`,
/// `HighWatermark`, `CurrentVoters`, `Observers`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DescribeQuorumPartition {
    /// Partition id.
    pub partition_index: i32,
    /// Per-partition error code (`0` is success).
    pub error_code: i16,
    /// Broker error message, when present. v2+ on the wire.
    pub error_message: Option<String>,
    /// Current leader id, or `-1` when the leader is unknown.
    pub leader_id: i32,
    /// Latest known leader epoch.
    pub leader_epoch: i32,
    /// Partition high watermark.
    pub high_watermark: i64,
    /// Current voters of the partition.
    pub current_voters: Vec<DescribeQuorumReplicaState>,
    /// Observers of the partition.
    pub observers: Vec<DescribeQuorumReplicaState>,
}

/// One topic's quorum descriptions.
///
/// Java `DescribeQuorumResponseData.TopicData` (`TopicName` then
/// `Partitions`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DescribeQuorumResult {
    /// Topic name.
    pub topic: String,
    /// Quorum description for each partition.
    pub partitions: Vec<DescribeQuorumPartition>,
}

/// One listener of a quorum node.
///
/// Java `DescribeQuorumResponseData.Listener` (`Name`, `Host`, `Port`).
/// v2+ on the wire (KIP-853).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DescribeQuorumListener {
    /// Listener name.
    pub name: String,
    /// Listener hostname.
    pub host: String,
    /// Listener port (`UINT16` on the wire).
    pub port: u16,
}

/// One node in the quorum.
///
/// Java `DescribeQuorumResponseData.Node` (`NodeId`, `Listeners`). v2+ on
/// the wire (KIP-853).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DescribeQuorumNode {
    /// Node id.
    pub node_id: i32,
    /// Node listeners.
    pub listeners: Vec<DescribeQuorumListener>,
}

/// DescribeQuorum response body (api 55, KIP-595).
///
/// Java `DescribeQuorumResponseData` (`ErrorCode`, `ErrorMessage` on v2+,
/// `Topics`, `Nodes` on v2+). v1 adds the `ReplicaState` fetch/catch-up
/// timestamps (KIP-836); v2 adds the error messages, `Nodes` and
/// `ReplicaDirectoryId` (KIP-853). There is no throttle field: Java
/// `throttleTimeMs()` is constant `0` and `maybeSetThrottleTimeMs` is a
/// no-op (verified by decompiling the pinned 4.1.0 class).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DescribeQuorumResponse {
    /// Top-level error code (`0` is success).
    pub error_code: i16,
    /// Top-level error message, when present. v2+ on the wire.
    pub error_message: Option<String>,
    /// Quorum descriptions per topic.
    pub topics: Vec<DescribeQuorumResult>,
    /// Nodes in the quorum. v2+ on the wire.
    pub nodes: Vec<DescribeQuorumNode>,
}

impl DescribeQuorumResponse {
    /// Construct [`Self`].
    #[must_use]
    pub fn new(
        error_code: i16,
        error_message: Option<String>,
        topics: Vec<DescribeQuorumResult>,
        nodes: Vec<DescribeQuorumNode>,
    ) -> Self {
        Self {
            error_code,
            error_message,
            topics,
            nodes,
        }
    }

    /// Top-level error code (`0` is success).
    #[must_use]
    pub fn error_code(&self) -> i16 {
        self.error_code
    }

    /// Java `AbstractResponse.shouldClientThrottle` default (constant
    /// `false`; `DescribeQuorumResponse` does not override it because the
    /// response carries no throttle time).
    #[must_use]
    pub const fn should_client_throttle(_version: i16) -> bool {
        false
    }

    /// Java `DescribeQuorumResponse.errorCounts`.
    ///
    /// The top-level code is always counted once (even `NONE`), plus one
    /// count per per-partition error code.
    #[must_use]
    pub fn error_counts(&self) -> HashMap<i16, i32> {
        let mut counts = HashMap::new();
        let count = counts.entry(self.error_code).or_insert(0);
        *count += 1;
        for topic in &self.topics {
            for partition in &topic.partitions {
                let count = counts.entry(partition.error_code).or_insert(0);
                *count += 1;
            }
        }
        counts
    }
}

const QUORUM_BODY_BYTES: usize = 1024 * 1024;

#[derive(Default)]
struct QuorumBudget {
    strings: usize,
    elements: usize,
    tags: usize,
    tag_bytes: usize,
    decoded: usize,
    encoded: usize,
}

impl QuorumBudget {
    fn charge(used: &mut usize, amount: usize, limit: usize) -> Result<()> {
        let next = used
            .checked_add(amount)
            .filter(|next| *next <= limit)
            .ok_or_else(|| Error::protocol("DescribeQuorum admission limit exceeded"))?;
        *used = next;
        Ok(())
    }
    fn fixed(&mut self, bytes: usize) -> Result<()> {
        Self::charge(&mut self.encoded, bytes, QUORUM_BODY_BYTES)
    }
    fn array_len<T>(&mut self, count: usize) -> Result<()> {
        if count > 8192 {
            return Err(Error::protocol(
                "DescribeQuorum array exceeds 8192 elements",
            ));
        }
        Self::charge(&mut self.elements, count, 32768)?;
        Self::charge(
            &mut self.decoded,
            count
                .checked_mul(std::mem::size_of::<T>())
                .ok_or_else(|| Error::protocol("DescribeQuorum reservation overflow"))?,
            4 * QUORUM_BODY_BYTES,
        )?;
        self.fixed(buf::usize_from_i32(buf::size_of_unsigned_varint(
            buf::i32_from_usize(count + 1)?,
        ))?)
    }
    fn string_len(&mut self, length: usize) -> Result<()> {
        if length > i16::MAX as usize {
            return Err(Error::protocol("DescribeQuorum string exceeds 32767 bytes"));
        }
        Self::charge(&mut self.strings, length, QUORUM_BODY_BYTES)?;
        Self::charge(&mut self.decoded, length, 4 * QUORUM_BODY_BYTES)?;
        self.fixed(
            length
                + buf::usize_from_i32(buf::size_of_unsigned_varint(buf::i32_from_usize(
                    length + 1,
                )?))?,
        )
    }
    fn optional_string(&mut self, value: Option<&str>) -> Result<()> {
        match value {
            Some(value) => self.string_len(value.len()),
            None => self.fixed(1),
        }
    }
    fn array<T, B: Buf>(&mut self, input: &mut B) -> Result<(usize, Vec<T>)> {
        let count = buf::get_array_len(input, true)?
            .ok_or_else(|| Error::protocol("DescribeQuorum array is not nullable"))?;
        self.array_len::<T>(count)?;
        if count > input.remaining() {
            return Err(Error::protocol("truncated DescribeQuorum array"));
        }
        let mut values = Vec::new();
        values
            .try_reserve_exact(count)
            .map_err(|_| Error::protocol("DescribeQuorum reservation failed"))?;
        Ok((count, values))
    }
    fn string<B: Buf>(&mut self, input: &mut B, nullable: bool) -> Result<Option<String>> {
        let count = buf::get_unsigned_varint(input)?;
        if count == 0 {
            return if nullable {
                Ok(None)
            } else {
                Err(Error::protocol("DescribeQuorum string is not nullable"))
            };
        }
        let length = buf::usize_from_u32(count - 1)?;
        self.string_len(length)?;
        buf::need(input, length)?;
        let mut bytes = Vec::new();
        bytes
            .try_reserve_exact(length)
            .map_err(|_| Error::protocol("DescribeQuorum string reservation failed"))?;
        bytes.resize(length, 0);
        input.copy_to_slice(&mut bytes);
        String::from_utf8(bytes)
            .map(Some)
            .map_err(|_| Error::protocol("invalid DescribeQuorum UTF8"))
    }
    fn skip_tags<B: Buf>(&mut self, input: &mut B) -> Result<()> {
        let count = buf::usize_from_u32(buf::get_unsigned_varint(input)?)?;
        if count > 64 {
            return Err(Error::protocol("DescribeQuorum tag count exceeds 64"));
        }
        Self::charge(&mut self.tags, count, 1024)?;
        let mut previous = None;
        for _ in 0..count {
            let tag = buf::get_unsigned_varint(input)?;
            if previous.is_some_and(|previous| tag <= previous) {
                return Err(Error::protocol(
                    "DescribeQuorum tags must be ascending and unique",
                ));
            }
            previous = Some(tag);
            let length = buf::usize_from_u32(buf::get_unsigned_varint(input)?)?;
            Self::charge(&mut self.tag_bytes, length, 64 * 1024)?;
            buf::need(input, length)?;
            input.advance(length);
        }
        Ok(())
    }
    fn begin<B: Buf>(input: &B) -> Result<Self> {
        if input.remaining() > QUORUM_BODY_BYTES {
            return Err(Error::protocol("DescribeQuorum body exceeds 1MiB"));
        }
        Ok(Self::default())
    }
    fn finish<B: Buf>(input: &B) -> Result<()> {
        if input.has_remaining() {
            return Err(Error::protocol("trailing DescribeQuorum body bytes"));
        }
        Ok(())
    }
}

fn quorum_topics_budget(topics: &[DescribeQuorumTopic]) -> Result<()> {
    let mut budget = QuorumBudget::default();
    budget.array_len::<DescribeQuorumTopic>(topics.len())?;
    for topic in topics {
        budget.string_len(topic.topic.len())?;
        let partitions = &topic.partitions;
        budget.array_len::<i32>(partitions.len())?;
        budget.fixed(partitions.len().saturating_mul(5).saturating_add(1))?;
    }
    budget.fixed(1)
}

fn quorum_response_budget(version: i16, response: &DescribeQuorumResponse) -> Result<()> {
    let mut budget = QuorumBudget::default();
    if version < 2 && !response.nodes.is_empty() {
        return Err(Error::Unsupported(
            "DescribeQuorum nodes require version 2".into(),
        ));
    }
    budget.fixed(2)?;
    if version >= 2 {
        budget.optional_string(response.error_message.as_deref())?;
    }
    budget.array_len::<DescribeQuorumResult>(response.topics.len())?;
    for topic in &response.topics {
        budget.string_len(topic.topic.len())?;
        budget.array_len::<DescribeQuorumPartition>(topic.partitions.len())?;
        for partition in &topic.partitions {
            budget.fixed(22)?;
            if version >= 2 {
                budget.optional_string(partition.error_message.as_deref())?;
            }
            for replicas in [&partition.current_voters, &partition.observers] {
                if version < 2
                    && replicas
                        .iter()
                        .any(|replica| replica.replica_directory_id != [0; 16])
                {
                    return Err(Error::Unsupported(
                        "DescribeQuorum replica directory IDs require version 2".into(),
                    ));
                }
                budget.array_len::<DescribeQuorumReplicaState>(replicas.len())?;
                budget.fixed(
                    replicas.len()
                        * (13
                            + if version >= 1 { 16 } else { 0 }
                            + if version >= 2 { 16 } else { 0 }),
                )?;
            }
            budget.fixed(1)?;
        }
        budget.fixed(1)?;
    }
    if version >= 2 {
        budget.array_len::<DescribeQuorumNode>(response.nodes.len())?;
        for node in &response.nodes {
            budget.fixed(4)?;
            budget.array_len::<DescribeQuorumListener>(node.listeners.len())?;
            for listener in &node.listeners {
                budget.string_len(listener.name.len())?;
                budget.string_len(listener.host.len())?;
                budget.fixed(3)?;
            }
            budget.fixed(1)?;
        }
    }
    budget.fixed(1)
}

/// `true` when DescribeQuorum `version` is flexible.
///
/// All versions are flexible (Apache JSON `validVersions: "0-2"`,
/// `flexibleVersions: "0+"`; identical in Kafka 3.9.1 and 4.1.0). The
/// request is unchanged across versions; v1 adds the `ReplicaState`
/// fetch/catch-up timestamps (KIP-836) and v2 adds the error messages,
/// `Nodes` and `ReplicaDirectoryId` (KIP-853). v3+ is not spoken.
fn describe_quorum_flexible(version: i16) -> Result<bool> {
    match version {
        0..=2 => Ok(true),
        other => Err(Error::protocol(format!(
            "DescribeQuorum version {other} is not implemented"
        ))),
    }
}

/// Encode a DescribeQuorum request (v0–2).
///
/// The request is unchanged across versions: compact strings/arrays plus
/// tagged fields at every level on all versions.
pub fn encode_describe_quorum_request(
    buf: &mut BytesMut,
    version: i16,
    req: &DescribeQuorumRequest,
) -> crate::error::Result<()> {
    let topics = &req.topics;
    let flexible = describe_quorum_flexible(version)?;
    quorum_topics_budget(topics)?;
    buf::put_array_len(buf, flexible, Some(topics.len()))?;
    for topic in topics {
        buf::put_string(buf, flexible, Some(&topic.topic))?;
        let partitions = &topic.partitions;
        buf::put_array_len(buf, flexible, Some(partitions.len()))?;
        for partition in partitions {
            buf.put_i32(*partition);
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

/// Decode a DescribeQuorum request (v0–2).
///
/// Local limits: 1MiB body, 32767 bytes per string, 8192 elements per array,
/// 32768 elements and 1MiB copied strings across the body. Requested vector
/// slots and copied strings total at most 4MiB. Unknown tags are skipped: at
/// most 64 per structure, 1024 total, and 64KiB total payload. Required fields
/// reject nulls; tags must be ordered and unique; trailing bytes are rejected.
///
/// Always flexible; see [`encode_describe_quorum_request`].
pub fn decode_describe_quorum_request<B: Buf>(
    buf: &mut B,
    version: i16,
) -> Result<DescribeQuorumRequest> {
    let flexible = describe_quorum_flexible(version)?;
    let mut budget = QuorumBudget::begin(buf)?;
    let (n, mut topics) = budget.array::<DescribeQuorumTopic, _>(buf)?;
    for _ in 0..n {
        let topic = budget.string(buf, false)?.unwrap_or_default();
        let (pn, mut partitions) = budget.array::<i32, _>(buf)?;
        for _ in 0..pn {
            partitions.push(buf::get_i32(buf)?);
            if flexible {
                budget.skip_tags(buf)?;
            }
        }
        if flexible {
            budget.skip_tags(buf)?;
        }
        topics.push(DescribeQuorumTopic { topic, partitions });
    }
    if flexible {
        budget.skip_tags(buf)?;
    }
    QuorumBudget::finish(buf)?;
    Ok(DescribeQuorumRequest { topics })
}

/// Encode one `CurrentVoters`/`Observers` replica list.
fn encode_describe_quorum_replicas(
    buf: &mut BytesMut,
    version: i16,
    flexible: bool,
    replicas: &[DescribeQuorumReplicaState],
) -> crate::error::Result<()> {
    buf::put_array_len(buf, flexible, Some(replicas.len()))?;
    for replica in replicas {
        buf.put_i32(replica.replica_id);
        if version >= 2 {
            buf.extend_from_slice(&replica.replica_directory_id);
        }
        buf.put_i64(replica.log_end_offset);
        if version >= 1 {
            buf.put_i64(replica.last_fetch_timestamp);
            buf.put_i64(replica.last_caught_up_timestamp);
        }
        if flexible {
            buf::put_empty_tagged_fields(buf);
        }
    }
    Ok(())
}

/// Decode one `CurrentVoters`/`Observers` replica list.
///
/// Below v1 the timestamps are absent; decode fills
/// [`DESCRIBE_QUORUM_UNKNOWN_TIMESTAMP`]. Below v2 the directory id is
/// absent; decode fills zero.
fn decode_describe_quorum_replicas<B: Buf>(
    buf: &mut B,
    version: i16,
    flexible: bool,
    budget: &mut QuorumBudget,
) -> Result<Vec<DescribeQuorumReplicaState>> {
    let (n, mut replicas) = budget.array::<DescribeQuorumReplicaState, _>(buf)?;
    for _ in 0..n {
        let replica_id = buf::get_i32(buf)?;
        let replica_directory_id = if version >= 2 {
            buf::get_uuid(buf)?
        } else {
            [0u8; 16]
        };
        let log_end_offset = buf::get_i64(buf)?;
        let (last_fetch_timestamp, last_caught_up_timestamp) = if version >= 1 {
            (buf::get_i64(buf)?, buf::get_i64(buf)?)
        } else {
            (
                DESCRIBE_QUORUM_UNKNOWN_TIMESTAMP,
                DESCRIBE_QUORUM_UNKNOWN_TIMESTAMP,
            )
        };
        if flexible {
            budget.skip_tags(buf)?;
        }
        replicas.push(DescribeQuorumReplicaState {
            replica_id,
            replica_directory_id,
            log_end_offset,
            last_fetch_timestamp,
            last_caught_up_timestamp,
        });
    }
    Ok(replicas)
}

/// Encode a DescribeQuorum response (v0–2).
///
/// Checks the complete model before appending bytes. Nonempty nodes and
/// nonzero replica directory IDs require v2, as in the Apache SDK. Older
/// versions omit error messages and timestamps when those fields are absent.
///
/// Below v2 the top-level and per-partition `ErrorMessage` fields, the
/// `ReplicaDirectoryId` values and `Nodes` are omitted even when set;
/// decode fills `None`/zero/empty. Below v1 the `ReplicaState`
/// timestamps are omitted; decode fills
/// [`DESCRIBE_QUORUM_UNKNOWN_TIMESTAMP`].
pub fn encode_describe_quorum_response(
    buf: &mut BytesMut,
    version: i16,
    resp: &DescribeQuorumResponse,
) -> crate::error::Result<()> {
    let flexible = describe_quorum_flexible(version)?;
    quorum_response_budget(version, resp)?;
    buf.put_i16(resp.error_code);
    if version >= 2 {
        buf::put_string(buf, flexible, resp.error_message.as_deref())?;
    }
    buf::put_array_len(buf, flexible, Some(resp.topics.len()))?;
    for topic in &resp.topics {
        buf::put_string(buf, flexible, Some(&topic.topic))?;
        buf::put_array_len(buf, flexible, Some(topic.partitions.len()))?;
        for partition in &topic.partitions {
            buf.put_i32(partition.partition_index);
            buf.put_i16(partition.error_code);
            if version >= 2 {
                buf::put_string(buf, flexible, partition.error_message.as_deref())?;
            }
            buf.put_i32(partition.leader_id);
            buf.put_i32(partition.leader_epoch);
            buf.put_i64(partition.high_watermark);
            encode_describe_quorum_replicas(buf, version, flexible, &partition.current_voters)?;
            encode_describe_quorum_replicas(buf, version, flexible, &partition.observers)?;
            if flexible {
                buf::put_empty_tagged_fields(buf);
            }
        }
        if flexible {
            buf::put_empty_tagged_fields(buf);
        }
    }
    if version >= 2 {
        buf::put_array_len(buf, flexible, Some(resp.nodes.len()))?;
        for node in &resp.nodes {
            buf.put_i32(node.node_id);
            buf::put_array_len(buf, flexible, Some(node.listeners.len()))?;
            for listener in &node.listeners {
                buf::put_string(buf, flexible, Some(&listener.name))?;
                buf::put_string(buf, flexible, Some(&listener.host))?;
                buf.put_u16(listener.port);
                if flexible {
                    buf::put_empty_tagged_fields(buf);
                }
            }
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

/// DescribeQuorum partition-error body written from the request topics.
///
/// The bytes match a response whose top-level error is `0`, whose
/// top-level message is empty on v2+, and whose partitions carry
/// `error_code` with empty voter and observer lists.
fn encode_describe_quorum_partition_errors(
    buf: &mut BytesMut,
    version: i16,
    topics: &[DescribeQuorumTopic],
    error_code: i16,
    error_message: Option<&str>,
) -> crate::error::Result<()> {
    let flexible = describe_quorum_flexible(version)?;
    let mut budget = QuorumBudget::default();
    budget.fixed(2)?;
    if version >= 2 {
        budget.string_len(0)?;
    }
    budget.array_len::<DescribeQuorumResult>(topics.len())?;
    for topic in topics {
        budget.string_len(topic.topic.len())?;
        budget.array_len::<DescribeQuorumPartition>(topic.partitions.len())?;
        for _ in &topic.partitions {
            budget.fixed(25)?;
            if version >= 2 {
                budget.optional_string(error_message)?;
            }
        }
        budget.fixed(1)?;
    }
    budget.fixed(if version >= 2 { 2 } else { 1 })?;
    let mut response_budget = QuorumBudget::default();
    response_budget.fixed(2)?;
    if version >= 2 {
        response_budget.optional_string(Some(""))?;
    }
    response_budget.array_len::<DescribeQuorumResult>(topics.len())?;
    for topic in topics {
        response_budget.string_len(topic.topic.len())?;
        response_budget.array_len::<DescribeQuorumPartition>(topic.partitions.len())?;
        for _ in &topic.partitions {
            response_budget.fixed(22)?;
            if version >= 2 {
                response_budget.optional_string(error_message)?;
            }
            response_budget.array_len::<DescribeQuorumReplicaState>(0)?;
            response_budget.fixed(0)?;
            response_budget.array_len::<DescribeQuorumReplicaState>(0)?;
            response_budget.fixed(0)?;
            response_budget.fixed(1)?;
        }
        response_budget.fixed(1)?;
    }
    if version >= 2 {
        response_budget.array_len::<DescribeQuorumNode>(0)?;
    }
    response_budget.fixed(1)?;
    buf.put_i16(0);
    if version >= 2 {
        buf::put_string(buf, flexible, Some(""))?;
    }
    buf::put_array_len(buf, flexible, Some(topics.len()))?;
    for topic in topics {
        buf::put_string(buf, flexible, Some(&topic.topic))?;
        buf::put_array_len(buf, flexible, Some(topic.partitions.len()))?;
        for partition_index in &topic.partitions {
            buf.put_i32(*partition_index);
            buf.put_i16(error_code);
            if version >= 2 {
                buf::put_string(buf, flexible, error_message)?;
            }
            buf.put_i32(0);
            buf.put_i32(0);
            buf.put_i64(0);
            encode_describe_quorum_replicas(buf, version, flexible, &[])?;
            encode_describe_quorum_replicas(buf, version, flexible, &[])?;
            if flexible {
                buf::put_empty_tagged_fields(buf);
            }
        }
        if flexible {
            buf::put_empty_tagged_fields(buf);
        }
    }
    if version >= 2 {
        buf::put_array_len(buf, flexible, Some(0))?;
    }
    if flexible {
        buf::put_empty_tagged_fields(buf);
    }
    Ok(())
}

/// DescribeQuorum top-level error written from the caller's message.
///
/// Topics and nodes stay empty. Below v2 the message is omitted.
fn encode_describe_quorum_top_level_error(
    buf: &mut BytesMut,
    version: i16,
    error_code: i16,
    error_message: Option<&str>,
) -> crate::error::Result<()> {
    let flexible = describe_quorum_flexible(version)?;
    if version >= 2 {
        QuorumBudget::default().optional_string(error_message)?;
    }
    let mut budget = QuorumBudget::default();
    budget.fixed(2)?;
    if version >= 2 {
        budget.optional_string(error_message)?;
    }
    budget.array_len::<DescribeQuorumResult>(0)?;
    if version >= 2 {
        budget.array_len::<DescribeQuorumNode>(0)?;
    }
    budget.fixed(1)?;
    buf.put_i16(error_code);
    if version >= 2 {
        buf::put_string(buf, flexible, error_message)?;
    }
    buf::put_array_len(buf, flexible, Some(0))?;
    if version >= 2 {
        buf::put_array_len(buf, flexible, Some(0))?;
    }
    if flexible {
        buf::put_empty_tagged_fields(buf);
    }
    Ok(())
}

/// Decode a DescribeQuorum response (v0–2).
///
/// Uses the same local limits as [`decode_describe_quorum_request`].
///
/// Below v2 the error messages, directory ids and nodes are absent; decode
/// fills `None`/zero/empty. Below v1 the timestamps are absent; decode
/// fills [`DESCRIBE_QUORUM_UNKNOWN_TIMESTAMP`].
pub fn decode_describe_quorum_response<B: Buf>(
    buf: &mut B,
    version: i16,
) -> Result<DescribeQuorumResponse> {
    let flexible = describe_quorum_flexible(version)?;
    let mut budget = QuorumBudget::begin(buf)?;
    let error_code = buf::get_i16(buf)?;
    let error_message = if version >= 2 {
        budget.string(buf, true)?
    } else {
        None
    };
    let (n, mut topics) = budget.array::<DescribeQuorumResult, _>(buf)?;
    for _ in 0..n {
        let topic = budget.string(buf, false)?.unwrap_or_default();
        let (pn, mut partitions) = budget.array::<DescribeQuorumPartition, _>(buf)?;
        for _ in 0..pn {
            let partition_index = buf::get_i32(buf)?;
            let partition_error_code = buf::get_i16(buf)?;
            let partition_error_message = if version >= 2 {
                budget.string(buf, true)?
            } else {
                None
            };
            let leader_id = buf::get_i32(buf)?;
            let leader_epoch = buf::get_i32(buf)?;
            let high_watermark = buf::get_i64(buf)?;
            let current_voters =
                decode_describe_quorum_replicas(buf, version, flexible, &mut budget)?;
            let observers = decode_describe_quorum_replicas(buf, version, flexible, &mut budget)?;
            if flexible {
                budget.skip_tags(buf)?;
            }
            partitions.push(DescribeQuorumPartition {
                partition_index,
                error_code: partition_error_code,
                error_message: partition_error_message,
                leader_id,
                leader_epoch,
                high_watermark,
                current_voters,
                observers,
            });
        }
        if flexible {
            budget.skip_tags(buf)?;
        }
        topics.push(DescribeQuorumResult { topic, partitions });
    }
    let nodes = if version >= 2 {
        let (nn, mut nodes) = budget.array::<DescribeQuorumNode, _>(buf)?;
        for _ in 0..nn {
            let node_id = buf::get_i32(buf)?;
            let (ln, mut listeners) = budget.array::<DescribeQuorumListener, _>(buf)?;
            for _ in 0..ln {
                let name = budget.string(buf, false)?.unwrap_or_default();
                let host = budget.string(buf, false)?.unwrap_or_default();
                buf::need(buf, 2)?;
                let port = buf.get_u16();
                if flexible {
                    budget.skip_tags(buf)?;
                }
                listeners.push(DescribeQuorumListener { name, host, port });
            }
            if flexible {
                budget.skip_tags(buf)?;
            }
            nodes.push(DescribeQuorumNode { node_id, listeners });
        }
        nodes
    } else {
        Vec::new()
    };
    if flexible {
        budget.skip_tags(buf)?;
    }
    QuorumBudget::finish(buf)?;
    Ok(DescribeQuorumResponse {
        error_code,
        error_message,
        topics,
        nodes,
    })
}

#[cfg(test)]
mod tests;
