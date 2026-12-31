//! DescribeTopicPartitions codec.

use std::collections::HashMap;
use std::fmt;

use bytes::{Buf, BufMut, BytesMut};

use super::cluster::Node;
use super::consumer_groups::AUTHORIZED_OPERATIONS_OMITTED;
use crate::error::Result;
use crate::protocol::buf;

/// Cursor for DescribeTopicPartitions (api 75) pagination.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TopicPartitionCursor {
    /// Topic name.
    pub topic_name: String,
    /// Partition index.
    pub partition_index: i32,
}

impl TopicPartitionCursor {
    /// Construct [`Self`].
    pub fn new(topic_name: impl Into<String>, partition_index: i32) -> Self {
        Self {
            topic_name: topic_name.into(),
            partition_index,
        }
    }
}

/// One partition in a DescribeTopicPartitions (api 75) v0 response.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DescribedTopicPartition {
    /// Kafka error code (`0` is success).
    pub error_code: i16,
    /// Partition index.
    pub partition_index: i32,
    /// Leader broker id, or `-1`.
    pub leader_id: i32,
    /// Leader epoch, or `-1`.
    pub leader_epoch: i32,
    /// Replica broker ids.
    pub replica_nodes: Vec<i32>,
    /// In-sync replica broker ids.
    pub isr_nodes: Vec<i32>,
    /// Eligible leader replicas (KIP-966), when present.
    pub eligible_leader_replicas: Option<Vec<i32>>,
    /// Last known eligible leader replicas, when present.
    pub last_known_elr: Option<Vec<i32>>,
    /// Offline replica broker ids.
    pub offline_replicas: Vec<i32>,
}

impl DescribedTopicPartition {
    /// Construct [`Self`].
    pub fn new(error_code: i16) -> Self {
        Self {
            error_code,
            partition_index: 0,
            leader_id: 0,
            leader_epoch: -1,
            replica_nodes: Vec::new(),
            isr_nodes: Vec::new(),
            eligible_leader_replicas: None,
            last_known_elr: None,
            offline_replicas: Vec::new(),
        }
    }
}

/// One topic in a DescribeTopicPartitions (api 75) v0 response.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DescribedTopicPartitions {
    /// Kafka error code (`0` is success).
    pub error_code: i16,
    /// Topic, resource, group, or feature name.
    pub name: Option<String>,
    /// Topic id (UUID), or zeros.
    pub topic_id: [u8; 16],
    /// When true, this is an internal topic.
    pub is_internal: bool,
    /// Partitions in this topic.
    pub partitions: Vec<DescribedTopicPartition>,
    /// Bitfield of authorized topic operations.
    pub topic_authorized_operations: i32,
}

impl DescribedTopicPartitions {
    /// Construct [`Self`].
    pub fn new(name: impl Into<String>, error_code: i16) -> Self {
        Self {
            error_code,
            name: Some(name.into()),
            topic_id: [0; 16],
            is_internal: false,
            partitions: Vec::new(),
            topic_authorized_operations: AUTHORIZED_OPERATIONS_OMITTED,
        }
    }
}

/// Java `org.apache.kafka.common.TopicPartitionInfo`.
///
/// [`std::fmt::Display`] is Java `TopicPartitionInfo.toString`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TopicPartitionInfo {
    /// Partition index.
    pub partition: i32,
    /// Leader node, or `None` when the id is missing from the node map
    /// (Java `HashMap.get` / null).
    pub leader: Option<Node>,
    /// Replica nodes in assignment order.
    pub replicas: Vec<Node>,
    /// In-sync replica nodes.
    pub isr: Vec<Node>,
    /// Eligible leader replicas (KIP-966).
    pub elr: Vec<Node>,
    /// Last known eligible leader replicas.
    pub last_known_elr: Vec<Node>,
}

impl TopicPartitionInfo {
    /// Java `TopicPartitionInfo.partition`.
    #[must_use]
    pub fn partition(&self) -> i32 {
        self.partition
    }

    /// Java `TopicPartitionInfo.leader` (`None` is Java null).
    #[must_use]
    pub fn leader(&self) -> Option<&Node> {
        self.leader.as_ref()
    }

    /// Java `TopicPartitionInfo.replicas`.
    #[must_use]
    pub fn replicas(&self) -> &[Node] {
        &self.replicas
    }

    /// Java `TopicPartitionInfo.isr`.
    #[must_use]
    pub fn isr(&self) -> &[Node] {
        &self.isr
    }

    /// Java `TopicPartitionInfo.elr`.
    #[must_use]
    pub fn elr(&self) -> &[Node] {
        &self.elr
    }

    /// Java `TopicPartitionInfo.lastKnownElr`.
    #[must_use]
    pub fn last_known_elr(&self) -> &[Node] {
        &self.last_known_elr
    }
}

impl fmt::Display for TopicPartitionInfo {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("(partition=")?;
        write!(f, "{}", self.partition)?;
        f.write_str(", leader=")?;
        match &self.leader {
            Some(leader) => write!(f, "{leader}")?,
            None => f.write_str("null")?,
        }
        f.write_str(", replicas=")?;
        write_java_node_list(f, &self.replicas)?;
        f.write_str(", isr=")?;
        write_java_node_list(f, &self.isr)?;
        f.write_str(", elr=")?;
        write_java_node_list(f, &self.elr)?;
        f.write_str(", lastKnownElr=")?;
        write_java_node_list(f, &self.last_known_elr)?;
        f.write_str(")")
    }
}

/// DescribeTopicPartitions (api 75) v0 response body.
///
/// **There is no top-level ErrorCode.** The first ErrorCode is the
/// first-topic INT16. A first-partition ErrorCode exists only when a
/// partition is present and is later in the body.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DescribeTopicPartitionsResponse {
    /// DescribeTopicPartitions `ThrottleTimeMs` (JSON `0+`). JSON default is `0`.
    pub throttle_time_ms: i32,
    /// Topics in this request or response.
    pub topics: Vec<DescribedTopicPartitions>,
    /// Cursor for the next page, when truncated.
    pub next_cursor: Option<TopicPartitionCursor>,
}

impl DescribeTopicPartitionsResponse {
    /// Construct [`Self`].
    pub fn new(topics: Vec<DescribedTopicPartitions>) -> Self {
        Self {
            throttle_time_ms: 0,
            topics,
            next_cursor: None,
        }
    }

    /// Java `DescribeTopicPartitionsResponse.shouldClientThrottle`.
    #[must_use]
    pub const fn should_client_throttle(_version: i16) -> bool {
        true
    }

    /// Java `DescribeTopicPartitionsResponse.errorCounts`.
    ///
    /// Counts each topic-level code and each partition-level code
    /// (including `NONE`). There is no top-level `errorCode`.
    #[must_use]
    pub fn error_counts(&self) -> HashMap<i16, i32> {
        let mut counts = HashMap::new();
        for topic in &self.topics {
            for partition in &topic.partitions {
                let count = counts.entry(partition.error_code).or_insert(0);
                *count += 1;
            }
            let count = counts.entry(topic.error_code).or_insert(0);
            *count += 1;
        }
        counts
    }

    /// Java `DescribeTopicPartitionsResponse.partitionToTopicPartitionInfo`.
    ///
    /// Leader is [`HashMap::get`] (`None` when the leader id is missing).
    /// Replica / ISR / ELR / last-known-ELR ids use `getOrDefault` with
    /// `Node(id, "", -1)` when missing. JSON-default null ELR lists map to
    /// empty (Java `stream` would NPE).
    #[must_use]
    pub fn partition_to_topic_partition_info(
        partition: &DescribedTopicPartition,
        nodes: &HashMap<i32, Node>,
    ) -> TopicPartitionInfo {
        TopicPartitionInfo {
            partition: partition.partition_index,
            leader: nodes.get(&partition.leader_id).cloned(),
            replicas: map_broker_ids(&partition.replica_nodes, nodes),
            isr: map_broker_ids(&partition.isr_nodes, nodes),
            elr: map_broker_ids(
                partition.eligible_leader_replicas.as_deref().unwrap_or(&[]),
                nodes,
            ),
            last_known_elr: map_broker_ids(
                partition.last_known_elr.as_deref().unwrap_or(&[]),
                nodes,
            ),
        }
    }
}

/// Java `DescribeTopicPartitionsRequest` helpers.
pub struct DescribeTopicPartitionsRequest;

impl DescribeTopicPartitionsRequest {
    /// Java `DescribeTopicPartitionsRequest.getErrorResponse`.
    ///
    /// One topic per request name. `isInternal` is false and partitions are
    /// empty. Topic ids are zeros and authorized operations are
    /// [`AUTHORIZED_OPERATIONS_OMITTED`] (JSON defaults). Request names are
    /// copied. Request `ResponsePartitionLimit` / `Cursor` are not copied.
    /// ThrottleTimeMs is JSON `0+` (JSON default `0`;
    /// [`DescribeTopicPartitionsResponse::new`] fills `0`).
    /// `NextCursor` is omitted. This is not [`Self::for_topic_names`].
    #[must_use]
    pub fn error_response<I>(topic_names: I, error_code: i16) -> DescribeTopicPartitionsResponse
    where
        I: IntoIterator,
        I::Item: Into<String>,
    {
        DescribeTopicPartitionsResponse::new(
            topic_names
                .into_iter()
                .map(|name| DescribedTopicPartitions::new(name, error_code))
                .collect(),
        )
    }

    /// Java `DescribeTopicPartitionsRequest.Builder(List topics)`.
    ///
    /// Topics from names. ResponsePartitionLimit stays the JSON default
    /// (`2000`). Cursor stays null. Encode still writes independently.
    /// This crate speaks 0. This is not [`Self::error_response`].
    #[must_use]
    pub fn for_topic_names<I>(names: I) -> (Vec<String>, i32, Option<TopicPartitionCursor>)
    where
        I: IntoIterator,
        I::Item: Into<String>,
    {
        (names.into_iter().map(Into::into).collect(), 2000, None)
    }
}

fn node_or_placeholder(nodes: &HashMap<i32, Node>, id: i32) -> Node {
    nodes
        .get(&id)
        .cloned()
        .unwrap_or_else(|| Node::new(id, "", -1, None, false))
}

fn map_broker_ids(ids: &[i32], nodes: &HashMap<i32, Node>) -> Vec<Node> {
    ids.iter()
        .map(|&id| node_or_placeholder(nodes, id))
        .collect()
}

fn write_java_node_list(f: &mut fmt::Formatter<'_>, nodes: &[Node]) -> fmt::Result {
    for (i, node) in nodes.iter().enumerate() {
        if i > 0 {
            f.write_str(", ")?;
        }
        write!(f, "{node}")?;
    }
    Ok(())
}

fn put_compact_i32s(buf: &mut BytesMut, items: &[i32]) -> crate::error::Result<()> {
    buf::put_array_len(buf, true, Some(items.len()))?;
    for v in items {
        buf.put_i32(*v);
    }
    Ok(())
}

fn get_compact_i32s<B: Buf>(buf: &mut B) -> Result<Vec<i32>> {
    let n = buf::get_array_len(buf, true)?.unwrap_or(0);
    let mut out = Vec::with_capacity(n);
    for _ in 0..n {
        out.push(buf::get_i32(buf)?);
    }
    Ok(out)
}

fn put_compact_nullable_i32s(
    buf: &mut BytesMut,
    items: Option<&[i32]>,
) -> crate::error::Result<()> {
    match items {
        None => buf::put_array_len(buf, true, None),
        Some(items) => put_compact_i32s(buf, items),
    }
}

fn get_compact_nullable_i32s<B: Buf>(buf: &mut B) -> Result<Option<Vec<i32>>> {
    let Some(n) = buf::get_array_len(buf, true)? else {
        return Ok(None);
    };
    let mut out = Vec::with_capacity(n);
    for _ in 0..n {
        out.push(buf::get_i32(buf)?);
    }
    Ok(Some(out))
}

fn put_nullable_cursor(
    buf: &mut BytesMut,
    cursor: Option<&TopicPartitionCursor>,
) -> crate::error::Result<()> {
    match cursor {
        None => buf.put_i8(-1),
        Some(c) => {
            buf.put_i8(1);
            buf::put_compact_string(buf, Some(&c.topic_name))?;
            buf.put_i32(c.partition_index);
            buf::put_empty_tagged_fields(buf);
        }
    }
    Ok(())
}

fn get_nullable_cursor<B: Buf>(buf: &mut B) -> Result<Option<TopicPartitionCursor>> {
    let marker = buf::get_i8(buf)?;
    if marker < 0 {
        return Ok(None);
    }
    let topic_name = buf::get_compact_string(buf)?.unwrap_or_default();
    let partition_index = buf::get_i32(buf)?;
    buf::skip_tagged_fields(buf)?;
    Ok(Some(TopicPartitionCursor {
        topic_name,
        partition_index,
    }))
}

/// DescribeTopicPartitions v0 (flexible from v0; KIP-966).
///
/// Official Apache JSON (`apiKey: 75`, request `listeners: ["broker"]`,
/// `validVersions: "0"`, `flexibleVersions: "0+"`). Official JSON lists
/// **no** `errorCodes`. Official Java
/// `DescribeTopicPartitionsRequestHandler` answers from the broker
/// `MetadataCache` (topic describe / `TOPIC_AUTHORIZATION_FAILED` /
/// `INVALID_REQUEST`); it does not look up a coordinator. Official
/// Java `DescribeTopicPartitionsRequest.getErrorResponse` writes the
/// exception code onto each topic. `NOT_COORDINATOR` (16) is **not**
/// listed. kafka-protocol 0.18.0 (`DescribeTopicPartitionsRequest` /
/// `DescribeTopicPartitionsResponse`, `VERSIONS` min=0 max=0). This
/// crate targets v0, the version a client encodes (`VERSIONS.max`).
/// Request encode used `features = ["client"]`; response encode used
/// `broker`. Request: compact `Topics` of `{Name, tagged}`,
/// `ResponsePartitionLimit` INT32 (default 2000), nullable `Cursor`
/// `{TopicName, PartitionIndex INT32, tagged}` (`0xff` null / `0x01`
/// present), tagged. Response: `ThrottleTimeMs` INT32, compact
/// `Topics` of `{ErrorCode INT16, compact nullable Name, TopicId UUID,
/// IsInternal BOOLEAN, compact Partitions of {ErrorCode INT16,
/// PartitionIndex INT32, LeaderId INT32, LeaderEpoch INT32, compact
/// ReplicaNodes, compact IsrNodes, compact nullable
/// EligibleLeaderReplicas, compact nullable LastKnownElr, compact
/// OfflineReplicas, tagged}, TopicAuthorizedOperations INT32,
/// tagged}`, nullable `NextCursor`, tagged.
/// **ErrorCode is first-topic**, the first field of the first topic
/// after throttle and the compact topics length — not a top-level
/// code after throttle. Measured independently from kafka-protocol
/// 0.18.0 (`broker` encodes the response) on leftover-empty fixture
/// topic `"t"` (empty Partitions): the first-topic ErrorCode is the
/// INT16 at **bytes 5–6** — not bytes 4–5 (DeleteShareGroupOffsets /
/// AlterShareGroupOffsets / ListGroups top-level), 7–8 (DeleteGroups
/// after GroupId), 8–9 (DescribeShareGroupOffsets first-group after
/// GroupId and Topics), or 12–13 (DescribeProducers first partition).
/// This offset happens to match ShareGroupDescribe / DescribeGroups
/// first-group first field (also bytes 5–6); it was measured on this
/// API's official first-topic field, not copied. First-partition
/// ErrorCode, when leftover-empty partition `0` is present, is at
/// **bytes 27–28** and is not the first ErrorCode. Because 16 is not
/// listed, this is broker-only: no FindCoordinator, no controller
/// hop, no partition-leader hop.
pub fn encode_describe_topic_partitions_request(
    buf: &mut BytesMut,
    topics: &[String],
    response_partition_limit: i32,
    cursor: Option<&TopicPartitionCursor>,
) -> crate::error::Result<()> {
    encode_describe_topic_partitions_names(buf, topics, response_partition_limit, cursor)
}

/// Encode DescribeTopicPartitions from caller topic names.
pub(crate) fn encode_describe_topic_partitions_names<T: AsRef<str>>(
    buf: &mut BytesMut,
    topics: &[T],
    response_partition_limit: i32,
    cursor: Option<&TopicPartitionCursor>,
) -> crate::error::Result<()> {
    buf::put_array_len(buf, true, Some(topics.len()))?;
    for name in topics {
        buf::put_compact_string(buf, Some(name.as_ref()))?;
        buf::put_empty_tagged_fields(buf);
    }
    buf.put_i32(response_partition_limit);
    put_nullable_cursor(buf, cursor)?;
    buf::put_empty_tagged_fields(buf);
    Ok(())
}

/// Decode a DescribeTopicPartitions request.
pub fn decode_describe_topic_partitions_request<B: Buf>(
    buf: &mut B,
) -> Result<(Vec<String>, i32, Option<TopicPartitionCursor>)> {
    let n = buf::get_array_len(buf, true)?.unwrap_or(0);
    let mut topics = Vec::with_capacity(n);
    for _ in 0..n {
        let name = buf::get_compact_string(buf)?.unwrap_or_default();
        buf::skip_tagged_fields(buf)?;
        topics.push(name);
    }
    let response_partition_limit = buf::get_i32(buf)?;
    let cursor = get_nullable_cursor(buf)?;
    buf::skip_tagged_fields(buf)?;
    Ok((topics, response_partition_limit, cursor))
}

/// Encode a DescribeTopicPartitions response.
///
/// ThrottleTimeMs is JSON `0+` (from [`DescribeTopicPartitionsResponse::throttle_time_ms`];
/// JSON default `0`).
pub fn encode_describe_topic_partitions_response(
    buf: &mut BytesMut,
    resp: &DescribeTopicPartitionsResponse,
) -> crate::error::Result<()> {
    buf.put_i32(resp.throttle_time_ms);
    buf::put_array_len(buf, true, Some(resp.topics.len()))?;
    for t in &resp.topics {
        buf.put_i16(t.error_code);
        buf::put_compact_string(buf, t.name.as_deref())?;
        buf.extend_from_slice(&t.topic_id);
        buf.put_u8(u8::from(t.is_internal));
        buf::put_array_len(buf, true, Some(t.partitions.len()))?;
        for p in &t.partitions {
            buf.put_i16(p.error_code);
            buf.put_i32(p.partition_index);
            buf.put_i32(p.leader_id);
            buf.put_i32(p.leader_epoch);
            put_compact_i32s(buf, &p.replica_nodes)?;
            put_compact_i32s(buf, &p.isr_nodes)?;
            put_compact_nullable_i32s(buf, p.eligible_leader_replicas.as_deref())?;
            put_compact_nullable_i32s(buf, p.last_known_elr.as_deref())?;
            put_compact_i32s(buf, &p.offline_replicas)?;
            buf::put_empty_tagged_fields(buf);
        }
        buf.put_i32(t.topic_authorized_operations);
        buf::put_empty_tagged_fields(buf);
    }
    put_nullable_cursor(buf, resp.next_cursor.as_ref())?;
    buf::put_empty_tagged_fields(buf);
    Ok(())
}

/// Decode a DescribeTopicPartitions response.
///
/// ThrottleTimeMs is JSON `0+` (always on the wire).
pub fn decode_describe_topic_partitions_response<B: Buf>(
    buf: &mut B,
) -> Result<DescribeTopicPartitionsResponse> {
    let throttle_time_ms = buf::get_i32(buf)?;
    let n = buf::get_array_len(buf, true)?.unwrap_or(0);
    let mut topics = Vec::with_capacity(n);
    for _ in 0..n {
        let error_code = buf::get_i16(buf)?;
        let name = buf::get_compact_string(buf)?;
        let topic_id = buf::get_uuid(buf)?;
        let is_internal = buf::get_bool(buf)?;
        let pn = buf::get_array_len(buf, true)?.unwrap_or(0);
        let mut partitions = Vec::with_capacity(pn);
        for _ in 0..pn {
            let error_code = buf::get_i16(buf)?;
            let partition_index = buf::get_i32(buf)?;
            let leader_id = buf::get_i32(buf)?;
            let leader_epoch = buf::get_i32(buf)?;
            let replica_nodes = get_compact_i32s(buf)?;
            let isr_nodes = get_compact_i32s(buf)?;
            let eligible_leader_replicas = get_compact_nullable_i32s(buf)?;
            let last_known_elr = get_compact_nullable_i32s(buf)?;
            let offline_replicas = get_compact_i32s(buf)?;
            buf::skip_tagged_fields(buf)?;
            partitions.push(DescribedTopicPartition {
                error_code,
                partition_index,
                leader_id,
                leader_epoch,
                replica_nodes,
                isr_nodes,
                eligible_leader_replicas,
                last_known_elr,
                offline_replicas,
            });
        }
        let topic_authorized_operations = buf::get_i32(buf)?;
        buf::skip_tagged_fields(buf)?;
        topics.push(DescribedTopicPartitions {
            error_code,
            name,
            topic_id,
            is_internal,
            partitions,
            topic_authorized_operations,
        });
    }
    let next_cursor = get_nullable_cursor(buf)?;
    buf::skip_tagged_fields(buf)?;
    Ok(DescribeTopicPartitionsResponse {
        throttle_time_ms,
        topics,
        next_cursor,
    })
}

#[cfg(test)]
mod tests;
