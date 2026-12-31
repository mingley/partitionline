//! Consumer protocol: subscriptions and assignments carried inside JoinGroup and SyncGroup.

use crate::error::{Error, Result};
use crate::protocol::buf;
use bytes::{BufMut, BytesMut};
use std::collections::HashMap;
use std::fmt;

/// Java `ConsumerProtocol` (classic JoinGroup / SyncGroup protocol type).
pub struct ConsumerProtocol;

impl ConsumerProtocol {
    /// Java `ConsumerProtocol.PROTOCOL_TYPE`.
    pub const PROTOCOL_TYPE: &'static str = "consumer";
    /// Java `ConsumerProtocolSubscription.LOWEST_SUPPORTED_VERSION` /
    /// `ConsumerProtocolAssignment.LOWEST_SUPPORTED_VERSION`.
    pub const LOWEST_SUPPORTED_VERSION: i16 = 0;
    /// Java `ConsumerProtocolSubscription.HIGHEST_SUPPORTED_VERSION` /
    /// `ConsumerProtocolAssignment.HIGHEST_SUPPORTED_VERSION` (`0-3`).
    pub const HIGHEST_SUPPORTED_VERSION: i16 = 3;

    /// Java `ConsumerProtocol.deserializeVersion`.
    pub fn deserialize_version(bytes: &[u8]) -> Result<i16> {
        let mut bytes = bytes;
        buf::get_i16(&mut bytes)
    }

    /// Java `ConsumerProtocol.serializeSubscription` at
    /// [`Self::HIGHEST_SUPPORTED_VERSION`].
    pub fn serialize_subscription(subscription: &ConsumerProtocolSubscription) -> Result<Vec<u8>> {
        Self::serialize_subscription_version(subscription, Self::HIGHEST_SUPPORTED_VERSION)
    }

    /// Java `ConsumerProtocol.serializeSubscription` at `version`.
    ///
    /// Versions above [`Self::HIGHEST_SUPPORTED_VERSION`] encode as that
    /// cap (Java `checkSubscriptionVersion`). Topics are sorted. Owned
    /// partitions are sorted by topic then partition.
    pub fn serialize_subscription_version(
        subscription: &ConsumerProtocolSubscription,
        version: i16,
    ) -> Result<Vec<u8>> {
        let mut buf = BytesMut::new();
        write_subscription(
            &mut buf,
            version,
            &subscription.topics,
            &subscription.owned_partitions,
            subscription.generation_id,
            subscription.rack_id.as_deref(),
        )?;
        Ok(Vec::from(buf))
    }

    /// Java `ConsumerProtocol.serializeAssignment` at
    /// [`Self::HIGHEST_SUPPORTED_VERSION`].
    pub fn serialize_assignment(assignment: &ConsumerProtocolAssignment) -> Result<Vec<u8>> {
        Self::serialize_assignment_version(assignment, Self::HIGHEST_SUPPORTED_VERSION)
    }

    /// Java `ConsumerProtocol.serializeAssignment` at `version`.
    ///
    /// Versions above [`Self::HIGHEST_SUPPORTED_VERSION`] encode as that
    /// cap (Java `checkAssignmentVersion`). Assigned partitions are grouped
    /// by first-seen topic and are **not** sorted (unlike
    /// [`Self::serialize_subscription`]). User data is null.
    pub fn serialize_assignment_version(
        assignment: &ConsumerProtocolAssignment,
        version: i16,
    ) -> Result<Vec<u8>> {
        let version = check_assignment_version(version)?;
        let by_topic = group_assigned_partitions(&assignment.partitions);
        let mut buf = BytesMut::new();
        write_assignment_topics(&mut buf, version, &by_topic)?;
        Ok(Vec::from(buf))
    }

    /// Java `ConsumerProtocol.deserializeAssignment`.
    ///
    /// Empty bytes are an empty assignment. Versions above
    /// [`Self::HIGHEST_SUPPORTED_VERSION`] parse with that schema. User
    /// data is discarded (this crate does not expose it).
    pub fn deserialize_assignment(bytes: &[u8]) -> Result<ConsumerProtocolAssignment> {
        if bytes.is_empty() {
            return Ok(ConsumerProtocolAssignment::default());
        }
        let mut bytes = bytes;
        let raw = buf::get_i16(&mut bytes)?;
        let _ver = check_assignment_version(raw)?;
        let n = buf::get_array_len(&mut bytes, false)?.unwrap_or(0);
        let mut partitions = Vec::new();
        for _ in 0..n {
            let mut topic = buf::get_classic_nullable_string(&mut bytes)?.unwrap_or_default();
            let pn = buf::get_array_len(&mut bytes, false)?.unwrap_or(0);
            pull_named_partitions(&mut bytes, &mut topic, pn, 0, pn, &mut partitions)?;
        }
        if !bytes.is_empty() {
            let _user = buf::get_classic_bytes(&mut bytes)?;
        }
        Ok(ConsumerProtocolAssignment { partitions })
    }

    /// Java `ConsumerProtocol.deserializeSubscription`.
    ///
    /// Empty bytes are an empty subscription. Versions above
    /// [`Self::HIGHEST_SUPPORTED_VERSION`] parse with that schema. v2+
    /// omitted `GenerationId` is [`ConsumerProtocolSubscription::DEFAULT_GENERATION`].
    /// Null or empty `RackId` is `None`.
    pub fn deserialize_subscription(bytes: &[u8]) -> Result<ConsumerProtocolSubscription> {
        if bytes.is_empty() {
            return Ok(ConsumerProtocolSubscription::default());
        }
        let mut bytes = bytes;
        let raw = buf::get_i16(&mut bytes)?;
        let ver = check_consumer_protocol_version(raw)?;
        let n = buf::get_array_len(&mut bytes, false)?.unwrap_or(0);
        let mut topics = Vec::with_capacity(n);
        for _ in 0..n {
            topics.push(buf::get_classic_nullable_string(&mut bytes)?.unwrap_or_default());
        }
        let mut owned = Vec::new();
        let mut generation_id = ConsumerProtocolSubscription::DEFAULT_GENERATION;
        let mut rack_id = None;
        if bytes.is_empty() {
            return Ok(ConsumerProtocolSubscription {
                topics,
                owned_partitions: owned,
                generation_id,
                rack_id,
            });
        }
        let _user = buf::get_classic_bytes(&mut bytes)?;
        if ver >= 1 && !bytes.is_empty() {
            let tn = buf::get_array_len(&mut bytes, false)?.unwrap_or(0);
            for _ in 0..tn {
                let mut topic = buf::get_classic_nullable_string(&mut bytes)?.unwrap_or_default();
                let pn = buf::get_array_len(&mut bytes, false)?.unwrap_or(0);
                pull_named_partitions(&mut bytes, &mut topic, pn, 0, pn, &mut owned)?;
            }
        }
        if ver >= 2 && !bytes.is_empty() {
            generation_id = buf::get_i32(&mut bytes)?;
        }
        if ver >= 3 && !bytes.is_empty() {
            let rack = buf::get_classic_nullable_string(&mut bytes)?;
            rack_id = rack.filter(|s| !s.is_empty());
        }
        Ok(ConsumerProtocolSubscription {
            topics,
            owned_partitions: owned,
            generation_id,
            rack_id,
        })
    }
}

/// Java `ConsumerPartitionAssignor.Subscription` /
/// `ConsumerProtocolSubscription` (classic JoinGroup member metadata).
///
/// [`ConsumerProtocol::serialize_subscription`] is Java
/// `ConsumerProtocol.serializeSubscription`. [`std::fmt::Display`] is Java
/// `Subscription.toString` (`groupInstanceId` is always `null`; this type
/// does not store it. User data is omitted when null).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ConsumerProtocolSubscription {
    /// Subscribed topic names (Java `Subscription.topics`).
    pub topics: Vec<String>,
    /// Currently owned topic-partitions (Java `Subscription.ownedPartitions`;
    /// v1+).
    pub owned_partitions: Vec<(String, i32)>,
    /// Member generation (Java `Subscription.generationId`; v2+).
    /// [`Self::DEFAULT_GENERATION`] when unknown.
    pub generation_id: i32,
    /// `client.rack` (Java `Subscription.rackId`; v3+).
    pub rack_id: Option<String>,
}

impl ConsumerProtocolSubscription {
    /// Java `AbstractStickyAssignor.DEFAULT_GENERATION` (`Subscription`
    /// `generationId` when unknown).
    pub const DEFAULT_GENERATION: i32 = -1;

    /// Java `Subscription(List)` (no owned partitions, default generation,
    /// no rack).
    #[must_use]
    pub fn new(topics: Vec<String>) -> Self {
        Self {
            topics,
            owned_partitions: Vec::new(),
            generation_id: Self::DEFAULT_GENERATION,
            rack_id: None,
        }
    }

    /// Java `Subscription.topics`.
    #[must_use]
    pub fn topics(&self) -> &[String] {
        &self.topics
    }

    /// Java `Subscription.ownedPartitions`.
    #[must_use]
    pub fn owned_partitions(&self) -> &[(String, i32)] {
        &self.owned_partitions
    }

    /// Java `Subscription.generationId` (`None` when the stored value is
    /// negative).
    #[must_use]
    pub fn generation_id(&self) -> Option<i32> {
        (self.generation_id >= 0).then_some(self.generation_id)
    }

    /// Java `Subscription.rackId`.
    #[must_use]
    pub fn rack_id(&self) -> Option<&str> {
        self.rack_id.as_deref()
    }
}

impl Default for ConsumerProtocolSubscription {
    fn default() -> Self {
        Self::new(Vec::new())
    }
}

impl fmt::Display for ConsumerProtocolSubscription {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Subscription(topics=[")?;
        for (i, topic) in self.topics.iter().enumerate() {
            if i > 0 {
                f.write_str(", ")?;
            }
            f.write_str(topic)?;
        }
        f.write_str("], ownedPartitions=[")?;
        for (i, (topic, partition)) in self.owned_partitions.iter().enumerate() {
            if i > 0 {
                f.write_str(", ")?;
            }
            write!(f, "{topic}-{partition}")?;
        }
        f.write_str("], groupInstanceId=null, generationId=")?;
        write!(f, "{}", self.generation_id)?;
        f.write_str(", rackId=")?;
        match self.rack_id.as_deref() {
            Some(rack) => f.write_str(rack)?,
            None => f.write_str("null")?,
        }
        f.write_str(")")
    }
}

/// Java `ConsumerPartitionAssignor.Assignment` /
/// `ConsumerProtocolAssignment` (classic SyncGroup member assignment).
///
/// [`ConsumerProtocol::serialize_assignment`] is Java
/// `ConsumerProtocol.serializeAssignment`. [`std::fmt::Display`] is Java
/// `Assignment.toString` (comma-space `topic-partition` list; user data
/// is omitted when null).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ConsumerProtocolAssignment {
    /// Assigned topic-partitions (Java `Assignment.partitions`).
    pub partitions: Vec<(String, i32)>,
}

impl ConsumerProtocolAssignment {
    /// Java `Assignment(List)` (null user data).
    #[must_use]
    pub fn new(partitions: Vec<(String, i32)>) -> Self {
        Self { partitions }
    }

    /// Java `Assignment.partitions`.
    #[must_use]
    pub fn partitions(&self) -> &[(String, i32)] {
        &self.partitions
    }
}

impl Default for ConsumerProtocolAssignment {
    fn default() -> Self {
        Self::new(Vec::new())
    }
}

impl fmt::Display for ConsumerProtocolAssignment {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Assignment(partitions=[")?;
        for (i, (topic, partition)) in self.partitions.iter().enumerate() {
            if i > 0 {
                f.write_str(", ")?;
            }
            write!(f, "{topic}-{partition}")?;
        }
        f.write_str("])")
    }
}

/// Cap `version` to [`ConsumerProtocol::HIGHEST_SUPPORTED_VERSION`].
///
/// Java `ConsumerProtocol.checkSubscriptionVersion` /
/// `checkAssignmentVersion`: below lowest is an error; above highest
/// uses the highest schema.
fn check_consumer_protocol_version(version: i16) -> Result<i16> {
    if version < ConsumerProtocol::LOWEST_SUPPORTED_VERSION {
        return Err(Error::protocol(format!(
            "Unsupported consumer protocol version: {version}"
        )));
    }
    if version > ConsumerProtocol::HIGHEST_SUPPORTED_VERSION {
        Ok(ConsumerProtocol::HIGHEST_SUPPORTED_VERSION)
    } else {
        Ok(version)
    }
}

/// Java `ConsumerProtocol.checkAssignmentVersion`.
fn check_assignment_version(version: i16) -> Result<i16> {
    if version < ConsumerProtocol::LOWEST_SUPPORTED_VERSION {
        return Err(Error::protocol(format!(
            "Unsupported assignment version: {version}"
        )));
    }
    if version > ConsumerProtocol::HIGHEST_SUPPORTED_VERSION {
        Ok(ConsumerProtocol::HIGHEST_SUPPORTED_VERSION)
    } else {
        Ok(version)
    }
}

/// Group assigned partitions by first-seen topic (Java
/// `ConsumerProtocol.serializeAssignment`; not sorted).
pub(super) fn group_assigned_partitions(parts: &[(String, i32)]) -> Vec<(&str, Vec<i32>)> {
    let mut by_topic: Vec<(&str, Vec<i32>)> = Vec::new();
    let mut index: HashMap<&str, usize> = HashMap::new();
    for (topic, part) in parts {
        place_assigned_partition(&mut by_topic, &mut index, topic.as_str(), *part);
    }
    by_topic
}

fn place_assigned_partition<'a>(
    by_topic: &mut Vec<(&'a str, Vec<i32>)>,
    index: &mut HashMap<&'a str, usize>,
    topic: &'a str,
    part: i32,
) {
    if let Some(&slot) = index.get(topic) {
        if let Some((_, partitions)) = by_topic.get_mut(slot) {
            partitions.push(part);
        }
        return;
    }
    let slot = by_topic.len();
    let _previous = index.insert(topic, slot);
    by_topic.push((topic, vec![part]));
}

/// Group owned pairs. The first name of a topic is moved. Later copies are dropped.
pub(super) fn group_owned_assignment(parts: Vec<(String, i32)>) -> Vec<(String, Vec<i32>)> {
    let slots = owned_topic_slots(&parts);
    place_owned_assignment(parts, &slots)
}

fn owned_topic_slots(parts: &[(String, i32)]) -> Vec<usize> {
    let mut index: HashMap<&str, usize> = HashMap::new();
    let mut slots = Vec::with_capacity(parts.len());
    for (topic, _) in parts {
        if let Some(&slot) = index.get(topic.as_str()) {
            slots.push(slot);
            continue;
        }
        let slot = index.len();
        let _previous = index.insert(topic.as_str(), slot);
        slots.push(slot);
    }
    slots
}

fn place_owned_assignment(parts: Vec<(String, i32)>, slots: &[usize]) -> Vec<(String, Vec<i32>)> {
    let topic_count = slots
        .iter()
        .copied()
        .max()
        .map(|slot| slot.saturating_add(1))
        .unwrap_or(0);
    let mut by_topic: Vec<Option<(String, Vec<i32>)>> = Vec::with_capacity(topic_count);
    by_topic.resize_with(topic_count, || None);
    for ((topic, part), slot) in parts.into_iter().zip(slots) {
        match by_topic.get_mut(*slot) {
            Some(Some((_, partitions))) => partitions.push(part),
            Some(empty) => *empty = Some((topic, vec![part])),
            None => {}
        }
    }
    by_topic.into_iter().flatten().collect()
}

/// Group owned partitions by topic after sorting by topic then partition
/// (Java `ConsumerProtocol.serializeSubscription`).
///
/// The topic name stays borrowed from `owned`. Later partitions of that
/// topic only record the index.
fn group_sorted_owned_partitions(owned: &[(String, i32)]) -> Vec<(&str, Vec<i32>)> {
    let mut order: Vec<usize> = (0..owned.len()).collect();
    order.sort_by(|&left, &right| {
        let left = owned
            .get(left)
            .map(|(topic, partition)| (topic.as_str(), *partition));
        let right = owned
            .get(right)
            .map(|(topic, partition)| (topic.as_str(), *partition));
        left.cmp(&right)
    });
    let mut by_topic: Vec<(&str, Vec<i32>)> = Vec::new();
    for index in order {
        let Some((topic, part)) = owned.get(index) else {
            continue;
        };
        match by_topic.last_mut() {
            Some((name, partitions)) if *name == topic.as_str() => partitions.push(*part),
            _ => by_topic.push((topic.as_str(), vec![*part])),
        }
    }
    by_topic
}

/// ConsumerProtocol subscription at [`ConsumerProtocol::HIGHEST_SUPPORTED_VERSION`]
/// (Java `serializeSubscription`; topics only, default generation, no rack).
pub fn encode_subscription(topics: &[String]) -> Result<Vec<u8>> {
    let mut buf = BytesMut::new();
    write_subscription(
        &mut buf,
        ConsumerProtocol::HIGHEST_SUPPORTED_VERSION,
        topics,
        &[],
        ConsumerProtocolSubscription::DEFAULT_GENERATION,
        None,
    )?;
    Ok(Vec::from(buf))
}

/// ConsumerProtocol subscription with owned partitions (KIP-429).
///
/// Encodes at [`ConsumerProtocol::HIGHEST_SUPPORTED_VERSION`] with
/// [`ConsumerProtocolSubscription::DEFAULT_GENERATION`] and no rack.
/// Topic names are written from `topics` and `owned` without copying them
/// into a second subscription.
pub fn encode_subscription_owned(topics: &[String], owned: &[(String, i32)]) -> Result<Vec<u8>> {
    let mut buf = BytesMut::new();
    write_subscription(
        &mut buf,
        ConsumerProtocol::HIGHEST_SUPPORTED_VERSION,
        topics,
        owned,
        ConsumerProtocolSubscription::DEFAULT_GENERATION,
        None,
    )?;
    Ok(Vec::from(buf))
}

fn write_subscription(
    buf: &mut BytesMut,
    version: i16,
    topics: &[String],
    owned: &[(String, i32)],
    generation_id: i32,
    rack_id: Option<&str>,
) -> Result<()> {
    let version = check_consumer_protocol_version(version)?;
    let mut topic_order: Vec<usize> = (0..topics.len()).collect();
    topic_order.sort_by(|&left, &right| {
        topics
            .get(left)
            .map(String::as_str)
            .cmp(&topics.get(right).map(String::as_str))
    });
    let by_topic = if version >= 1 {
        group_sorted_owned_partitions(owned)
    } else {
        Vec::new()
    };
    buf.put_i16(version);
    buf::put_array_len(buf, false, Some(topic_order.len()))?;
    for index in topic_order {
        let Some(topic) = topics.get(index) else {
            continue;
        };
        buf::put_classic_nullable_string(buf, Some(topic))?;
    }
    buf::put_classic_bytes(buf, None)?;
    if version >= 1 {
        buf::put_array_len(buf, false, Some(by_topic.len()))?;
        for (topic, parts) in &by_topic {
            buf::put_classic_nullable_string(buf, Some(*topic))?;
            buf::put_array_len(buf, false, Some(parts.len()))?;
            for partition in parts {
                buf.put_i32(*partition);
            }
        }
    }
    if version >= 2 {
        buf.put_i32(generation_id);
    }
    if version >= 3 {
        let rack = rack_id.filter(|rack| !rack.is_empty());
        buf::put_classic_nullable_string(buf, rack)?;
    }
    Ok(())
}

/// Decode ConsumerProtocol subscription topics (v0–v3, owned partitions ignored).
pub fn decode_subscription(bytes: &[u8]) -> Result<Vec<String>> {
    Ok(decode_subscription_owned(bytes)?.0)
}

/// Topics plus owned `(topic, partition)` pairs from ConsumerProtocol subscription metadata.
///
/// v0 metadata yields an empty owned list. Generation and rack are
/// available on [`ConsumerProtocol::deserialize_subscription`].
#[expect(
    clippy::type_complexity,
    reason = "subscription is topics plus owned topic-partitions"
)]
pub fn decode_subscription_owned(bytes: &[u8]) -> Result<(Vec<String>, Vec<(String, i32)>)> {
    let sub = ConsumerProtocol::deserialize_subscription(bytes)?;
    Ok((sub.topics, sub.owned_partitions))
}

/// ConsumerProtocol assignment at [`ConsumerProtocol::HIGHEST_SUPPORTED_VERSION`]
/// (Java `serializeAssignment`; same fields as v0).
pub fn encode_assignment(topic: &str, partitions: &[i32]) -> Result<Vec<u8>> {
    let mut buf = BytesMut::new();
    buf.put_i16(ConsumerProtocol::HIGHEST_SUPPORTED_VERSION);
    buf::put_array_len(&mut buf, false, Some(1))?;
    buf::put_classic_nullable_string(&mut buf, Some(topic))?;
    buf::put_array_len(&mut buf, false, Some(partitions.len()))?;
    for partition in partitions {
        buf.put_i32(*partition);
    }
    buf::put_classic_bytes(&mut buf, None)?;
    Ok(Vec::from(buf))
}

/// ConsumerProtocol assignment for one member, several topics.
pub fn encode_owned_assignment(topics: &[(String, Vec<i32>)]) -> Result<Vec<u8>> {
    let mut buf = BytesMut::new();
    write_assignment_topics(
        &mut buf,
        ConsumerProtocol::HIGHEST_SUPPORTED_VERSION,
        topics,
    )?;
    Ok(Vec::from(buf))
}

fn write_assignment_topics<T: AsRef<str>>(
    buf: &mut BytesMut,
    version: i16,
    by_topic: &[(T, Vec<i32>)],
) -> Result<()> {
    buf.put_i16(version);
    buf::put_array_len(buf, false, Some(by_topic.len()))?;
    for (topic, parts) in by_topic {
        buf::put_classic_nullable_string(buf, Some(topic.as_ref()))?;
        buf::put_array_len(buf, false, Some(parts.len()))?;
        for partition in parts {
            buf.put_i32(*partition);
        }
    }
    buf::put_classic_bytes(buf, None)?;
    Ok(())
}

/// The last partition keeps `topic`. Earlier partitions copy it.
fn named_partition(topic: &mut String, index: usize, count: usize) -> String {
    if index.saturating_add(1) == count {
        std::mem::take(topic)
    } else {
        topic.clone()
    }
}

/// Group `(topic, partition)` pairs by topic, preserving first-seen order.
pub fn encode_tp_assignment(parts: &[(String, i32)]) -> Result<Vec<u8>> {
    let by_topic = group_assigned_partitions(parts);
    let mut buf = BytesMut::new();
    write_assignment_topics(
        &mut buf,
        ConsumerProtocol::HIGHEST_SUPPORTED_VERSION,
        &by_topic,
    )?;
    Ok(Vec::from(buf))
}

/// Decode ConsumerProtocol assignment: `(topic, partitions)` per topic.
pub fn decode_assignment(bytes: &[u8]) -> Result<Vec<(String, Vec<i32>)>> {
    let assignment = ConsumerProtocol::deserialize_assignment(bytes)?;
    Ok(group_owned_assignment(assignment.partitions))
}

fn pull_named_partitions(
    bytes: &mut &[u8],
    topic: &mut String,
    count: usize,
    start: usize,
    end: usize,
    partitions: &mut Vec<(String, i32)>,
) -> Result<()> {
    for index in start..end {
        partitions.push((named_partition(topic, index, count), buf::get_i32(bytes)?));
    }
    Ok(())
}

#[cfg(test)]
mod tests;
