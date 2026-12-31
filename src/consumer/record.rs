//! Fetched records and the values inside them.

use super::fetch_apply::exclusive_fetch_offset;
use super::topic_partition::{OffsetAndMetadata, TopicPartition};
use crate::protocol::records::{
    write_java_optional, write_java_optional_bytes, write_java_record_headers, Header,
    TimestampType,
};
use bytes::Bytes;
use std::collections::{HashMap, HashSet};
use std::fmt;
use std::ops::Deref;
use std::sync::Arc;

/// Topic name stored beside the record when it fits in 23 bytes.
///
/// Kafka topic names are at most 249 bytes. Names that fit inline clone
/// without a heap allocation. Longer names share one heap allocation.
#[derive(Clone, Debug)]
pub enum TopicName {
    /// UTF-8 bytes and their length, at most 23.
    Inline([u8; 23], u8),
    /// Topic longer than 23 bytes.
    Heap(Arc<str>),
}

impl TopicName {
    /// Reuse `topic` when it is too long to store inline.
    pub(crate) fn shared(topic: &Arc<str>) -> Self {
        if topic.len() <= 23 {
            Self::from(topic.as_ref())
        } else {
            Self::Heap(Arc::clone(topic))
        }
    }

    /// Borrow the topic as UTF-8.
    #[must_use]
    pub fn as_str(&self) -> &str {
        match self {
            Self::Inline(buf, len) => {
                let end = usize::from(*len);
                buf.get(..end)
                    .and_then(|bytes| std::str::from_utf8(bytes).ok())
                    .unwrap_or("")
            }
            Self::Heap(topic) => topic.as_ref(),
        }
    }
}

impl From<&str> for TopicName {
    fn from(value: &str) -> Self {
        let bytes = value.as_bytes();
        if let Some(len) = u8::try_from(bytes.len()).ok().filter(|len| *len <= 23) {
            let mut buf = [0u8; 23];
            if let Some(slot) = buf.get_mut(..bytes.len()) {
                slot.copy_from_slice(bytes);
            }
            Self::Inline(buf, len)
        } else {
            Self::Heap(Arc::from(value))
        }
    }
}

impl From<String> for TopicName {
    fn from(value: String) -> Self {
        if value.len() <= 23 {
            Self::from(value.as_str())
        } else {
            Self::Heap(Arc::from(value))
        }
    }
}

impl From<&String> for TopicName {
    fn from(value: &String) -> Self {
        Self::from(value.as_str())
    }
}

impl From<TopicName> for String {
    fn from(value: TopicName) -> Self {
        match value {
            TopicName::Heap(topic) => topic.as_ref().to_owned(),
            inline => inline.as_str().to_owned(),
        }
    }
}

impl From<&TopicName> for String {
    fn from(value: &TopicName) -> Self {
        value.as_str().to_owned()
    }
}

impl std::ops::Deref for TopicName {
    type Target = str;
    fn deref(&self) -> &str {
        self.as_str()
    }
}

impl fmt::Display for TopicName {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl PartialEq for TopicName {
    fn eq(&self, other: &Self) -> bool {
        self.as_str() == other.as_str()
    }
}

impl Eq for TopicName {}

impl PartialOrd for TopicName {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for TopicName {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        self.as_str().cmp(other.as_str())
    }
}

impl std::hash::Hash for TopicName {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        self.as_str().hash(state);
    }
}

impl std::borrow::Borrow<str> for TopicName {
    fn borrow(&self) -> &str {
        self.as_str()
    }
}

impl PartialEq<str> for TopicName {
    fn eq(&self, other: &str) -> bool {
        self.as_str() == other
    }
}

impl PartialEq<&str> for TopicName {
    fn eq(&self, other: &&str) -> bool {
        self.as_str() == *other
    }
}

impl PartialEq<String> for TopicName {
    fn eq(&self, other: &String) -> bool {
        self.as_str() == other
    }
}

impl PartialEq<TopicName> for String {
    fn eq(&self, other: &TopicName) -> bool {
        self.as_str() == other.as_str()
    }
}

/// Key or value bytes. Values up to 24 bytes live in the record.
const RECORD_BYTES_INLINE: usize = 24;

/// Bytes stored inline when they fit in 24 bytes, otherwise a shared buffer.
#[derive(Clone, Debug)]
pub enum RecordBytes {
    /// Inline payload and its length.
    Short([u8; RECORD_BYTES_INLINE], u8),
    /// Longer payload, shared with the fetched batch.
    Long(Bytes),
}

impl RecordBytes {
    /// Borrow the bytes.
    #[must_use]
    pub fn as_slice(&self) -> &[u8] {
        match self {
            Self::Short(buf, len) => buf.get(..usize::from(*len)).unwrap_or(&[]),
            Self::Long(bytes) => bytes.as_ref(),
        }
    }
}

impl std::ops::Deref for RecordBytes {
    type Target = [u8];
    fn deref(&self) -> &Self::Target {
        self.as_slice()
    }
}

impl From<&[u8]> for RecordBytes {
    fn from(value: &[u8]) -> Self {
        if value.len() <= RECORD_BYTES_INLINE {
            let mut buf = [0u8; RECORD_BYTES_INLINE];
            if let Some(slot) = buf.get_mut(..value.len()) {
                slot.copy_from_slice(value);
            }
            Self::Short(buf, u8::try_from(value.len()).unwrap_or(0))
        } else {
            Self::Long(Bytes::copy_from_slice(value))
        }
    }
}

impl From<Bytes> for RecordBytes {
    fn from(value: Bytes) -> Self {
        if value.len() <= RECORD_BYTES_INLINE {
            Self::from(value.as_ref())
        } else {
            Self::Long(value)
        }
    }
}

impl From<RecordBytes> for Bytes {
    fn from(value: RecordBytes) -> Self {
        match value {
            RecordBytes::Long(bytes) => bytes,
            inline => Bytes::copy_from_slice(inline.as_slice()),
        }
    }
}

impl PartialEq for RecordBytes {
    fn eq(&self, other: &Self) -> bool {
        self.as_slice() == other.as_slice()
    }
}

impl Eq for RecordBytes {}

impl PartialEq<Bytes> for RecordBytes {
    fn eq(&self, other: &Bytes) -> bool {
        self.as_slice() == other.as_ref()
    }
}

impl PartialEq<RecordBytes> for Bytes {
    fn eq(&self, other: &RecordBytes) -> bool {
        self.as_ref() == other.as_slice()
    }
}

/// One record from Fetch.
#[derive(Debug, Clone)]
pub struct FetchedRecord {
    /// Topic name.
    pub topic: TopicName,
    /// Partition index.
    pub partition: i32,
    /// Record offset.
    pub offset: i64,
    /// Timestamp in milliseconds since the Unix epoch.
    pub timestamp: i64,
    /// Java `ConsumerRecord.timestampType`.
    pub timestamp_type: TimestampType,
    /// Optional key.
    pub key: Option<RecordBytes>,
    /// Optional value.
    pub value: Option<Bytes>,
    /// Record headers.
    pub headers: Vec<Header>,
    /// Partition leader epoch from the record batch (Java `leaderEpoch`).
    ///
    /// `None` when the wire value is [`crate::RecordBatch::NO_PARTITION_LEADER_EPOCH`]
    /// or otherwise negative.
    pub leader_epoch: Option<i32>,
}

impl FetchedRecord {
    /// Java `ConsumerRecord.NO_TIMESTAMP`.
    pub const NO_TIMESTAMP: i64 = crate::RecordBatch::NO_TIMESTAMP;
    /// Java `ConsumerRecord.NULL_SIZE`.
    pub const NULL_SIZE: i32 = -1;

    /// Topic and partition of this record.
    #[must_use]
    pub fn topic_partition(&self) -> TopicPartition {
        TopicPartition::new(self.topic.clone(), self.partition)
    }

    /// Serialized key size in bytes, or [`Self::NULL_SIZE`] if there is no key
    /// (Java `serializedKeySize`).
    #[must_use]
    pub fn serialized_key_size(&self) -> i32 {
        serialized_bytes_size(self.key.as_ref().map(|key| key.len()))
    }

    /// Serialized value size in bytes, or [`Self::NULL_SIZE`] if there is no value
    /// (Java `serializedValueSize`).
    #[must_use]
    pub fn serialized_value_size(&self) -> i32 {
        serialized_bytes_size(self.value.as_ref().map(Bytes::len))
    }

    /// Java `ConsumerRecord.topic`.
    #[must_use]
    pub fn topic(&self) -> &str {
        self.topic.as_str()
    }

    /// Java `ConsumerRecord.partition`.
    #[must_use]
    pub fn partition(&self) -> i32 {
        self.partition
    }

    /// Java `ConsumerRecord.offset`.
    #[must_use]
    pub fn offset(&self) -> i64 {
        self.offset
    }

    /// Java `ConsumerRecord.timestamp`.
    #[must_use]
    pub fn timestamp(&self) -> i64 {
        self.timestamp
    }

    /// Java `ConsumerRecord.timestampType`.
    #[must_use]
    pub fn timestamp_type(&self) -> TimestampType {
        self.timestamp_type
    }

    /// Java `ConsumerRecord.key`.
    #[must_use]
    pub fn key(&self) -> Option<&[u8]> {
        self.key.as_deref()
    }

    /// Java `ConsumerRecord.value`.
    #[must_use]
    pub fn value(&self) -> Option<&[u8]> {
        self.value.as_deref()
    }

    /// Java `ConsumerRecord.headers`.
    #[must_use]
    pub fn headers(&self) -> &[Header] {
        &self.headers
    }

    /// Java `Headers.lastHeader`.
    #[must_use]
    pub fn last_header(&self, key: &str) -> Option<&Header> {
        Header::last_in(&self.headers, key)
    }

    /// Java `Headers.headers(String)`.
    pub fn headers_for_key<'a>(&'a self, key: &'a str) -> impl Iterator<Item = &'a Header> + 'a {
        Header::for_key(&self.headers, key)
    }

    /// Java `ConsumerRecord.leaderEpoch`.
    #[must_use]
    pub fn leader_epoch(&self) -> Option<i32> {
        self.leader_epoch
    }
}

impl fmt::Display for FetchedRecord {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "ConsumerRecord(topic = {}, partition = {}, leaderEpoch = ",
            self.topic, self.partition
        )?;
        write_java_optional(f, self.leader_epoch)?;
        write!(
            f,
            ", offset = {}, {} = {}, deliveryCount = null, serialized key size = {}, serialized value size = {}, headers = ",
            self.offset,
            self.timestamp_type,
            self.timestamp,
            self.serialized_key_size(),
            self.serialized_value_size()
        )?;
        write_java_record_headers(f, &self.headers, true)?;
        f.write_str(", key = ")?;
        write_java_optional_bytes(f, self.key.as_deref())?;
        f.write_str(", value = ")?;
        write_java_optional_bytes(f, self.value.as_deref())?;
        f.write_str(")")
    }
}

fn serialized_bytes_size(len: Option<usize>) -> i32 {
    len.map(|n| i32::try_from(n).unwrap_or(i32::MAX))
        .unwrap_or(FetchedRecord::NULL_SIZE)
}

/// Records from one fetch or poll (Java `ConsumerRecords`).
///
/// Indexes and iterates like a slice of [`FetchedRecord`]. [`Self::empty`] /
/// [`Self::is_empty`] / [`Self::partitions`] / [`Self::records`] /
/// [`Self::next_offsets`] match Java `empty` / `isEmpty` / `partitions` /
/// `records(TopicPartition)` / `nextOffsets`.
#[derive(Debug, Clone, Default)]
pub struct ConsumerRecords {
    pub(super) records: Vec<FetchedRecord>,
}

impl ConsumerRecords {
    /// Java `ConsumerRecords.empty`.
    #[must_use]
    pub fn empty() -> Self {
        Self::default()
    }

    /// Java `ConsumerRecords.isEmpty`.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.records.is_empty()
    }

    /// Number of records (Java `count`). Same as slice `len` via [`Deref`].
    #[must_use]
    pub fn count(&self) -> usize {
        self.records.len()
    }

    /// Distinct partitions in this batch, in first-seen order.
    #[must_use]
    pub fn partitions(&self) -> Vec<TopicPartition> {
        partitions_from(&self.records, |rec| &rec.topic, |rec| rec.partition)
    }

    /// Records for this partition (Java `records(TopicPartition)`).
    pub fn records(
        &self,
        partition: impl Into<TopicPartition>,
    ) -> impl Iterator<Item = &FetchedRecord> {
        let tp = partition.into();
        self.records
            .iter()
            .filter(move |r| r.topic == tp.topic && r.partition == tp.partition)
    }

    /// Records for this topic name (Java `records(String)`).
    pub fn records_for_topic<'a>(
        &'a self,
        topic: &'a str,
    ) -> impl Iterator<Item = &'a FetchedRecord> {
        self.records.iter().filter(move |r| r.topic == topic)
    }

    /// Next offset to consume per partition (Java `nextOffsets`).
    ///
    /// For each partition that has at least one record, this is the last
    /// record's offset plus one, with that record's leader epoch and
    /// [`OffsetAndMetadata::NO_METADATA`]. Partitions appear in first-seen
    /// order. A record at [`i64::MAX`] has no next offset, so that partition
    /// is omitted. A large batch should use [`Self::next_offsets_async`].
    #[must_use]
    pub fn next_offsets(&self) -> Vec<(TopicPartition, OffsetAndMetadata)> {
        next_offsets_from(
            &self.records,
            |rec| &rec.topic,
            |rec| rec.partition,
            |rec| rec.offset,
            |rec| rec.leader_epoch,
        )
    }

    /// Distinct partitions in this batch.
    ///
    /// This is the same first-run scan as [`Self::next_offsets_async`].
    /// First-seen order stays the same.
    #[must_use]
    pub async fn partitions_async(&self) -> Vec<TopicPartition> {
        partitions_from(&self.records, |rec| &rec.topic, |rec| rec.partition)
    }

    /// Next offset to consume per partition.
    ///
    /// The last offset plus one, the leader epoch, and omission of [`i64::MAX`]
    /// stay the same. A later run of a partition still replaces the offset.
    /// Partitions stay in first-seen order.
    #[must_use]
    pub async fn next_offsets_async(&self) -> Vec<(TopicPartition, OffsetAndMetadata)> {
        next_offsets_from(
            &self.records,
            |rec| &rec.topic,
            |rec| rec.partition,
            |rec| rec.offset,
            |rec| rec.leader_epoch,
        )
    }
}

/// Distinct partitions in first-seen order.
///
/// Adjacent records of one partition are one run, so a batch does not hash every record.
pub(crate) fn partitions_from<T>(
    records: &[T],
    topic_of: impl Fn(&T) -> &TopicName,
    partition_of: impl Fn(&T) -> i32,
) -> Vec<TopicPartition> {
    let Some(first) = records.first() else {
        return Vec::new();
    };
    let topic = topic_of(first);
    let partition = partition_of(first);
    let mut cursor = 1usize;
    while let Some(record) = records.get(cursor) {
        if partition_of(record) != partition || topic_of(record) != topic {
            break;
        }
        cursor = cursor.saturating_add(1);
    }
    if cursor == records.len() {
        return vec![TopicPartition::new(topic.clone(), partition)];
    }
    let mut seen_order: Vec<(&TopicName, i32)> = Vec::new();
    let mut seen: HashSet<(&TopicName, i32)> = HashSet::new();
    let _ = seen.insert((topic, partition));
    seen_order.push((topic, partition));
    let mut index = cursor;
    while index < records.len() {
        let Some(first) = records.get(index) else {
            break;
        };
        let topic = topic_of(first);
        let partition = partition_of(first);
        let mut cursor = index.saturating_add(1);
        while let Some(record) = records.get(cursor) {
            if partition_of(record) != partition || topic_of(record) != topic {
                break;
            }
            cursor = cursor.saturating_add(1);
        }
        if seen.insert((topic, partition)) {
            seen_order.push((topic, partition));
        }
        index = cursor;
    }
    seen_order
        .into_iter()
        .map(|(topic, partition)| TopicPartition::new(topic.clone(), partition))
        .collect()
}

/// Last offset plus one for each partition, in first-seen order.
///
/// A later run of a partition replaces the offset. [`i64::MAX`] omits that partition.
pub(crate) fn next_offsets_from<T>(
    records: &[T],
    topic_of: impl Fn(&T) -> &TopicName,
    partition_of: impl Fn(&T) -> i32,
    offset_of: impl Fn(&T) -> i64,
    epoch_of: impl Fn(&T) -> Option<i32>,
) -> Vec<(TopicPartition, OffsetAndMetadata)> {
    let Some(first) = records.first() else {
        return Vec::new();
    };
    let topic = topic_of(first);
    let partition = partition_of(first);
    let mut end = 0usize;
    let mut cursor = 1usize;
    while let Some(record) = records.get(cursor) {
        if partition_of(record) != partition || topic_of(record) != topic {
            break;
        }
        end = cursor;
        cursor = cursor.saturating_add(1);
    }
    if cursor == records.len() {
        let Some(tail) = records.get(end) else {
            return Vec::new();
        };
        let Some(next) = exclusive_fetch_offset(offset_of(tail)) else {
            return Vec::new();
        };
        let mut metadata = OffsetAndMetadata::new(next);
        if let Some(epoch) = epoch_of(tail) {
            metadata = metadata.with_leader_epoch(epoch);
        }
        return vec![(TopicPartition::new(topic.clone(), partition), metadata)];
    }
    let Some(tail) = records.get(end) else {
        return Vec::new();
    };
    let mut last: Vec<(&TopicName, i32, i64, Option<i32>)> = Vec::new();
    let mut slots: HashMap<(&TopicName, i32), usize> = HashMap::new();
    last.push((topic, partition, offset_of(tail), epoch_of(tail)));
    let _ = slots.insert((topic, partition), 0);
    let mut index = cursor;
    while index < records.len() {
        let Some(first) = records.get(index) else {
            break;
        };
        let topic = topic_of(first);
        let partition = partition_of(first);
        let mut end = index;
        let mut cursor = index.saturating_add(1);
        while let Some(record) = records.get(cursor) {
            if partition_of(record) != partition || topic_of(record) != topic {
                break;
            }
            end = cursor;
            cursor = cursor.saturating_add(1);
        }
        let Some(tail) = records.get(end) else {
            break;
        };
        let offset = offset_of(tail);
        let epoch = epoch_of(tail);
        if let Some(&slot) = slots.get(&(topic, partition)) {
            if let Some(existing) = last.get_mut(slot) {
                existing.2 = offset;
                existing.3 = epoch;
            }
        } else {
            let slot = last.len();
            let _ = slots.insert((topic, partition), slot);
            last.push((topic, partition, offset, epoch));
        }
        index = cursor;
    }
    last.into_iter()
        .filter_map(|(topic, partition, offset, epoch)| {
            next_offset_row(topic, partition, offset, epoch)
        })
        .collect()
}

fn next_offset_row(
    topic: &TopicName,
    partition: i32,
    offset: i64,
    epoch: Option<i32>,
) -> Option<(TopicPartition, OffsetAndMetadata)> {
    let next = exclusive_fetch_offset(offset)?;
    let mut metadata = OffsetAndMetadata::new(next);
    if let Some(epoch) = epoch {
        metadata = metadata.with_leader_epoch(epoch);
    }
    Some((TopicPartition::new(topic.clone(), partition), metadata))
}

impl Deref for ConsumerRecords {
    type Target = [FetchedRecord];

    fn deref(&self) -> &Self::Target {
        &self.records
    }
}

impl AsRef<[FetchedRecord]> for ConsumerRecords {
    fn as_ref(&self) -> &[FetchedRecord] {
        &self.records
    }
}

impl From<Vec<FetchedRecord>> for ConsumerRecords {
    fn from(records: Vec<FetchedRecord>) -> Self {
        Self { records }
    }
}

impl IntoIterator for ConsumerRecords {
    type Item = FetchedRecord;
    type IntoIter = std::vec::IntoIter<FetchedRecord>;

    fn into_iter(self) -> Self::IntoIter {
        self.records.into_iter()
    }
}

impl<'a> IntoIterator for &'a ConsumerRecords {
    type Item = &'a FetchedRecord;
    type IntoIter = std::slice::Iter<'a, FetchedRecord>;

    fn into_iter(self) -> Self::IntoIter {
        self.records.iter()
    }
}

#[cfg(test)]
mod tests;
