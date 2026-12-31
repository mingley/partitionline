//! WriteTxnMarkers codec.

use super::end_txn::TransactionResult;
use super::remember_topic;
use crate::error::{Error, Result};
use crate::protocol::buf;
use bytes::{Buf, BufMut, BytesMut};
use std::collections::{HashMap, HashSet};
use std::fmt;

/// One topic in a WriteTxnMarkers marker (api 27 v0–2).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WritableTxnMarkerTopic {
    /// Topic name.
    pub name: String,
    /// Partition indexes to write the marker on.
    pub partitions: Vec<i32>,
}

/// A transaction marker with the explicit v2 transaction-version field.
///
/// The legacy marker shape is preserved. Version0/1 omit this ignorable field;
/// version2 writes its signed INT8 value after CoordinatorEpoch (KIP-1228).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WritableTxnMarkerWithVersion {
    /// Existing marker fields.
    pub marker: WritableTxnMarker,
    /// Signed TransactionVersion; the schema default is zero.
    pub transaction_version: i8,
}

impl WritableTxnMarkerWithVersion {
    /// Pair an existing marker with its explicit transaction version.
    #[must_use]
    pub const fn new(marker: WritableTxnMarker, transaction_version: i8) -> Self {
        Self {
            marker,
            transaction_version,
        }
    }
}

/// Legacy transaction-marker fields in WriteTxnMarkers v0–2.
///
/// v0 is classic; v1/v2 are flexible. The legacy encoder uses the v2
/// schema default zero. [`WritableTxnMarkerWithVersion`] retains an explicit
/// signed `TransactionVersion` (KIP-1228).
///
/// [`std::fmt::Display`] is Java `WriteTxnMarkersRequest.TxnMarkerEntry.toString`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WritableTxnMarker {
    /// Producer id.
    pub producer_id: i64,
    /// Producer epoch.
    pub producer_epoch: i16,
    /// `true` is [`TransactionResult::Commit`], `false` is
    /// [`TransactionResult::Abort`] (Java `TransactionResult.id`).
    pub transaction_result: bool,
    /// Topics and partitions that receive the marker.
    pub topics: Vec<WritableTxnMarkerTopic>,
    /// Transaction coordinator epoch.
    pub coordinator_epoch: i32,
}

impl WritableTxnMarker {
    /// Java `WriteTxnMarkersRequest.TxnMarkerEntry.partitions`.
    ///
    /// Each `(topic, partition)` in request order. Duplicate pairs are
    /// kept (Java `ArrayList`).
    #[must_use]
    pub fn partitions(&self) -> Vec<(String, i32)> {
        let mut partitions = Vec::new();
        for topic in &self.topics {
            for &partition in &topic.partitions {
                partitions.push((topic.name.clone(), partition));
            }
        }
        partitions
    }

    /// Java `WriteTxnMarkersRequest.Builder(List)` one marker.
    ///
    /// Groups `(topic, partition)` by name. A later entry for the same
    /// topic appends (Java `HashMap.getOrDefault` then
    /// `partitionIndexes().add`). Topic order is first-seen (Java
    /// `HashMap.values` order is unspecified). Duplicate partitions for
    /// the same pair are kept (`ArrayList` of `PartitionIndexes`).
    /// Version pin is [`WriteTxnMarkersRequest::builder`].
    #[must_use]
    pub fn from_partitions<'a, I>(
        producer_id: i64,
        producer_epoch: i16,
        coordinator_epoch: i32,
        transaction_result: bool,
        partitions: I,
    ) -> Self
    where
        I: IntoIterator<Item = (&'a str, i32)>,
    {
        let mut groups: Vec<(String, Vec<i32>)> = Vec::new();
        let mut slots = HashMap::new();
        for (topic, partition) in partitions {
            remember_topic(&mut groups, &mut slots, topic, partition);
        }
        Self {
            producer_id,
            producer_epoch,
            transaction_result,
            topics: groups
                .into_iter()
                .map(|(name, partitions)| WritableTxnMarkerTopic { name, partitions })
                .collect(),
            coordinator_epoch,
        }
    }

    /// Per-partition result with the same layout and `error_code`.
    #[must_use]
    pub fn result(&self, error_code: i16) -> WritableTxnMarkerResult {
        WritableTxnMarkerResult {
            producer_id: self.producer_id,
            topics: self
                .topics
                .iter()
                .map(|t| WritableTxnMarkerTopicResult {
                    name: t.name.clone(),
                    partitions: t
                        .partitions
                        .iter()
                        .map(|&partition_index| WritableTxnMarkerPartitionResult {
                            partition_index,
                            error_code,
                        })
                        .collect(),
                })
                .collect(),
        }
    }
}

impl fmt::Display for WritableTxnMarker {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("TxnMarkerEntry{producerId=")?;
        write!(f, "{}", self.producer_id)?;
        f.write_str(", producerEpoch=")?;
        write!(f, "{}", self.producer_epoch)?;
        f.write_str(", coordinatorEpoch=")?;
        write!(f, "{}", self.coordinator_epoch)?;
        f.write_str(", result=")?;
        f.write_str(TransactionResult::from_id(self.transaction_result).as_str())?;
        f.write_str(", partitions=[")?;
        let mut first = true;
        for topic in &self.topics {
            for partition in &topic.partitions {
                if !first {
                    f.write_str(", ")?;
                }
                first = false;
                write!(f, "{}-{}", topic.name, partition)?;
            }
        }
        f.write_str("]}")
    }
}

/// Java `WriteTxnMarkersRequest` helpers.
pub struct WriteTxnMarkersRequest;

impl WriteTxnMarkersRequest {
    /// Java `WriteTxnMarkersRequest.getErrorResponse`.
    ///
    /// One error on every request partition. Inner `HashMap.put` keeps
    /// the last `(topic, partition)` per marker (duplicate pairs are not
    /// kept). A later marker overwrites an earlier one for the same
    /// producer id (Java outer `HashMap.put`). Producer order is
    /// first-seen (Java outer `HashMap.entrySet` order is unspecified).
    /// Topic grouping is [`WriteTxnMarkersResponse::from_errors`]
    /// (append; first-seen topic order). Empty topics are dropped.
    /// Distinct from [`WritableTxnMarker::result`], which copies the
    /// request layout (`ArrayList` duplicates and empty topics). The
    /// Java `throttleTimeMs` argument is unused (no throttle field).
    /// This is not [`Self::builder`].
    #[must_use]
    pub fn error_response(
        markers: &[WritableTxnMarker],
        error_code: i16,
    ) -> Vec<WritableTxnMarkerResult> {
        let mut producer_order: Vec<i64> = Vec::new();
        let mut by_producer: HashMap<i64, Vec<(&str, i32)>> = HashMap::new();
        for marker in markers {
            let mut partition_order: Vec<(&str, i32)> = Vec::new();
            let mut seen: HashMap<&str, HashSet<i32>> = HashMap::new();
            for topic in &marker.topics {
                let name = topic.name.as_str();
                if !seen.contains_key(name) {
                    let _ = seen.insert(name, HashSet::new());
                }
                let Some(parts) = seen.get_mut(name) else {
                    continue;
                };
                for &partition in &topic.partitions {
                    if !parts.insert(partition) {
                        continue;
                    }
                    partition_order.push((name, partition));
                }
            }
            if by_producer
                .insert(marker.producer_id, partition_order)
                .is_none()
            {
                producer_order.push(marker.producer_id);
            }
        }
        let grouped = producer_order
            .into_iter()
            .filter_map(|producer_id| {
                by_producer
                    .remove(&producer_id)
                    .map(|parts| (producer_id, parts))
            })
            .collect::<Vec<_>>();
        WriteTxnMarkersResponse::from_errors(grouped.iter().map(|(producer_id, parts)| {
            (
                *producer_id,
                parts
                    .iter()
                    .map(|(topic, partition)| (*topic, *partition, error_code)),
            )
        }))
    }

    /// Encode [`Self::error_response`] from the caller's topic names.
    ///
    /// A topic that owns several partitions is written once. Duplicate
    /// partitions stay first-wins, and a later marker for the same
    /// producer id replaces that producer's partitions.
    pub fn encode_error_response(
        buf: &mut BytesMut,
        version: i16,
        markers: &[WritableTxnMarker],
        error_code: i16,
    ) -> Result<()> {
        encode_write_txn_markers_error_response(buf, version, markers, error_code)
    }

    /// Java `WriteTxnMarkersRequest.Builder(List markers)`.
    ///
    /// Pins oldest and latest to 1 (`AbstractRequest.Builder(ApiKeys,
    /// short)`). Marker grouping is [`WritableTxnMarker::from_partitions`].
    /// Encode still writes independently of this Builder range (v0 is
    /// still spoken). The data-only Builder uses the full spoken range.
    /// This historical convenience pins v1; the versioned encoder also speaks v2.
    /// This is not [`Self::error_response`] /
    /// [`WritableTxnMarker::from_partitions`].
    #[must_use]
    pub const fn builder() -> (i16, i16) {
        (1, 1)
    }
}

/// One partition in a WriteTxnMarkers response.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WritableTxnMarkerPartitionResult {
    /// Partition index.
    pub partition_index: i32,
    /// Kafka error code (`0` is success).
    pub error_code: i16,
}

/// One topic in a WriteTxnMarkers response.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WritableTxnMarkerTopicResult {
    /// Topic name.
    pub name: String,
    /// Per-partition results.
    pub partitions: Vec<WritableTxnMarkerPartitionResult>,
}

/// One marker in a WriteTxnMarkers response.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WritableTxnMarkerResult {
    /// Producer id from the request.
    pub producer_id: i64,
    /// Per-topic results.
    pub topics: Vec<WritableTxnMarkerTopicResult>,
}

/// Java `WriteTxnMarkersResponse` helpers.
pub struct WriteTxnMarkersResponse;

impl WriteTxnMarkersResponse {
    /// Java `WriteTxnMarkersResponse.errorCounts`.
    ///
    /// Counts partition-level error codes (including `NONE`).
    #[must_use]
    pub fn error_counts(markers: &[WritableTxnMarkerResult]) -> HashMap<i16, i32> {
        let mut counts = HashMap::new();
        for marker in markers {
            for topic in &marker.topics {
                for partition in &topic.partitions {
                    let count = counts.entry(partition.error_code).or_insert(0);
                    *count += 1;
                }
            }
        }
        counts
    }

    /// Java `WriteTxnMarkersResponse.errorsByProducerId`.
    ///
    /// Each producer id maps to `(topic, partition)` error codes. A later
    /// marker overwrites an earlier one for the same producer id (Java
    /// `HashMap.put`). A later partition overwrites an earlier one for
    /// the same pair.
    #[must_use]
    pub fn errors_by_producer_id(
        markers: &[WritableTxnMarkerResult],
    ) -> HashMap<i64, HashMap<(String, i32), i16>> {
        let mut errors = HashMap::new();
        for marker in markers {
            let mut scratch: HashMap<&str, HashMap<i32, i16>> = HashMap::new();
            for topic in &marker.topics {
                let parts = scratch.entry(topic.name.as_str()).or_default();
                for partition in &topic.partitions {
                    let _prev = parts.insert(partition.partition_index, partition.error_code);
                }
            }
            let mut topic_partition_errors = HashMap::new();
            for (topic, parts) in scratch {
                for (partition, error_code) in parts {
                    let _prev =
                        topic_partition_errors.insert((topic.to_owned(), partition), error_code);
                }
            }
            let _prev = errors.insert(marker.producer_id, topic_partition_errors);
        }
        errors
    }

    /// Java `WriteTxnMarkersResponse(Map)`.
    ///
    /// Groups each producer's `(topic, partition, error)` triples by
    /// topic name. A later entry for the same topic appends (Java
    /// `HashMap.getOrDefault` then `partitions().add`). Topic order
    /// within a producer is first-seen (Java `HashMap.values` order is
    /// unspecified). Producer order is iterator order (Java outer
    /// `HashMap.entrySet` order is unspecified). Java outer map keys
    /// are unique; this helper emits one marker per outer entry.
    /// Duplicate partitions for the same pair are kept (`ArrayList`).
    #[must_use]
    pub fn from_errors<'a, I, J>(errors: I) -> Vec<WritableTxnMarkerResult>
    where
        I: IntoIterator<Item = (i64, J)>,
        J: IntoIterator<Item = (&'a str, i32, i16)>,
    {
        let mut markers = Vec::new();
        for (producer_id, partitions) in errors {
            let mut groups: Vec<(String, Vec<WritableTxnMarkerPartitionResult>)> = Vec::new();
            let mut slots = HashMap::new();
            for (topic, partition_index, error_code) in partitions {
                remember_topic(
                    &mut groups,
                    &mut slots,
                    topic,
                    WritableTxnMarkerPartitionResult {
                        partition_index,
                        error_code,
                    },
                );
            }
            markers.push(WritableTxnMarkerResult {
                producer_id,
                topics: groups
                    .into_iter()
                    .map(|(name, partitions)| WritableTxnMarkerTopicResult { name, partitions })
                    .collect(),
            });
        }
        markers
    }
}

/// Whether WriteTxnMarkers uses compact arrays/strings and tagged fields.
///
/// v0 is classic; v1/v2 are flexible (`flexibleVersions: "1+"`).
/// v2 adds signed `TransactionVersion` after `CoordinatorEpoch`.
fn write_txn_markers_flexible(version: i16) -> Result<bool> {
    match version {
        0 => Ok(false),
        1 | 2 => Ok(true),
        other => Err(Error::protocol(format!(
            "WriteTxnMarkers version {other} is not implemented"
        ))),
    }
}

/// Encode legacy marker fields at version0/1, or version2 with default0.
///
/// Use [`encode_write_txn_markers_request_with_transaction_versions`] to send
/// explicit v2 values. Ordinary public Admin force-abort uses default zero,
/// matching the official AbortTransactionHandler.
pub fn encode_write_txn_markers_request(
    buf: &mut BytesMut,
    version: i16,
    markers: &[WritableTxnMarker],
) -> Result<()> {
    encode_write_txn_markers_request_items(
        buf,
        version,
        markers.len(),
        markers.iter().map(|marker| (marker, 0)),
    )
}

/// Encode explicit transaction versions, omitted on version0/1 as ignorable.
pub fn encode_write_txn_markers_request_with_transaction_versions(
    buf: &mut BytesMut,
    version: i16,
    markers: &[WritableTxnMarkerWithVersion],
) -> Result<()> {
    encode_write_txn_markers_request_items(
        buf,
        version,
        markers.len(),
        markers
            .iter()
            .map(|item| (&item.marker, item.transaction_version)),
    )
}

fn encode_write_txn_markers_request_items<'a>(
    buf: &mut BytesMut,
    version: i16,
    count: usize,
    markers: impl Iterator<Item = (&'a WritableTxnMarker, i8)>,
) -> Result<()> {
    let flexible = write_txn_markers_flexible(version)?;
    buf::put_array_len(buf, flexible, Some(count))?;
    for (marker, transaction_version) in markers {
        buf.put_i64(marker.producer_id);
        buf.put_i16(marker.producer_epoch);
        buf.put_u8(u8::from(marker.transaction_result));
        let topics = &marker.topics;
        buf::put_array_len(buf, flexible, Some(topics.len()))?;
        for topic in topics {
            write_txn_marker_topic(buf, flexible, topic)?;
        }
        buf.put_i32(marker.coordinator_epoch);
        if version >= 2 {
            buf.put_i8(transaction_version);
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

fn write_txn_marker_topic(
    buf: &mut BytesMut,
    flexible: bool,
    topic: &WritableTxnMarkerTopic,
) -> Result<()> {
    buf::put_string(buf, flexible, Some(&topic.name))?;
    let partitions = &topic.partitions;
    buf::put_array_len(buf, flexible, Some(partitions.len()))?;
    for partition in partitions {
        buf.put_i32(*partition);
    }
    if flexible {
        buf::put_empty_tagged_fields(buf);
    }
    Ok(())
}

/// Decode the unchanged legacy marker shape at version0/1.
///
/// Version2 is deliberately rejected here: its field cannot be represented in
/// this type. The versioned decoder retains it explicitly.
pub fn decode_write_txn_markers_request<B: Buf>(
    buf: &mut B,
    version: i16,
) -> Result<Vec<WritableTxnMarker>> {
    if version != 0 && version != 1 {
        return Err(Error::protocol(
            "legacy WriteTxnMarkers decoder supports0/1",
        ));
    }
    decode_write_txn_markers_request_items(buf, version, |marker, _| marker)
}

/// Decode version0/1/2 retaining the transaction version (default0 before2).
pub fn decode_write_txn_markers_request_with_transaction_versions<B: Buf>(
    buf: &mut B,
    version: i16,
) -> Result<Vec<WritableTxnMarkerWithVersion>> {
    decode_write_txn_markers_request_items(buf, version, WritableTxnMarkerWithVersion::new)
}

fn txn_marker_count<B: Buf>(buf: &B, count: usize, minimum: usize) -> Result<()> {
    if count
        .checked_mul(minimum)
        .is_none_or(|bytes| bytes > buf.remaining())
    {
        return Err(Error::protocol(
            "WriteTxnMarkers count exceeds remaining input",
        ));
    }
    Ok(())
}

fn txn_marker_array_len<B: Buf>(buf: &mut B, flexible: bool) -> Result<usize> {
    buf::get_array_len(buf, flexible)?
        .ok_or_else(|| Error::protocol("WriteTxnMarkers nonnullable array is null"))
}

fn decode_write_txn_markers_request_items<B: Buf, T>(
    buf: &mut B,
    version: i16,
    mut project: impl FnMut(WritableTxnMarker, i8) -> T,
) -> Result<Vec<T>> {
    let flexible = write_txn_markers_flexible(version)?;
    let n = txn_marker_array_len(buf, flexible)?;
    txn_marker_count(
        buf,
        n,
        if version == 2 {
            18
        } else if flexible {
            17
        } else {
            19
        },
    )?;
    let mut markers = Vec::with_capacity(n);
    for _ in 0..n {
        let producer_id = buf::get_i64(buf)?;
        let producer_epoch = buf::get_i16(buf)?;
        let transaction_result = buf::get_bool(buf)?;
        let tn = txn_marker_array_len(buf, flexible)?;
        txn_marker_count(buf, tn, if flexible { 3 } else { 6 })?;
        let mut topics = Vec::with_capacity(tn);
        for _ in 0..tn {
            let name = buf::get_string(buf, flexible)?
                .ok_or_else(|| Error::protocol("WriteTxnMarkers nonnullable topic name is null"))?;
            let pn = txn_marker_array_len(buf, flexible)?;
            txn_marker_count(buf, pn, 4)?;
            let mut partitions = Vec::with_capacity(pn);
            for _ in 0..pn {
                partitions.push(buf::get_i32(buf)?);
            }
            if flexible {
                buf::skip_tagged_fields(buf)?;
            }
            topics.push(WritableTxnMarkerTopic { name, partitions });
        }
        let coordinator_epoch = buf::get_i32(buf)?;
        let transaction_version = if version >= 2 { buf::get_i8(buf)? } else { 0 };
        if flexible {
            buf::skip_tagged_fields(buf)?;
        }
        markers.push(project(
            WritableTxnMarker {
                producer_id,
                producer_epoch,
                transaction_result,
                topics,
                coordinator_epoch,
            },
            transaction_version,
        ));
    }
    if flexible {
        buf::skip_tagged_fields(buf)?;
    }
    Ok(markers)
}

/// Encode WriteTxnMarkers v0 classic or the identical v1/v2 flexible response.
pub fn encode_write_txn_markers_response(
    buf: &mut BytesMut,
    version: i16,
    markers: &[WritableTxnMarkerResult],
) -> Result<()> {
    let flexible = write_txn_markers_flexible(version)?;
    buf::put_array_len(buf, flexible, Some(markers.len()))?;
    for m in markers {
        buf.put_i64(m.producer_id);
        buf::put_array_len(buf, flexible, Some(m.topics.len()))?;
        for topic in &m.topics {
            write_txn_marker_result_topic(buf, flexible, topic)?;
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

struct BorrowedTxnMarkerError<'a> {
    producer_id: i64,
    topics: Vec<(&'a str, Vec<(i32, i16)>)>,
}

fn encode_write_txn_markers_error_response(
    buf: &mut BytesMut,
    version: i16,
    markers: &[WritableTxnMarker],
    error_code: i16,
) -> Result<()> {
    let flexible = write_txn_markers_flexible(version)?;
    let mut producer_order: Vec<i64> = Vec::new();
    let mut by_producer: HashMap<i64, Vec<(&str, i32)>> = HashMap::new();
    for marker in markers {
        let mut partition_order: Vec<(&str, i32)> = Vec::new();
        let mut seen_parts: HashMap<&str, HashSet<i32>> = HashMap::new();
        for topic in &marker.topics {
            let name = topic.name.as_str();
            if !seen_parts.contains_key(name) {
                let _ = seen_parts.insert(name, HashSet::new());
            }
            let Some(parts) = seen_parts.get_mut(name) else {
                continue;
            };
            for &partition in &topic.partitions {
                if !parts.insert(partition) {
                    continue;
                }
                partition_order.push((name, partition));
            }
        }
        if by_producer
            .insert(marker.producer_id, partition_order)
            .is_none()
        {
            producer_order.push(marker.producer_id);
        }
    }
    let grouped = producer_order
        .into_iter()
        .filter_map(|producer_id| {
            let parts = by_producer.remove(&producer_id)?;
            let mut topics: Vec<(&str, Vec<(i32, i16)>)> = Vec::new();
            let mut slots: HashMap<&str, usize> = HashMap::new();
            for (topic, partition) in parts {
                if let Some(&slot) = slots.get(topic) {
                    if let Some((_, stored)) = topics.get_mut(slot) {
                        stored.push((partition, error_code));
                        continue;
                    }
                }
                let slot = topics.len();
                let _ = slots.insert(topic, slot);
                topics.push((topic, vec![(partition, error_code)]));
            }
            Some(BorrowedTxnMarkerError {
                producer_id,
                topics,
            })
        })
        .collect::<Vec<_>>();
    buf::put_array_len(buf, flexible, Some(grouped.len()))?;
    for marker in &grouped {
        buf.put_i64(marker.producer_id);
        buf::put_array_len(buf, flexible, Some(marker.topics.len()))?;
        for (name, parts) in &marker.topics {
            buf::put_string(buf, flexible, Some(name))?;
            buf::put_array_len(buf, flexible, Some(parts.len()))?;
            for (partition, code) in parts {
                buf.put_i32(*partition);
                buf.put_i16(*code);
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
    }
    if flexible {
        buf::put_empty_tagged_fields(buf);
    }
    Ok(())
}

fn write_txn_marker_result_topic(
    buf: &mut BytesMut,
    flexible: bool,
    topic: &WritableTxnMarkerTopicResult,
) -> Result<()> {
    buf::put_string(buf, flexible, Some(&topic.name))?;
    buf::put_array_len(buf, flexible, Some(topic.partitions.len()))?;
    for partition in &topic.partitions {
        buf.put_i32(partition.partition_index);
        buf.put_i16(partition.error_code);
        if flexible {
            buf::put_empty_tagged_fields(buf);
        }
    }
    if flexible {
        buf::put_empty_tagged_fields(buf);
    }
    Ok(())
}

/// Decode WriteTxnMarkers v0 classic or the identical v1/v2 flexible response.
pub fn decode_write_txn_markers_response<B: Buf>(
    buf: &mut B,
    version: i16,
) -> Result<Vec<WritableTxnMarkerResult>> {
    let flexible = write_txn_markers_flexible(version)?;
    let n = txn_marker_array_len(buf, flexible)?;
    txn_marker_count(buf, n, if flexible { 10 } else { 12 })?;
    let mut markers = Vec::with_capacity(n);
    for _ in 0..n {
        let producer_id = buf::get_i64(buf)?;
        let tn = txn_marker_array_len(buf, flexible)?;
        txn_marker_count(buf, tn, if flexible { 3 } else { 6 })?;
        let mut topics = Vec::with_capacity(tn);
        for _ in 0..tn {
            let name = buf::get_string(buf, flexible)?
                .ok_or_else(|| Error::protocol("WriteTxnMarkers nonnullable topic name is null"))?;
            let pn = txn_marker_array_len(buf, flexible)?;
            txn_marker_count(buf, pn, if flexible { 7 } else { 6 })?;
            let mut partitions = Vec::with_capacity(pn);
            for _ in 0..pn {
                let partition_index = buf::get_i32(buf)?;
                let error_code = buf::get_i16(buf)?;
                if flexible {
                    buf::skip_tagged_fields(buf)?;
                }
                partitions.push(WritableTxnMarkerPartitionResult {
                    partition_index,
                    error_code,
                });
            }
            if flexible {
                buf::skip_tagged_fields(buf)?;
            }
            topics.push(WritableTxnMarkerTopicResult { name, partitions });
        }
        if flexible {
            buf::skip_tagged_fields(buf)?;
        }
        markers.push(WritableTxnMarkerResult {
            producer_id,
            topics,
        });
    }
    if flexible {
        buf::skip_tagged_fields(buf)?;
    }
    Ok(markers)
}

#[cfg(test)]
mod tests;
