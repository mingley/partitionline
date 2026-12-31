//! Grouping acknowledgements by broker and offset range.

use super::acquisition::{
    acquisition_node, acquisition_node_along_runs, acquisition_node_for_range, sort_chunked,
    AcquisitionMap,
};
use super::record::ShareRecord;
use crate::error;
use crate::error::{Error, Result};
use crate::protocol::share::{AcknowledgementBatch, ShareAckTopic};
use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::Arc;

/// One topic name is shared by every partition acknowledged for that topic.
pub(super) type AckPartition = (Arc<str>, i32, Vec<AcknowledgementBatch>);

#[cfg(test)]
fn sent_ack_batches_by_id(
    topics: &[ShareAckTopic],
    topic_id: [u8; 16],
    partition: i32,
) -> &[AcknowledgementBatch] {
    topics
        .iter()
        .find(|topic| topic.topic_id == topic_id)
        .and_then(|topic| topic.partitions.iter().find(|(part, _)| *part == partition))
        .map(|(_, batches)| batches.as_slice())
        .unwrap_or(&[])
}

#[cfg(test)]
fn drop_sent_ack_batches(
    partitions: &mut Vec<AckPartition>,
    topic: &str,
    partition: i32,
    sent: &[AcknowledgementBatch],
) {
    partitions.retain_mut(|(name, part, batches)| {
        if name.as_ref() != topic || *part != partition {
            return true;
        }
        batches.retain(|batch| !sent.contains(batch));
        !batches.is_empty()
    });
}

/// First batch list for each `(topic id, partition)` in a ShareAcknowledge request.
///
/// A repeated partition keeps the earlier list.
pub(super) fn index_sent_ack_batches(
    topics: &[ShareAckTopic],
) -> HashMap<([u8; 16], i32), &[AcknowledgementBatch]> {
    let mut index = HashMap::with_capacity(topics.iter().map(|topic| topic.partitions.len()).sum());
    for topic in topics {
        for (partition, batches) in &topic.partitions {
            let _ = index
                .entry((topic.topic_id, *partition))
                .or_insert(batches.as_slice());
        }
    }
    index
}

/// Positions of every pending acknowledgement for one topic and partition.
///
/// The same partition can appear more than once when its offsets came from
/// different ranges.
pub(super) fn index_ack_partition_slots(
    partitions: &[AckPartition],
) -> HashMap<Arc<str>, HashMap<i32, Vec<usize>>> {
    let mut slots: HashMap<Arc<str>, HashMap<i32, Vec<usize>>> = HashMap::new();
    for (index, (name, partition, _)) in partitions.iter().enumerate() {
        if let Some(parts) = slots.get_mut(name.as_ref()) {
            parts.entry(*partition).or_default().push(index);
        } else {
            let mut parts = HashMap::new();
            let _previous = parts.insert(*partition, vec![index]);
            let _previous = slots.insert(Arc::clone(name), parts);
        }
    }
    slots
}

#[derive(Clone, Copy)]
struct AckBatchKey<'a> {
    first: i64,
    last: i64,
    types: &'a [i8],
}

impl PartialEq for AckBatchKey<'_> {
    fn eq(&self, other: &Self) -> bool {
        self.first == other.first && self.last == other.last && self.types == other.types
    }
}

impl Eq for AckBatchKey<'_> {}

impl std::hash::Hash for AckBatchKey<'_> {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        self.first.hash(state);
        self.last.hash(state);
        self.types.hash(state);
    }
}

fn ack_batch_key(batch: &AcknowledgementBatch) -> AckBatchKey<'_> {
    AckBatchKey {
        first: batch.first_offset,
        last: batch.last_offset,
        types: batch.types.as_slice(),
    }
}

/// Remove batches that were acknowledged, leaving emptied rows for one later compact.
pub(super) fn clear_indexed_ack_batches(
    partitions: &mut [AckPartition],
    slots: &HashMap<Arc<str>, HashMap<i32, Vec<usize>>>,
    topic: &str,
    partition: i32,
    sent: &[AcknowledgementBatch],
) -> bool {
    let Some(indexes) = slots.get(topic).and_then(|parts| parts.get(&partition)) else {
        return false;
    };
    let mut sent_set = HashSet::with_capacity(sent.len());
    for batch in sent {
        let _ = sent_set.insert(ack_batch_key(batch));
    }
    let mut cleared = false;
    for index in indexes {
        let Some((_, _, batches)) = partitions.get_mut(*index) else {
            continue;
        };
        let before = batches.len();
        let mut write = 0usize;
        for read in 0..batches.len() {
            let keep = batches
                .get(read)
                .is_some_and(|batch| !sent_set.contains(&ack_batch_key(batch)));
            if keep {
                if write != read {
                    batches.swap(write, read);
                }
                write = write.saturating_add(1);
            }
        }
        batches.truncate(write);
        if before > 0 && batches.is_empty() {
            cleared = true;
        }
    }
    cleared
}

pub(super) fn drop_empty_ack_partitions(partitions: &mut Vec<AckPartition>, cleared: bool) {
    if cleared {
        compact_cleared_ack_partitions(partitions);
    }
}

fn compact_cleared_ack_partitions(partitions: &mut Vec<AckPartition>) {
    let mut kept = Vec::with_capacity(partitions.len());
    for part in partitions.drain(..) {
        if !part.2.is_empty() {
            kept.push(part);
        }
    }
    *partitions = kept;
}

/// Route each acknowledgement to the broker that acquired those offsets.
///
/// A later metadata leader is the target of the next fetch. Locks already
/// taken stay on the session that delivered them, including when one
/// partition's offsets came from two brokers.
type AckRoute = BTreeMap<i32, Vec<AckPartition>>;

pub(super) fn single_leader_node(map: &AcquisitionMap, partitions: &[AckPartition]) -> Option<i32> {
    if partitions.len() != 1 {
        return None;
    }
    let (topic, partition, batches) = partitions.first()?;
    if batches.len() != 1 {
        return None;
    }
    let batch = batches.first()?;
    if batch.types.len() != 1 {
        return None;
    }
    acquisition_node_for_range(
        map,
        topic,
        *partition,
        batch.first_offset,
        batch.last_offset,
    )
}

fn group_acks_by_acquisition_node(
    node_of: impl Fn(&str, i32, i64) -> Option<i32>,
    range_node: impl Fn(&str, i32, i64, i64) -> Option<i32>,
    partitions: &[AckPartition],
) -> Result<AckRoute> {
    let mut by_node: AckRoute = BTreeMap::new();
    let mut spare_types = Vec::new();
    for (topic, partition, batches) in partitions {
        let mut node_batches: BTreeMap<i32, Vec<AcknowledgementBatch>> = BTreeMap::new();
        let mut run_types = Vec::new();
        for batch in batches {
            let span = batch
                .last_offset
                .checked_sub(batch.first_offset)
                .and_then(|delta| delta.checked_add(1))
                .ok_or_else(|| Error::protocol("share acknowledgement range is too large"))?;
            if !(1..=1_000_000).contains(&span) {
                return Err(Error::protocol("share acknowledgement range is too large"));
            }
            let span = usize::try_from(span)
                .map_err(|_| Error::protocol("share acknowledgement range is too large"))?;
            let per_offset = if batch.types.len() == 1 {
                None
            } else if batch.types.len() == span {
                Some(batch.types.as_slice())
            } else {
                return Err(Error::protocol(
                    "share acknowledgement type count does not match the range",
                ));
            };
            // One type covers the whole range. Splits still walk each offset
            // for its broker, without storing that type once per offset.
            let single_type = if per_offset.is_none() {
                Some(batch.types.first().copied().ok_or_else(|| {
                    Error::protocol("share acknowledgement type count does not match the range")
                })?)
            } else {
                None
            };
            if let Some(kind) = single_type {
                if let Some(node) =
                    range_node(topic, *partition, batch.first_offset, batch.last_offset)
                {
                    node_batches
                        .entry(node)
                        .or_default()
                        .push(AcknowledgementBatch {
                            first_offset: batch.first_offset,
                            last_offset: batch.last_offset,
                            types: reused_one_ack_type(&mut spare_types, kind),
                        });
                    continue;
                }
            }
            let mut offset = batch.first_offset;
            let mut index = 0usize;
            let mut run_node = None;
            let mut run_first = offset;
            run_types.clear();
            while index < span {
                let node = node_of(topic, *partition, offset).ok_or_else(|| {
                    Error::broker(
                        error::INVALID_RECORD_STATE,
                        format!("stale share acknowledgement {topic}-{partition}@{offset}"),
                    )
                })?;
                let ack_type = match per_offset {
                    Some(types) => *types.get(index).ok_or_else(|| {
                        Error::protocol("share acknowledgement type count does not match the range")
                    })?,
                    None => single_type.ok_or_else(|| {
                        Error::protocol("share acknowledgement type count does not match the range")
                    })?,
                };
                if run_node.is_some_and(|current| current != node) {
                    if let Some(current) = run_node {
                        node_batches.entry(current).or_default().push(ack_run(
                            run_first,
                            offset.saturating_sub(1),
                            single_type,
                            &run_types,
                            &mut spare_types,
                        ));
                    }
                    run_first = offset;
                    run_types.clear();
                }
                run_node = Some(node);
                if single_type.is_none() {
                    run_types.push(ack_type);
                }
                if offset == i64::MAX {
                    break;
                }
                offset = offset.saturating_add(1);
                index += 1;
            }
            if let Some(current) = run_node {
                node_batches.entry(current).or_default().push(ack_run(
                    run_first,
                    batch.last_offset,
                    single_type,
                    &run_types,
                    &mut spare_types,
                ));
            }
        }
        for (node, batches) in node_batches {
            by_node
                .entry(node)
                .or_default()
                .push((Arc::clone(topic), *partition, batches));
        }
    }
    Ok(by_node)
}

fn stale_share_ack(topic: &str, partition: i32, offset: i64) -> Error {
    Error::broker(
        error::INVALID_RECORD_STATE,
        format!("stale share acknowledgement {topic}-{partition}@{offset}"),
    )
}

/// Group acknowledgement batches by the broker that acquired each offset.
///
/// Runs are visited in start order. A broker change starts a new batch, and a gap
/// is still rejected.
pub(super) fn group_acks_from_acquisitions(
    map: &AcquisitionMap,
    partitions: &[AckPartition],
) -> Result<AckRoute> {
    let mut by_node: AckRoute = BTreeMap::new();
    let mut spare_types = Vec::new();
    for (topic, partition, batches) in partitions {
        let overlapped = map.get(topic.as_ref()).filter(|runs| {
            runs.by_partition
                .get(partition)
                .is_some_and(|part| part.overlapped)
        });
        if let Some(runs) = overlapped {
            let one = [(Arc::clone(topic), *partition, batches.clone())];
            let grouped = group_acks_by_acquisition_node(
                |name, part, offset| acquisition_node(map, name, part, offset),
                |_, part, first, last| acquisition_node_along_runs(runs, part, first, last),
                &one,
            )?;
            for (node, parts) in grouped {
                by_node.entry(node).or_default().extend(parts);
            }
            continue;
        }
        let mut node_batches: BTreeMap<i32, Vec<AcknowledgementBatch>> = BTreeMap::new();
        for batch in batches {
            append_ack_batch_from_runs(
                map,
                topic,
                *partition,
                batch,
                &mut node_batches,
                &mut spare_types,
            )?;
        }
        for (node, grouped) in node_batches {
            by_node
                .entry(node)
                .or_default()
                .push((Arc::clone(topic), *partition, grouped));
        }
    }
    Ok(by_node)
}

fn append_ack_batch_from_runs(
    map: &AcquisitionMap,
    topic: &Arc<str>,
    partition: i32,
    batch: &AcknowledgementBatch,
    node_batches: &mut BTreeMap<i32, Vec<AcknowledgementBatch>>,
    spare_types: &mut Vec<Vec<i8>>,
) -> Result<()> {
    let span = batch
        .last_offset
        .checked_sub(batch.first_offset)
        .and_then(|delta| delta.checked_add(1))
        .ok_or_else(|| Error::protocol("share acknowledgement range is too large"))?;
    if !(1..=1_000_000).contains(&span) {
        return Err(Error::protocol("share acknowledgement range is too large"));
    }
    let span = usize::try_from(span)
        .map_err(|_| Error::protocol("share acknowledgement range is too large"))?;
    if batch.types.len() != 1 && batch.types.len() != span {
        return Err(Error::protocol(
            "share acknowledgement type count does not match the range",
        ));
    }
    let single_type = (batch.types.len() == 1)
        .then(|| batch.types.first().copied())
        .flatten();
    let topic_runs = map
        .get(topic.as_ref())
        .ok_or_else(|| stale_share_ack(topic, partition, batch.first_offset))?;
    let starts = topic_runs
        .by_partition
        .get(&partition)
        .and_then(|part| part.covering_starts(batch.first_offset, batch.last_offset))
        .ok_or_else(|| stale_share_ack(topic, partition, batch.first_offset))?;
    let mut cursor = batch.first_offset;
    let mut open: Option<(i32, i64)> = None;
    for (_, &index) in starts {
        let run = topic_runs
            .runs
            .get(index)
            .ok_or_else(|| stale_share_ack(topic, partition, cursor))?;
        let (run_first, run_last, node_id) = (run.first, run.last, run.acquisition.node);
        if run_last < cursor {
            continue;
        }
        if run_first > cursor {
            return Err(stale_share_ack(topic, partition, cursor));
        }
        let end = run_last.min(batch.last_offset);
        if open.is_some_and(|(node, _)| node != node_id) {
            if let Some((node, first)) = open.take() {
                push_ack_run(
                    node_batches,
                    spare_types,
                    batch,
                    node,
                    first,
                    cursor.saturating_sub(1),
                    single_type,
                )?;
            }
        }
        if open.is_none() {
            open = Some((node_id, cursor));
        }
        if end >= batch.last_offset {
            if let Some((node, first)) = open.take() {
                push_ack_run(
                    node_batches,
                    spare_types,
                    batch,
                    node,
                    first,
                    batch.last_offset,
                    single_type,
                )?;
            }
            return Ok(());
        }
        cursor = end + 1;
    }
    Err(stale_share_ack(topic, partition, cursor))
}

fn push_ack_run(
    node_batches: &mut BTreeMap<i32, Vec<AcknowledgementBatch>>,
    spare_types: &mut Vec<Vec<i8>>,
    batch: &AcknowledgementBatch,
    node: i32,
    first: i64,
    last: i64,
    single_type: Option<i8>,
) -> Result<()> {
    let types = if let Some(kind) = single_type {
        reused_one_ack_type(spare_types, kind)
    } else {
        let origin = batch.first_offset;
        let start = usize::try_from(first.saturating_sub(origin)).map_err(|_| {
            Error::protocol("share acknowledgement type count does not match the range")
        })?;
        let end = usize::try_from(last.saturating_sub(origin))
            .map_err(|_| {
                Error::protocol("share acknowledgement type count does not match the range")
            })?
            .saturating_add(1);
        let slice = batch.types.get(start..end).ok_or_else(|| {
            Error::protocol("share acknowledgement type count does not match the range")
        })?;
        finish_ack_run(first, last, slice, spare_types).types
    };
    node_batches
        .entry(node)
        .or_default()
        .push(AcknowledgementBatch {
            first_offset: first,
            last_offset: last,
            types,
        });
    Ok(())
}

fn ack_run(
    first: i64,
    last: i64,
    single_type: Option<i8>,
    types: &[i8],
    spare: &mut Vec<Vec<i8>>,
) -> AcknowledgementBatch {
    if let Some(kind) = single_type {
        return AcknowledgementBatch {
            first_offset: first,
            last_offset: last,
            types: reused_one_ack_type(spare, kind),
        };
    }
    finish_ack_run(first, last, types, spare)
}

fn finish_ack_run(
    first: i64,
    last: i64,
    types: &[i8],
    spare: &mut Vec<Vec<i8>>,
) -> AcknowledgementBatch {
    let collapsed = types
        .first()
        .is_some_and(|kind| types.iter().all(|item| item == kind));
    AcknowledgementBatch {
        first_offset: first,
        last_offset: last,
        types: if let Some(kind) = types.first().copied().filter(|_| collapsed) {
            reused_one_ack_type(spare, kind)
        } else {
            reused_ack_types(spare, types)
        },
    }
}

/// Collapse records into KIP-932 acknowledgement batches.
///
/// Contiguous offsets with the same type become one batch with a single
/// `AcknowledgeType` (applies to the whole range). Gaps start a new batch.
/// Partitions of one topic share that topic's name.
#[cfg(test)]
fn acknowledgement_batches(recs: &[ShareRecord], ack: i8) -> Vec<AckPartition> {
    let mut offsets = Vec::new();
    let mut pairs = Vec::new();
    let mut topic = None;
    let mut types = Vec::new();
    let mut partitions = Vec::new();
    let mut batches = Vec::new();
    acknowledgement_batches_with(
        recs,
        ack,
        &mut offsets,
        &mut pairs,
        &mut topic,
        &mut types,
        &mut partitions,
        &mut batches,
    );
    partitions
}

fn reused_one_ack_type(spare: &mut Vec<Vec<i8>>, kind: i8) -> Vec<i8> {
    let mut types = spare.pop().unwrap_or_default();
    types.clear();
    types.push(kind);
    types
}

fn reused_ack_types(spare: &mut Vec<Vec<i8>>, values: &[i8]) -> Vec<i8> {
    let mut types = spare.pop().unwrap_or_default();
    types.clear();
    types.extend_from_slice(values);
    types
}

fn share_topic_arc(topic: &crate::consumer::TopicName, cached: &mut Option<Arc<str>>) -> Arc<str> {
    if let crate::consumer::TopicName::Heap(shared) = topic {
        return Arc::clone(shared);
    }
    if let Some(name) = cached.as_ref() {
        if name.as_ref() == topic.as_str() {
            return Arc::clone(name);
        }
    }
    let shared = Arc::<str>::from(topic.as_str());
    *cached = Some(Arc::clone(&shared));
    shared
}

#[expect(
    clippy::too_many_arguments,
    reason = "acknowledgement grouping refills the caller's offset, pair, type, partition, and batch lists"
)]
pub(super) fn acknowledgement_batches_with(
    recs: &[ShareRecord],
    ack: i8,
    offsets: &mut Vec<i64>,
    pairs: &mut Vec<(i32, i64)>,
    topic_name: &mut Option<Arc<str>>,
    ack_types: &mut Vec<Vec<i8>>,
    out: &mut Vec<AckPartition>,
    spare_batches: &mut Vec<Vec<AcknowledgementBatch>>,
) {
    out.clear();
    let Some(first) = recs.first() else {
        return;
    };
    if ack_records_share_partition(recs) {
        offsets.clear();
        copy_ack_offsets(offsets, recs.iter().map(|rec| rec.offset));
        let batches = collapse_ack_offsets(offsets, ack, ack_types, spare_batches);
        if batches.is_empty() {
            park_unused_ack_batches(spare_batches, batches);
            return;
        }
        out.push((
            share_topic_arc(&first.topic, topic_name),
            first.partition,
            batches,
        ));
        return;
    }
    if ack_records_share_topic(recs) {
        pairs.clear();
        copy_ack_offsets(pairs, recs.iter().map(|rec| (rec.partition, rec.offset)));
        sort_chunked(pairs);
        let name = share_topic_arc(&first.topic, topic_name);
        let mut start = 0usize;
        while start < pairs.len() {
            let Some(partition) = pairs.get(start).map(|(partition, _)| *partition) else {
                break;
            };
            let mut end = start;
            while pairs.get(end).is_some_and(|(next, _)| *next == partition) {
                end = end.saturating_add(1);
            }
            offsets.clear();
            if let Some(group) = pairs.get(start..end) {
                offsets.extend(group.iter().map(|(_, offset)| *offset));
            }
            let batches = collapse_ack_offsets(offsets, ack, ack_types, spare_batches);
            if batches.is_empty() {
                park_unused_ack_batches(spare_batches, batches);
            } else {
                out.push((Arc::clone(&name), partition, batches));
            }
            start = end;
        }
        return;
    }
    let mut by_part: BTreeMap<crate::consumer::TopicName, BTreeMap<i32, Vec<i64>>> =
        BTreeMap::new();
    for rec in recs {
        if let Some(parts) = by_part.get_mut(&rec.topic) {
            parts.entry(rec.partition).or_default().push(rec.offset);
        } else {
            let mut parts = BTreeMap::new();
            let _ = parts.insert(rec.partition, vec![rec.offset]);
            let _ = by_part.insert(rec.topic.clone(), parts);
        }
    }
    for (topic, parts) in by_part {
        let name = share_topic_arc(&topic, topic_name);
        for (partition, mut offs) in parts {
            let batches = collapse_ack_offsets(&mut offs, ack, ack_types, spare_batches);
            if batches.is_empty() {
                park_unused_ack_batches(spare_batches, batches);
            } else {
                out.push((Arc::clone(&name), partition, batches));
            }
        }
    }
}

/// True when every record names the first record's topic and partition.
fn ack_records_share_partition(recs: &[ShareRecord]) -> bool {
    let Some(first) = recs.first() else {
        return true;
    };
    for rec in recs.iter().skip(1) {
        if rec.topic != first.topic || rec.partition != first.partition {
            return false;
        }
    }
    true
}

/// True when every record names the first record's topic.
fn ack_records_share_topic(recs: &[ShareRecord]) -> bool {
    let Some(first) = recs.first() else {
        return true;
    };
    for rec in recs.iter().skip(1) {
        if rec.topic != first.topic {
            return false;
        }
    }
    true
}

/// Copy one acknowledgement field per record.
fn copy_ack_offsets<T>(out: &mut Vec<T>, values: impl Iterator<Item = T>) {
    out.extend(values);
}

fn park_unused_ack_batches(
    spare: &mut Vec<Vec<AcknowledgementBatch>>,
    mut batches: Vec<AcknowledgementBatch>,
) {
    batches.clear();
    if batches.capacity() > 0 {
        spare.push(batches);
    }
}

fn take_ack_batches(spare: &mut Vec<Vec<AcknowledgementBatch>>) -> Vec<AcknowledgementBatch> {
    let mut batches = spare.pop().unwrap_or_default();
    batches.clear();
    batches
}

fn collapse_ack_offsets(
    offsets: &mut Vec<i64>,
    ack: i8,
    ack_types: &mut Vec<Vec<i8>>,
    spare_batches: &mut Vec<Vec<AcknowledgementBatch>>,
) -> Vec<AcknowledgementBatch> {
    sort_chunked(offsets);
    offsets.dedup();
    let mut batches = take_ack_batches(spare_batches);
    let mut range: Option<(i64, i64)> = None;
    for off in offsets.iter().copied() {
        range = match range {
            None => Some((off, off)),
            Some((start, end)) if off == end.saturating_add(1) => Some((start, off)),
            Some((start, end)) => {
                batches.push(AcknowledgementBatch {
                    first_offset: start,
                    last_offset: end,
                    types: reused_one_ack_type(ack_types, ack),
                });
                Some((off, off))
            }
        };
    }
    if let Some((start, end)) = range {
        batches.push(AcknowledgementBatch {
            first_offset: start,
            last_offset: end,
            types: reused_one_ack_type(ack_types, ack),
        });
    }
    batches
}

#[cfg(test)]
mod tests;
