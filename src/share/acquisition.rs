//! Which record ranges this member holds, and where they came from.

use super::record::ShareRecord;
use crate::error;
use crate::error::{Error, Result};
use crate::protocol::share::AcknowledgementBatch;
use std::collections::{BTreeMap, HashMap};
use std::time::Instant;

#[derive(Default)]
pub(super) struct PartitionIndex {
    /// Insertion order. Overlapping ranges stay in this order.
    order: Vec<usize>,
    /// `first` offset to run index while ranges on this partition do not overlap.
    by_first: BTreeMap<i64, usize>,
    pub(super) overlapped: bool,
}

impl PartitionIndex {
    /// Start at the run that can cover `first`, including a run that began earlier.
    pub(super) fn covering_starts(
        &self,
        first: i64,
        last: i64,
    ) -> Option<std::collections::btree_map::Range<'_, i64, usize>> {
        let (&start, _) = self.by_first.range(..=first).next_back()?;
        Some(self.by_first.range(start..=last))
    }
}

pub(super) struct TopicRuns {
    pub(super) runs: Vec<AcquisitionRun>,
    pub(super) by_partition: HashMap<i32, PartitionIndex>,
}

impl TopicRuns {
    pub(super) fn new() -> Self {
        Self {
            runs: Vec::new(),
            by_partition: HashMap::new(),
        }
    }

    pub(super) fn len(&self) -> usize {
        self.runs.len()
    }

    pub(super) fn is_empty(&self) -> bool {
        self.runs.is_empty()
    }

    /// Rebuild partition indexes from the stored runs.
    ///
    /// A run that overlaps an earlier one on the same partition drops the
    /// offset map and stays in insertion order. The previous index stays until
    /// the new one is finished.
    fn reindex(&mut self) {
        let mut snapshot = Vec::with_capacity(self.runs.len());
        for run in &self.runs {
            snapshot.push((run.partition, run.first, run.last));
        }
        let mut built: HashMap<i32, PartitionIndex> = HashMap::new();
        for (index, &(partition, first, _)) in snapshot.iter().enumerate() {
            {
                let part = built.entry(partition).or_default();
                part.order.push(index);
                if !part.overlapped {
                    let pred = part
                        .by_first
                        .range(..=first)
                        .next_back()
                        .map(|(_, &pred)| pred);
                    let overlaps = part.by_first.contains_key(&first)
                        || pred.is_some_and(|pred| {
                            snapshot
                                .get(pred)
                                .is_some_and(|&(_, _, prev_last)| prev_last >= first)
                        });
                    if overlaps {
                        part.overlapped = true;
                        part.by_first.clear();
                    } else {
                        let _ = part.by_first.insert(first, index);
                    }
                }
            }
        }
        self.by_partition = built;
    }

    fn retain_runs(&mut self, keep: impl FnMut(&AcquisitionRun) -> bool) {
        self.runs.retain(keep);
        self.reindex();
    }
}

/// Keep pending share records selected by `keep`, in their original order.
pub(super) fn retain_pending_share(
    pending: &mut Vec<ShareRecord>,
    mut keep: impl FnMut(&ShareRecord) -> bool,
) {
    let mut write = 0usize;
    let mut index = 0usize;
    while index < pending.len() {
        let end = index.saturating_add(1024).min(pending.len());
        while index < end {
            let keep_record = pending.get(index).is_some_and(&mut keep);
            if keep_record {
                if write != index {
                    pending.swap(write, index);
                }
                write = write.saturating_add(1);
            }
            index = index.saturating_add(1);
        }
    }
    pending.truncate(write);
}

/// Keep acquisition topics selected by `keep`.
///
/// A topic with no remaining runs is dropped. Topics that stay keep their runs.
pub(super) fn retain_topic_runs(
    map: &mut AcquisitionMap,
    mut keep: impl FnMut(&crate::consumer::TopicName, &AcquisitionRun) -> bool,
) {
    let pending = std::mem::take(map);
    let mut kept = Vec::new();
    for (topic, mut parts) in pending {
        parts.retain_runs(|run| keep(&topic, run));
        if !parts.is_empty() {
            kept.push((topic, parts));
        }
    }
    for (topic, parts) in kept {
        let _stored = map.insert(topic, parts);
    }
}

pub(super) type AcquisitionMap = HashMap<crate::consumer::TopicName, TopicRuns>;

#[derive(Clone, Copy)]
pub(super) struct Acquisition {
    pub(super) node: i32,
    pub(super) delivery_count: i16,
    pub(super) expires_at: Option<Instant>,
}

#[derive(Clone, Copy)]
pub(super) struct AcquisitionRun {
    pub(super) partition: i32,
    pub(super) first: i64,
    pub(super) last: i64,
    pub(super) acquisition: Acquisition,
}

fn same_acquisition(left: &Acquisition, right: &Acquisition) -> bool {
    left.node == right.node
        && left.delivery_count == right.delivery_count
        && left.expires_at == right.expires_at
}

pub(super) fn remember_acquisition(
    map: &mut AcquisitionMap,
    topic: &crate::consumer::TopicName,
    partition: i32,
    offset: i64,
    acquisition: Acquisition,
) {
    if map.get(topic.as_str()).is_none() {
        let _ = map.insert(topic.clone(), TopicRuns::new());
    }
    let Some(topic_runs) = map.get_mut(topic.as_str()) else {
        return;
    };
    if topic_runs
        .by_partition
        .get(&partition)
        .is_some_and(|part| part.overlapped)
    {
        remember_overlapped(topic_runs, partition, offset, acquisition);
    } else {
        remember_indexed(topic_runs, partition, offset, acquisition);
    }
}

/// Record one offset on a partition whose ranges already overlap.
///
/// A following offset extends the earlier run. A preceding offset pulls the
/// next run backward. An offset already stored with the same acquisition is
/// left in place. Any other overlap is split. A gap is stored as its own run,
/// in insertion order.
fn remember_overlapped(
    topic_runs: &mut TopicRuns,
    partition: i32,
    offset: i64,
    acquisition: Acquisition,
) {
    let slots = topic_runs
        .by_partition
        .get(&partition)
        .map(|part| part.order.len())
        .unwrap_or(0);
    for slot in 0..slots {
        let extend = topic_runs
            .by_partition
            .get(&partition)
            .and_then(|part| part.order.get(slot))
            .copied();
        let Some(index) = extend else {
            break;
        };
        if let Some(run) = topic_runs.runs.get_mut(index) {
            if run.partition == partition
                && run.last < i64::MAX
                && run.last.saturating_add(1) == offset
                && same_acquisition(&run.acquisition, &acquisition)
            {
                run.last = offset;
                return;
            }
        }
    }
    for slot in 0..slots {
        let prepend = topic_runs
            .by_partition
            .get(&partition)
            .and_then(|part| part.order.get(slot))
            .copied();
        let Some(index) = prepend else {
            break;
        };
        if let Some(run) = topic_runs.runs.get_mut(index) {
            if run.partition == partition
                && run.first > i64::MIN
                && run.first.saturating_sub(1) == offset
                && same_acquisition(&run.acquisition, &acquisition)
            {
                run.first = offset;
                return;
            }
        }
    }
    for slot in 0..slots {
        let same = topic_runs
            .by_partition
            .get(&partition)
            .and_then(|part| part.order.get(slot))
            .copied();
        let Some(index) = same else {
            break;
        };
        if let Some(run) = topic_runs.runs.get(index) {
            if run.partition == partition
                && run.first <= offset
                && offset <= run.last
                && same_acquisition(&run.acquisition, &acquisition)
            {
                return;
            }
        }
    }
    let mut cover = None;
    for slot in 0..slots {
        let found = topic_runs
            .by_partition
            .get(&partition)
            .and_then(|part| part.order.get(slot))
            .copied();
        let Some(index) = found else {
            break;
        };
        if let Some(run) = topic_runs.runs.get(index) {
            if run.partition == partition && run.first <= offset && offset <= run.last {
                cover = Some(index);
                break;
            }
        }
    }
    if let Some(position) = cover {
        replace_acquired_offset(topic_runs, position, offset, acquisition);
        return;
    }
    let index = topic_runs.runs.len();
    topic_runs.runs.push(AcquisitionRun {
        partition,
        first: offset,
        last: offset,
        acquisition,
    });
    topic_runs
        .by_partition
        .entry(partition)
        .or_default()
        .order
        .push(index);
}

fn remember_indexed(
    topic_runs: &mut TopicRuns,
    partition: i32,
    offset: i64,
    acquisition: Acquisition,
) {
    let extend = topic_runs.by_partition.get(&partition).and_then(|part| {
        part.by_first
            .range(..offset)
            .next_back()
            .map(|(&first, &index)| (first, index))
    });
    if let Some((first, index)) = extend {
        let can_extend = topic_runs.runs.get(index).is_some_and(|run| {
            run.partition == partition
                && run.last < i64::MAX
                && run.last.saturating_add(1) == offset
                && same_acquisition(&run.acquisition, &acquisition)
        });
        if can_extend {
            if let Some(run) = topic_runs.runs.get_mut(index) {
                run.last = offset;
            }
            let succ = topic_runs.by_partition.get(&partition).and_then(|part| {
                part.by_first
                    .range((first.saturating_add(1))..)
                    .next()
                    .map(|(&start, _)| start)
            });
            if succ.is_some_and(|start| start <= offset) {
                if let Some(part) = topic_runs.by_partition.get_mut(&partition) {
                    part.overlapped = true;
                    part.by_first.clear();
                }
            }
            return;
        }
    }
    let prepend = if offset < i64::MAX {
        topic_runs
            .by_partition
            .get(&partition)
            .and_then(|part| part.by_first.get(&offset.saturating_add(1)).copied())
    } else {
        None
    };
    if let Some(index) = prepend {
        let can_prepend = topic_runs.runs.get(index).is_some_and(|run| {
            run.partition == partition
                && run.first > i64::MIN
                && run.first.saturating_sub(1) == offset
                && same_acquisition(&run.acquisition, &acquisition)
        });
        if can_prepend {
            let pred_overlaps = topic_runs
                .by_partition
                .get(&partition)
                .and_then(|part| {
                    part.by_first
                        .range(..offset)
                        .next_back()
                        .map(|(_, &pred)| pred)
                })
                .is_some_and(|pred| {
                    topic_runs
                        .runs
                        .get(pred)
                        .is_some_and(|run| run.last >= offset)
                });
            let old_first = topic_runs.runs.get(index).map(|run| run.first);
            if let Some(run) = topic_runs.runs.get_mut(index) {
                run.first = offset;
            }
            if let Some(part) = topic_runs.by_partition.get_mut(&partition) {
                if let Some(old_first) = old_first {
                    let _ = part.by_first.remove(&old_first);
                }
                let _ = part.by_first.insert(offset, index);
                if pred_overlaps {
                    part.overlapped = true;
                    part.by_first.clear();
                }
            }
            return;
        }
    }
    let cover = topic_runs.by_partition.get(&partition).and_then(|part| {
        part.by_first
            .range(..=offset)
            .next_back()
            .map(|(_, &index)| index)
    });
    if let Some(index) = cover {
        let contained = topic_runs.runs.get(index).is_some_and(|run| {
            run.partition == partition && run.first <= offset && offset <= run.last
        });
        if contained {
            let same = topic_runs
                .runs
                .get(index)
                .is_some_and(|run| same_acquisition(&run.acquisition, &acquisition));
            if !same {
                replace_acquired_offset(topic_runs, index, offset, acquisition);
            }
            return;
        }
    }
    let index = topic_runs.runs.len();
    topic_runs.runs.push(AcquisitionRun {
        partition,
        first: offset,
        last: offset,
        acquisition,
    });
    let part = topic_runs.by_partition.entry(partition).or_default();
    part.order.push(index);
    if part.by_first.insert(offset, index).is_some() {
        part.overlapped = true;
        part.by_first.clear();
    }
}

fn replace_acquired_offset(
    topic_runs: &mut TopicRuns,
    position: usize,
    offset: i64,
    acquisition: Acquisition,
) {
    let Some(run) = topic_runs.runs.get(position) else {
        return;
    };
    let partition = run.partition;
    let first = run.first;
    let last = run.last;
    let old = run.acquisition;
    let _removed = topic_runs.runs.swap_remove(position);
    if first < offset {
        topic_runs.runs.push(AcquisitionRun {
            partition,
            first,
            last: offset.saturating_sub(1),
            acquisition: old,
        });
    }
    topic_runs.runs.push(AcquisitionRun {
        partition,
        first: offset,
        last: offset,
        acquisition,
    });
    if offset < last {
        topic_runs.runs.push(AcquisitionRun {
            partition,
            first: offset.saturating_add(1),
            last,
            acquisition: old,
        });
    }
    topic_runs.reindex();
}

fn acquisition_run(topic_runs: &TopicRuns, partition: i32, offset: i64) -> Option<&AcquisitionRun> {
    let part = topic_runs.by_partition.get(&partition)?;
    if part.overlapped {
        for &index in &part.order {
            let run = topic_runs.runs.get(index)?;
            if run.partition == partition && run.first <= offset && offset <= run.last {
                return Some(run);
            }
        }
        return None;
    }
    let (&_first, &index) = part.by_first.range(..=offset).next_back()?;
    let run = topic_runs.runs.get(index)?;
    (run.partition == partition && run.first <= offset && offset <= run.last).then_some(run)
}

pub(super) fn acquisition_at<'a>(
    map: &'a AcquisitionMap,
    topic: &crate::consumer::TopicName,
    partition: i32,
    offset: i64,
) -> Option<&'a Acquisition> {
    acquisition_run(map.get(topic)?, partition, offset).map(|run| &run.acquisition)
}

/// Reject an acknowledgement whose delivery count is no longer the stored one.
pub(super) fn reject_stale_share_acks(map: &AcquisitionMap, recs: &[ShareRecord]) -> Result<()> {
    for record in recs {
        let acquired = acquisition_at(map, &record.topic, record.partition, record.offset);
        if acquired.is_none_or(|a| a.delivery_count != record.delivery_count) {
            return Err(Error::broker(
                error::INVALID_RECORD_STATE,
                format!(
                    "stale share acknowledgement {}-{}@{}",
                    record.topic, record.partition, record.offset
                ),
            ));
        }
    }
    Ok(())
}

pub(super) fn acquisition_node(
    map: &AcquisitionMap,
    topic: &str,
    partition: i32,
    offset: i64,
) -> Option<i32> {
    acquisition_run(map.get(topic)?, partition, offset).map(|run| run.acquisition.node)
}

pub(super) fn acquisition_node_for_range(
    map: &AcquisitionMap,
    topic: &str,
    partition: i32,
    first: i64,
    last: i64,
) -> Option<i32> {
    if last < first {
        return None;
    }
    let topic_runs = map.get(topic)?;
    let part = topic_runs.by_partition.get(&partition)?;
    if part.overlapped {
        return acquisition_node_along_runs(topic_runs, partition, first, last);
    }
    let mut cursor = first;
    let mut node = None;
    for (_, &index) in part.covering_starts(first, last)? {
        let run = topic_runs.runs.get(index)?;
        if run.last < cursor {
            continue;
        }
        if run.first > cursor || node.is_some_and(|current| current != run.acquisition.node) {
            return None;
        }
        node = Some(run.acquisition.node);
        if run.last >= last {
            return node;
        }
        cursor = run.last + 1;
    }
    None
}

pub(super) fn acquisition_node_along_runs(
    runs: &TopicRuns,
    partition: i32,
    first: i64,
    last: i64,
) -> Option<i32> {
    let mut cursor = first;
    let mut node = None;
    while cursor <= last {
        let covering = acquisition_run(runs, partition, cursor)?;
        if node.is_some_and(|current| current != covering.acquisition.node) {
            return None;
        }
        node = Some(covering.acquisition.node);
        if covering.last >= last || covering.last == i64::MAX {
            return node;
        }
        cursor = covering.last.saturating_add(1);
    }
    node
}

fn span_len(first: i64, last: i64) -> usize {
    if last < first {
        return 0;
    }
    match last
        .checked_sub(first)
        .and_then(|delta| delta.checked_add(1))
    {
        Some(len) => usize::try_from(len).unwrap_or(usize::MAX),
        None => usize::MAX,
    }
}

const COVER_CHUNK: usize = 1024;

fn copy_chunked<T: Copy>(src: &[T]) -> Vec<T> {
    let mut out = Vec::with_capacity(src.len());
    let mut index = 0usize;
    while index < src.len() {
        let end = index.saturating_add(COVER_CHUNK).min(src.len());
        if let Some(slice) = src.get(index..end) {
            out.extend_from_slice(slice);
        }
        index = end;
    }
    out
}

fn merge_sorted<T: Copy + Ord>(items: &mut [T], start: usize, mid: usize, end: usize) {
    let left = copy_chunked(items.get(start..mid).unwrap_or(&[]));
    let right = copy_chunked(items.get(mid..end).unwrap_or(&[]));
    let mut left_index = 0usize;
    let mut right_index = 0usize;
    let mut write = start;
    while left_index < left.len() || right_index < right.len() {
        let take_left = match (left.get(left_index), right.get(right_index)) {
            (Some(left_value), Some(right_value)) => left_value <= right_value,
            (Some(_), None) => true,
            _ => false,
        };
        let value = if take_left {
            let value = left.get(left_index).copied();
            left_index = left_index.saturating_add(1);
            value
        } else {
            let value = right.get(right_index).copied();
            right_index = right_index.saturating_add(1);
            value
        };
        if let (Some(value), Some(slot)) = (value, items.get_mut(write)) {
            *slot = value;
        }
        write = write.saturating_add(1);
    }
}

pub(super) fn sort_chunked<T: Copy + Ord>(items: &mut [T]) {
    if items.len() <= COVER_CHUNK {
        items.sort_unstable();
        return;
    }
    let mut start = 0usize;
    while start < items.len() {
        let end = start.saturating_add(COVER_CHUNK).min(items.len());
        if let Some(slice) = items.get_mut(start..end) {
            slice.sort_unstable();
        }
        start = end;
    }
    let mut width = COVER_CHUNK;
    while width < items.len() {
        let mut start = 0usize;
        while start < items.len() {
            let mid = start.saturating_add(width).min(items.len());
            let end = mid.saturating_add(width).min(items.len());
            if mid > start && end > mid {
                merge_sorted(items, start, mid, end);
            }
            start = end;
        }
        if width >= items.len() || width > usize::MAX / 2 {
            break;
        }
        width = width.saturating_mul(2);
    }
}

fn dedup_i128_coords(coords: &mut Vec<i128>) {
    if coords.len() <= 1 {
        return;
    }
    let mut write = 1usize;
    let mut index = 1usize;
    while index < coords.len() {
        let end = index.saturating_add(COVER_CHUNK).min(coords.len());
        while index < end {
            let previous = coords.get(write.saturating_sub(1)).copied();
            let current = coords.get(index).copied();
            if current != previous {
                if let (Some(value), Some(slot)) = (current, coords.get_mut(write)) {
                    *slot = value;
                }
                write = write.saturating_add(1);
            }
            index = index.saturating_add(1);
        }
    }
    coords.truncate(write);
}

/// Sum of each acknowledgement's overlap with each range.
///
/// Overlapping batches stack. The coordinate sweep answers every range together
/// so one partition's runs do not each rescan the whole batch list.
fn covered_lengths(ranges: &[(i64, i64)], sent: &[AcknowledgementBatch]) -> Vec<usize> {
    if ranges.is_empty() {
        return Vec::new();
    }
    if sent.is_empty() {
        return zero_cover_lengths(ranges.len());
    }
    let mut coords = Vec::with_capacity(ranges.len().saturating_add(sent.len()).saturating_mul(2));
    for &(first, last) in ranges {
        if last >= first {
            coords.push(i128::from(first));
            coords.push(i128::from(last) + 1);
        }
    }
    for batch in sent {
        if batch.last_offset >= batch.first_offset {
            coords.push(i128::from(batch.first_offset));
            coords.push(i128::from(batch.last_offset) + 1);
        }
    }
    sort_chunked(&mut coords);
    dedup_i128_coords(&mut coords);
    let mut diff = vec![0_i128; coords.len()];
    for batch in sent {
        if batch.last_offset < batch.first_offset {
            continue;
        }
        let start = i128::from(batch.first_offset);
        let end = i128::from(batch.last_offset) + 1;
        let left = coords.partition_point(|&point| point < start);
        let right = coords.partition_point(|&point| point < end);
        if let Some(slot) = diff.get_mut(left) {
            *slot = slot.saturating_add(1);
        }
        if let Some(slot) = diff.get_mut(right) {
            *slot = slot.saturating_sub(1);
        }
    }
    let mut coverage = 0_i128;
    let mut prefix = vec![0_i128; coords.len()];
    for index in 0..coords.len().saturating_sub(1) {
        coverage = coverage.saturating_add(diff.get(index).copied().unwrap_or(0));
        let left = coords.get(index).copied().unwrap_or(0);
        let right = coords.get(index.saturating_add(1)).copied().unwrap_or(left);
        let gap = coverage.saturating_mul(right.saturating_sub(left));
        let previous = prefix.get(index).copied().unwrap_or(0);
        if let Some(slot) = prefix.get_mut(index.saturating_add(1)) {
            *slot = previous.saturating_add(gap);
        }
    }
    let mut out = Vec::with_capacity(ranges.len());
    for &(first, last) in ranges {
        if last < first {
            out.push(0);
        } else {
            let start = i128::from(first);
            let end = i128::from(last) + 1;
            let left = coords.partition_point(|&point| point < start);
            let right = coords.partition_point(|&point| point < end);
            let total = prefix
                .get(right)
                .copied()
                .unwrap_or(0)
                .saturating_sub(prefix.get(left).copied().unwrap_or(0));
            out.push(usize::try_from(total).unwrap_or(usize::MAX));
        }
    }
    out
}

/// Merge acknowledgement ranges that touch or overlap.
///
/// A gap stays two ranges. Touching ranges become one.
fn merged_sent_cuts(sent: &[AcknowledgementBatch]) -> Vec<(i64, i64)> {
    let mut cuts = Vec::new();
    for batch in sent {
        if batch.last_offset >= batch.first_offset {
            cuts.push((batch.first_offset, batch.last_offset));
        }
    }
    sort_chunked(&mut cuts);
    let mut merged: Vec<(i64, i64)> = Vec::new();
    for (start, end) in cuts {
        let touching = merged
            .last()
            .is_some_and(|(_, prev_end)| start <= prev_end.saturating_add(1));
        if touching {
            if let Some((_, prev_end)) = merged.last_mut() {
                if end > *prev_end {
                    *prev_end = end;
                }
            }
        } else {
            merged.push((start, end));
        }
    }
    merged
}

/// Covered and uncovered pieces of one run, in offset order.
///
/// `cuts` is the merged acknowledgement coverage for the whole call, so each
/// run does not sort the batch list again.
fn partial_ack_spans(first: i64, last: i64, cuts: &[(i64, i64)]) -> Vec<(i64, i64, bool)> {
    let mut spans = Vec::new();
    let mut cursor = first;
    let start_at = cuts.partition_point(|&(_, end)| end < first);
    let overlapping = cuts.get(start_at..).unwrap_or(&[]);
    for &(start, end) in overlapping {
        if start > last {
            break;
        }
        let start = start.max(first);
        let end = end.min(last);
        if start > end {
            continue;
        }
        if cursor < start {
            spans.push((cursor, start.saturating_sub(1), false));
        }
        spans.push((start, end, true));
        if end == i64::MAX {
            return spans;
        }
        let next = end.saturating_add(1);
        if next <= end {
            return spans;
        }
        cursor = next;
    }
    if cursor <= last {
        spans.push((cursor, last, false));
    }
    spans
}

fn replace_acquisition_runs(runs: &mut Vec<AcquisitionRun>, kept: Vec<AcquisitionRun>) {
    if kept.len() <= runs.capacity() {
        runs.clear();
        runs.extend(kept);
    } else {
        *runs = kept;
    }
}

/// Copy each run's offsets before coverage is measured.
fn acquisition_ranges(runs: &[AcquisitionRun]) -> Vec<(i64, i64)> {
    let mut ranges = Vec::with_capacity(runs.len());
    for run in runs {
        ranges.push((run.first, run.last));
    }
    ranges
}

fn zero_cover_lengths(len: usize) -> Vec<usize> {
    let mut out = Vec::with_capacity(len);
    while out.len() < len {
        out.push(0);
    }
    out
}

fn drop_covered_runs(
    runs: &mut Vec<AcquisitionRun>,
    partition: i32,
    sent: &[AcknowledgementBatch],
) {
    let ranges = acquisition_ranges(runs);
    let covered_by_run = covered_lengths(&ranges, sent);
    let cuts = merged_sent_cuts(sent);
    let mut kept = Vec::new();
    for (run, covered) in runs.iter().copied().zip(covered_by_run) {
        if run.partition != partition {
            kept.push(run);
        } else {
            let whole = span_len(run.first, run.last);
            if covered == 0 {
                kept.push(run);
            } else if covered < whole {
                for (first, last, is_covered) in partial_ack_spans(run.first, run.last, &cuts) {
                    if !is_covered {
                        kept.push(AcquisitionRun {
                            partition,
                            first,
                            last,
                            acquisition: run.acquisition,
                        });
                    }
                }
            }
        }
    }
    replace_acquisition_runs(runs, kept);
}

pub(super) fn drop_covered_acquisitions(
    topic_runs: &mut TopicRuns,
    partition: i32,
    sent: &[AcknowledgementBatch],
) {
    drop_covered_runs(&mut topic_runs.runs, partition, sent);
    topic_runs.reindex();
}

fn renew_covered_runs(
    runs: &mut Vec<AcquisitionRun>,
    partition: i32,
    sent: &[AcknowledgementBatch],
    expiry: Option<Instant>,
) {
    let ranges = acquisition_ranges(runs);
    let covered_by_run = covered_lengths(&ranges, sent);
    let cuts = merged_sent_cuts(sent);
    let mut kept = Vec::new();
    for (run, covered) in runs.iter().copied().zip(covered_by_run) {
        if run.partition != partition {
            kept.push(run);
        } else {
            let whole = span_len(run.first, run.last);
            if covered == 0 {
                kept.push(run);
            } else if covered >= whole {
                let mut renewed = run;
                renewed.acquisition.expires_at = expiry;
                kept.push(renewed);
            } else {
                for (first, last, is_covered) in partial_ack_spans(run.first, run.last, &cuts) {
                    let mut piece = run;
                    piece.first = first;
                    piece.last = last;
                    if is_covered {
                        piece.acquisition.expires_at = expiry;
                    }
                    kept.push(piece);
                }
            }
        }
    }
    replace_acquisition_runs(runs, kept);
}

pub(super) fn renew_covered_acquisitions(
    topic_runs: &mut TopicRuns,
    partition: i32,
    sent: &[AcknowledgementBatch],
    expiry: Option<Instant>,
) {
    renew_covered_runs(&mut topic_runs.runs, partition, sent, expiry);
    topic_runs.reindex();
}

pub(super) fn count_covered_acquisitions(
    topic_runs: &TopicRuns,
    partition: i32,
    sent: &[AcknowledgementBatch],
) -> usize {
    let Some(indexes) = topic_runs.by_partition.get(&partition) else {
        return 0;
    };
    let ranges: Vec<(i64, i64)> = indexes
        .order
        .iter()
        .filter_map(|&index| topic_runs.runs.get(index).map(|run| (run.first, run.last)))
        .collect();
    covered_lengths(&ranges, sent)
        .into_iter()
        .fold(0usize, usize::saturating_add)
}

pub(super) fn acquisition_count(map: &AcquisitionMap) -> usize {
    map.values()
        .map(|runs| {
            runs.runs
                .iter()
                .map(|run| span_len(run.first, run.last))
                .fold(0usize, usize::saturating_add)
        })
        .sum()
}

// Logical key/value storage plus a conservative hash-entry allowance. Record
// buffers and outstanding acquisition metadata share the configured allowance.
/// Bytes of stored acquisition metadata.
pub(super) fn share_acquisition_metadata_bytes(acquisitions: &AcquisitionMap) -> usize {
    let mut sum = 0usize;
    for (topic, parts) in acquisitions {
        sum = sum
            .saturating_add(acquisition_storage_bytes(topic.as_str()).saturating_mul(parts.len()));
    }
    sum
}

pub(super) fn acquisition_storage_bytes(topic: &str) -> usize {
    std::mem::size_of::<crate::consumer::TopicName>()
        .saturating_add(std::mem::size_of::<i32>())
        .saturating_add(std::mem::size_of::<i64>())
        .saturating_add(std::mem::size_of::<Acquisition>())
        .saturating_add(topic.len())
        .saturating_add(32)
}

#[cfg(test)]
mod tests;
