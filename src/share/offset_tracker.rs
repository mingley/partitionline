//! Spots records that were already returned in this poll.

use std::collections::{BTreeMap, HashMap};

/// Exact record-offset membership for one topic partition.
/// A contiguous run stays inline; gaps use a sorted set of disjoint ranges.
pub(super) struct ShareOffsetTracker {
    pub(super) first: i64,
    pub(super) last: i64,
    #[expect(
        clippy::box_collection,
        reason = "keep contiguous partition cursors compact; only gapped offsets allocate"
    )]
    pub(super) ranges: Option<Box<BTreeMap<i64, i64>>>,
}

impl ShareOffsetTracker {
    pub(super) fn new(offset: i64) -> Self {
        Self {
            first: offset,
            last: offset,
            ranges: None,
        }
    }

    pub(super) fn insert(&mut self, offset: i64) -> bool {
        if self.ranges.is_none() {
            if (self.first..=self.last).contains(&offset) {
                return false;
            }
            if self.last.checked_add(1) == Some(offset) {
                self.last = offset;
                return true;
            }
            if self.first.checked_sub(1) == Some(offset) {
                self.first = offset;
                return true;
            }
            let mut ranges = BTreeMap::new();
            let _ = ranges.insert(self.first, self.last);
            self.ranges = Some(Box::new(ranges));
        }
        let Some(ranges) = self.ranges.as_mut() else {
            return false;
        };
        let previous = ranges
            .range(..=offset)
            .next_back()
            .map(|(&start, &end)| (start, end));
        if previous.is_some_and(|(_, end)| end >= offset) {
            return false;
        }
        let next = ranges
            .range(offset..)
            .next()
            .map(|(&start, &end)| (start, end));
        let join_previous = previous.filter(|(_, end)| end.checked_add(1) == Some(offset));
        let join_next = next.filter(|(start, _)| offset.checked_add(1) == Some(*start));
        match (join_previous, join_next) {
            (Some((start, _)), Some((next_start, next_end))) => {
                let _ = ranges.remove(&next_start);
                let _ = ranges.insert(start, next_end);
            }
            (Some((start, _)), None) => {
                let _ = ranges.insert(start, offset);
            }
            (None, Some((next_start, next_end))) => {
                let _ = ranges.remove(&next_start);
                let _ = ranges.insert(offset, next_end);
            }
            (None, None) => {
                let _ = ranges.insert(offset, offset);
            }
        }
        true
    }
}

pub(super) fn note_share_offset<K: Copy + Eq + std::hash::Hash>(
    cursors: &mut HashMap<K, ShareOffsetTracker>,
    partition: K,
    offset: i64,
) -> bool {
    match cursors.entry(partition) {
        std::collections::hash_map::Entry::Occupied(mut entry) => entry.get_mut().insert(offset),
        std::collections::hash_map::Entry::Vacant(entry) => {
            let _ = entry.insert(ShareOffsetTracker::new(offset));
            true
        }
    }
}

#[cfg(test)]
mod tests;
