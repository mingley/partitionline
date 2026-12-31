//! Reply data held back for paused partitions or a full buffer.

use super::fetch::FetchBody;
use super::fetch_apply::note_fetch_records;
use super::partition_map::PartitionMap;
use super::record::FetchedRecord;
use super::{Consumer, HeldFetch, HeldReplay};
use crate::protocol::records::{DecodeMetadataBudget, EncodedBatch, SlotList};
use std::collections::{HashMap, VecDeque};
use std::sync::Arc;

impl Consumer {
    pub(super) fn drop_pending_for(&mut self, topic: &str, partition: i32) {
        self.buffered_bytes = self
            .buffered_bytes
            .saturating_sub(self.pending.drop_for(topic, partition));
        self.drop_retained_for(topic, partition);
        let _state = self.aborted.remove(topic, partition);
    }

    pub(super) fn drop_pending_partitions(&mut self, topic: &str, parts: &mut Vec<i32>) {
        if parts.is_empty() {
            return;
        }
        let pairs: Vec<(&str, i32)> = parts
            .drain(..)
            .map(|partition| (topic, partition))
            .collect();
        self.drop_pending_many(&pairs);
    }

    pub(super) fn drop_pending_many(&mut self, parts: &[(&str, i32)]) {
        self.pending
            .drop_partitions(parts, &mut self.buffered_bytes);
        for &(topic, partition) in parts {
            self.drop_retained_for(topic, partition);
            let _state = self.aborted.remove(topic, partition);
        }
    }

    pub(super) fn extend_assigned_rows<V: Copy>(
        map: &mut PartitionMap<V>,
        assigned: &[(Arc<str>, i32, i64)],
        value_of: fn(i64) -> V,
    ) {
        for (topic, partition, offset) in assigned {
            let _previous = map.insert_shared(topic, *partition, value_of(*offset));
        }
    }

    pub(super) fn drop_retained_for(&mut self, topic: &str, partition: i32) {
        let Some(held) = self.retained.remove(topic, partition) else {
            return;
        };
        for batch in held.batches {
            self.retained_bytes = self.retained_bytes.saturating_sub(batch.framed_len());
        }
    }

    // After draining ready records, only paused ones can hold the budget.
    // Skip a repeat decode only when there is no other retained queue to visit.
    pub(super) fn retained_batch_blocked(&self) -> bool {
        if self.retained.topics.len() != 1 || self.cursor_index.is_none() {
            return false;
        }
        let Some((topic, parts)) = self.retained.topics.iter().next() else {
            return false;
        };
        if parts.len() != 1 {
            return false;
        }
        let Some((&partition, held)) = parts.iter().next() else {
            return false;
        };
        let HeldReplay::Waiting { cursor, bytes } = held.replay else {
            return false;
        };
        self.buffered_bytes.saturating_add(bytes) > self.cfg.buffer_memory
            && !self.paused.contains(topic, partition)
            && self.assigned_offset(topic, partition) == Some(cursor)
    }

    /// Keep framed batches so a later poll can decode them without another fetch.
    ///
    /// `buffer_memory == 0` keeps every batch. Otherwise retained framed bytes
    /// stay within `max(buffer_memory, max_bytes)`, except one batch may be
    /// kept when the partition has nothing held yet so that batch is not
    /// downloaded again. Decoded payload remains under `buffer_memory`.
    pub(super) fn retain_held(
        &mut self,
        topic: &str,
        part: &crate::protocol::fetch::FetchedPartition,
        batches: impl IntoIterator<Item = EncodedBatch>,
        replay: HeldReplay,
    ) {
        let partition = part.partition;
        let mut incoming = batches.into_iter();
        let Some(first) = incoming.next() else {
            return;
        };
        if self.retained.get(topic, partition).is_none() {
            let _previous = self.retained.insert(
                topic,
                partition,
                HeldFetch {
                    replay,
                    log_start_offset: part.log_start_offset,
                    high_watermark: part.high_watermark,
                    last_stable_offset: part.last_stable_offset,
                    batches: VecDeque::new(),
                },
            );
        }
        let Some(held) = self.retained.get_mut(topic, partition) else {
            return;
        };
        // Appending to an existing queue can change its visibility boundary.
        if !held.batches.is_empty() && matches!(held.replay, HeldReplay::Waiting { .. }) {
            held.replay = HeldReplay::Whole;
        }
        held.log_start_offset = part.log_start_offset;
        held.high_watermark = part.high_watermark;
        held.last_stable_offset = part.last_stable_offset;
        // Decoded records stay within buffer_memory. Framed batches already
        // fetched are kept up to the larger of that budget and max_bytes,
        // which is the response the broker was asked to send.
        let cap = if self.cfg.buffer_memory == 0 {
            0
        } else {
            self.cfg
                .buffer_memory
                .max(usize::try_from(self.cfg.max_bytes.max(0)).unwrap_or(usize::MAX))
        };
        for batch in std::iter::once(first).chain(incoming) {
            let size = batch.framed_len();
            let fits = cap == 0 || self.retained_bytes.saturating_add(size) <= cap;
            if !fits && !held.batches.is_empty() {
                break;
            }
            self.retained_bytes = self.retained_bytes.saturating_add(size);
            held.batches.push_back(batch);
            if !fits {
                break;
            }
        }
        let empty = held.batches.is_empty();
        if empty {
            self.drop_retained_for(topic, partition);
        }
    }

    /// Move unpaused held batches into a fetch body. Paused partitions stay held.
    pub(super) fn detach_unpaused_retained(&mut self) -> Option<FetchBody> {
        if self.retained.is_empty() {
            return None;
        }
        let mut drained = std::mem::replace(&mut self.retained, PartitionMap::new());
        let mut topics = Vec::new();
        let mut all_batches = SlotList::with_capacity(drained.topics.len());
        let mut parked = Vec::new();
        for (topic, partitions) in drained.topics.drain() {
            if partitions
                .keys()
                .all(|partition| self.paused.contains(&topic, *partition))
            {
                parked.push((topic, partitions));
                continue;
            }
            let mut parts = Vec::new();
            let mut topic_batches = SlotList::with_capacity(partitions.len());
            let mut keep = HashMap::new();
            for (partition, mut held) in partitions {
                if self.paused.contains(&topic, partition) {
                    let _ = keep.insert(partition, held);
                    continue;
                }
                if held.batches.is_empty() {
                    continue;
                }
                let mut take = held.batches.len();
                if let HeldReplay::Window(window) = &mut held.replay {
                    if self.cursor_at(&topic, partition) != Some(window.next_offset) {
                        // A previous poll was cancelled before its cursor moved.
                        // Refetch at the last applied offset, including that window.
                        for batch in held.batches {
                            self.retained_bytes =
                                self.retained_bytes.saturating_sub(batch.framed_len());
                        }
                        continue;
                    }
                    if self.assigned.len() == 1 {
                        let mut count = 0usize;
                        for (index, batch) in held.batches.iter().enumerate() {
                            count = count.saturating_add(batch.declared_count());
                            if count >= window.records {
                                take = index.saturating_add(1);
                                if let Some(end) = batch.header_exclusive_end() {
                                    window.next_offset = end;
                                }
                                break;
                            }
                        }
                    }
                }
                let mut part =
                    crate::protocol::fetch::FetchedPartition::partition_response(partition, 0);
                part.log_start_offset = held.log_start_offset;
                part.high_watermark = held.high_watermark;
                part.last_stable_offset = held.last_stable_offset;
                parts.push(part);
                let batches = held
                    .batches
                    .drain(..take)
                    .inspect(|batch| {
                        self.retained_bytes =
                            self.retained_bytes.saturating_sub(batch.framed_len());
                    })
                    .collect();
                topic_batches.push(batches);
                if !held.batches.is_empty() {
                    let _ = keep.insert(partition, held);
                }
            }
            if !parts.is_empty() {
                topics.push(crate::protocol::fetch::FetchedTopic {
                    topic: topic.as_str().to_owned(),
                    topic_id: [0; 16],
                    partitions: parts,
                });
                all_batches.push(topic_batches);
            }
            if !keep.is_empty() {
                parked.push((topic, keep));
            }
        }
        self.retained.restore_drained(drained, parked);
        if topics.is_empty() {
            None
        } else {
            Some(FetchBody {
                topics,
                batches: all_batches,
                endpoints: Vec::new(),
                metadata: DecodeMetadataBudget::with_limit(self.cfg.fetch_metadata_max_bytes),
                stale: PartitionMap::new(),
            })
        }
    }

    pub(super) async fn finish_fetch(
        &mut self,
        mut recs: Vec<FetchedRecord>,
        out_bytes: usize,
    ) -> Vec<FetchedRecord> {
        note_fetch_records(&mut self.last_fetch_records, recs.len());
        if self.pending.is_empty()
            && self.paused.is_empty()
            && self
                .cfg
                .max_poll_records
                .is_none_or(|cap| recs.len() <= cap)
        {
            return recs;
        }
        // Applying the fetch already counted keys, values and headers, including
        // adjustments for records discarded during epoch recovery.
        self.buffered_bytes = self.buffered_bytes.saturating_add(out_bytes);
        let emptied = if self.assigned.len() == 1 && self.pending.adopt_single_partition(&mut recs)
        {
            recs
        } else {
            self.pending.extend_reusing(recs)
        };
        self.park_fetch_records(emptied);
        self.drain_pending().await
    }

    pub(super) fn take_fetch_records(&mut self) -> Vec<FetchedRecord> {
        let mut records = std::mem::take(&mut self.spare_fetch_records);
        records.clear();
        records
    }

    pub(super) fn park_fetch_records(&mut self, records: Vec<FetchedRecord>) {
        if records.capacity() > self.spare_fetch_records.capacity() {
            self.spare_fetch_records = records;
        }
    }

    pub(super) async fn drain_pending(&mut self) -> Vec<FetchedRecord> {
        let cap = self.cfg.max_poll_records.unwrap_or(usize::MAX);
        self.pending
            .drain(
                &self.paused,
                cap,
                &mut self.buffered_bytes,
                &mut self.fetch_return_totals,
            )
            .await
    }
}

pub(super) fn retain_held_topics(
    retained: &mut PartitionMap<HeldFetch>,
    retained_bytes: &mut usize,
    assigned: &PartitionMap<()>,
) {
    let keys = retained.unassigned_keys(assigned);
    for (topic, partition) in keys {
        if let Some(held) = retained.get_mut(&topic, partition) {
            while let Some(batch) = held.batches.pop_front() {
                *retained_bytes = retained_bytes.saturating_sub(batch.framed_len());
            }
        }
        let _empty = retained.remove(&topic, partition);
    }
}

#[cfg(test)]
mod tests;
