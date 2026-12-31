//! Splitting queued records into one list per partition.

use std::collections::HashMap;
use std::hash::{BuildHasherDefault, Hasher};
use std::sync::Arc;

use super::{Pending, PendingQueue, ProduceGroups, RecordBatch, RecordMetadata};

type Group = (Arc<str>, i32, Vec<Pending>);

/// Emptied record lists kept for later batches.
const SPARE_LISTS: usize = 64;

/// Hashes the partition numbers of one topic, which come from the client itself.
#[derive(Default)]
struct PartitionHasher(u64);

impl Hasher for PartitionHasher {
    fn finish(&self) -> u64 {
        self.0
    }

    fn write(&mut self, bytes: &[u8]) {
        for byte in bytes {
            self.write_u64(u64::from(*byte));
        }
    }

    fn write_i32(&mut self, value: i32) {
        self.write_u64(u64::from(value.cast_unsigned()));
    }

    fn write_u64(&mut self, value: u64) {
        self.0 = (self.0.rotate_left(5) ^ value).wrapping_mul(0x9e37_79b9_7f4a_7c15);
    }
}

type PartitionSlots = HashMap<i32, usize, BuildHasherDefault<PartitionHasher>>;

/// Where one topic's partitions are in the group list.
struct TopicSlots {
    topic: Arc<str>,
    partitions: PartitionSlots,
}

/// Groups records by partition and reuses its buffers between batches.
#[derive(Default)]
pub(super) struct Grouper {
    groups: Vec<Group>,
    topics: Vec<TopicSlots>,
    /// Position in `topics` by name. Used only when a record's topic handle
    /// differs from the one before it.
    names: HashMap<Arc<str>, usize>,
    last_topic: usize,
    spare_slots: Vec<PartitionSlots>,
    pub(super) spare_lists: Vec<Vec<Pending>>,
    pub(super) spare_groups: Vec<Group>,
}

impl Grouper {
    /// Move the next batch out of `queue`.
    ///
    /// A batch holds at least one record. It stops at `max_records`, before the
    /// record that would pass `max_bytes`, and before a record whose partition
    /// already has records from another sequenced batch.
    pub(super) fn take_batch(
        &mut self,
        queue: &mut PendingQueue,
        max_records: usize,
        max_bytes: usize,
    ) -> ProduceGroups {
        let batch_overhead = usize::try_from(RecordBatch::RECORD_BATCH_OVERHEAD).unwrap_or(0);
        let mut bytes = 0usize;
        let mut taken = 0usize;
        while let Some(next) = queue.first() {
            let slot = self.find(&next.rec.topic, partition_of(next));
            if taken > 0 {
                let group = slot.and_then(|slot| self.groups.get(slot));
                let other_batch = group
                    .and_then(|(_, _, records)| records.first())
                    .is_some_and(|first| first.batch_base_seq != next.batch_base_seq);
                if other_batch || taken >= max_records {
                    break;
                }
            }
            let overhead = if slot.is_none() { batch_overhead } else { 0 };
            let total = bytes
                .saturating_add(next.wire_size())
                .saturating_add(overhead);
            if taken > 0 && total > max_bytes {
                break;
            }
            bytes = total;
            taken += 1;
            let Some(record) = queue.pop_first() else {
                break;
            };
            self.push(slot, record);
            if bytes >= max_bytes {
                break;
            }
        }
        self.finish()
    }

    /// Group records that already form one batch.
    pub(super) fn group(&mut self, records: Vec<Pending>) -> ProduceGroups {
        for record in records {
            let slot = self.find(&record.rec.topic, partition_of(&record));
            self.push(slot, record);
        }
        self.finish()
    }

    /// The group for a partition, if this batch has one.
    fn find(&mut self, topic: &Arc<str>, partition: i32) -> Option<usize> {
        let same = |slots: &TopicSlots| Arc::ptr_eq(&slots.topic, topic);
        if !self.topics.get(self.last_topic).is_some_and(same) {
            self.last_topic = match self.names.get(topic.as_ref()) {
                Some(at) => *at,
                None => {
                    let at = self.topics.len();
                    self.topics.push(TopicSlots {
                        topic: Arc::clone(topic),
                        partitions: self.spare_slots.pop().unwrap_or_default(),
                    });
                    let _ = self.names.insert(Arc::clone(topic), at);
                    at
                }
            };
        }
        let slots = self.topics.get(self.last_topic)?;
        slots.partitions.get(&partition).copied()
    }

    /// Add a record to the group `find` returned for it, or to a new one.
    fn push(&mut self, slot: Option<usize>, record: Pending) {
        if let Some((_, _, records)) = slot.and_then(|slot| self.groups.get_mut(slot)) {
            records.push(record);
            return;
        }
        let Some(slots) = self.topics.get_mut(self.last_topic) else {
            return;
        };
        let partition = partition_of(&record);
        let _ = slots.partitions.insert(partition, self.groups.len());
        let mut records = self.spare_lists.pop().unwrap_or_default();
        records.push(record);
        self.groups
            .push((Arc::clone(&slots.topic), partition, records));
    }

    fn finish(&mut self) -> ProduceGroups {
        self.names.clear();
        self.last_topic = 0;
        for mut slots in self.topics.drain(..) {
            if self.spare_slots.len() < SPARE_LISTS {
                slots.partitions.clear();
                self.spare_slots.push(slots.partitions);
            }
        }
        if self.groups.len() > 1 {
            let next = std::mem::take(&mut self.spare_groups);
            return ProduceGroups::Many(std::mem::replace(&mut self.groups, next));
        }
        self.groups
            .pop()
            .map_or(ProduceGroups::Empty, ProduceGroups::One)
    }

    /// Keep an emptied record list for a later batch.
    pub(super) fn stash_list(&mut self, mut records: Vec<Pending>) {
        records.clear();
        if records.capacity() > 0 && self.spare_lists.len() < SPARE_LISTS {
            self.spare_lists.push(records);
        }
    }

    /// Keep an emptied group list for a later batch.
    pub(super) fn stash_groups(&mut self, mut groups: Vec<Group>) {
        groups.clear();
        if groups.capacity() > self.spare_groups.capacity() {
            self.spare_groups = groups;
        }
    }
}

fn partition_of(record: &Pending) -> i32 {
    record
        .rec
        .partition
        .unwrap_or(RecordMetadata::UNKNOWN_PARTITION)
}
