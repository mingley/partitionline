//! Assigned partitions, positions, pause and resume.

use super::fetch_apply::defined_position;
use super::metadata::{
    cached_epoch, listed_partition_indexes, reuse_topic_cache, ListedPartitions,
};
use super::offset_queries::{claim_topic_partition, validate_topic_partitions};
use super::partition_map::PartitionMap;
use super::record::FetchedRecord;
use super::retained::retain_held_topics;
use super::topic_partition::{OffsetAndMetadata, TopicPartition};
use super::{reject_java_position_unassigned, Consumer, CursorIndex};
use crate::error::{Error, Result};
use crate::protocol::group::Topic;
use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::Arc;
use std::time::Duration;

impl Consumer {
    /// Assign one partition at `offset`. Replaces a previous offset for the same pair.
    ///
    /// Java `assign` calls [`crate::protocol::group::Topic::validate`] on the topic name.
    pub async fn assign(
        &mut self,
        topic: impl Into<String>,
        partition: i32,
        offset: i64,
    ) -> Result<()> {
        let topic_name = topic.into();
        require_partition(partition)?;
        require_fetch_offset(offset)?;
        Topic::validate(&topic_name)?;
        self.reject_pending_wakeup()?;
        self.finish_inflight_fetches(self.cfg.request_timeout).await;
        self.refresh_topic_metadata(&topic_name).await?;
        self.drop_pending_for(&topic_name, partition);
        if let Some(pos) = self
            .assigned
            .iter()
            .position(|(t, p, _)| t.as_ref() == topic_name.as_str() && *p == partition)
        {
            self.remove_assigned_at(pos);
        }
        let topic = assigned_topic_name(&self.name_to_id, &topic_name);
        self.push_assigned(Arc::clone(&topic), partition, offset);
        self.cursor_index = None;
        self.cursor_slots = None;
        if let Some(parts) = self.assigned_topic_ids.get_mut(topic.as_ref()) {
            let _previous = parts.remove(&partition);
        }
        self.capture_assigned_topic_ids();
        Ok(())
    }

    /// Replace the assignment with these `(partition, offset)` pairs.
    pub async fn assign_many(
        &mut self,
        starts: impl IntoIterator<Item = (impl Into<TopicPartition>, i64)>,
    ) -> Result<()> {
        let triples: Vec<(String, i32, i64)> = starts
            .into_iter()
            .map(|(tp, offset)| {
                let tp = tp.into();
                (tp.topic, tp.partition, offset)
            })
            .collect();
        self.assign_all_opts(&triples, true, false).await
    }

    /// Replace the assignment (Java `assign(Collection)`).
    ///
    /// Offsets come from
    /// [`ConsumerConfig::auto_offset_reset`](crate::ConsumerConfig::auto_offset_reset)
    /// via ListOffsets (`earliest` or `latest`). [`crate::AutoOffsetReset::None`]
    /// is an error (a manual consumer has no committed offsets). An empty list
    /// drops the assignment ([`Self::unassign`]). Each topic name is checked with
    /// [`crate::protocol::group::Topic::validate`].
    ///
    /// Waits up to
    /// [`ConsumerConfig::request_timeout`](crate::ConsumerConfig::request_timeout).
    pub async fn assign_partitions(
        &mut self,
        partitions: impl IntoIterator<Item = impl Into<TopicPartition>>,
    ) -> Result<()> {
        let timeout = self.cfg.request_timeout;
        self.assign_partitions_timeout(partitions, timeout).await
    }

    /// [`Self::assign_partitions`] with its own timeout for ListOffsets.
    pub async fn assign_partitions_timeout(
        &mut self,
        partitions: impl IntoIterator<Item = impl Into<TopicPartition>>,
        timeout: Duration,
    ) -> Result<()> {
        let tps: Vec<TopicPartition> = partitions.into_iter().map(Into::into).collect();
        if tps.is_empty() {
            self.unassign();
            return Ok(());
        }
        validate_topic_partitions(&tps)?;
        let timestamp = match self.cfg.auto_offset_reset {
            crate::AutoOffsetReset::Earliest => crate::EARLIEST_TIMESTAMP,
            crate::AutoOffsetReset::Latest => crate::LATEST_TIMESTAMP,
            crate::AutoOffsetReset::None => {
                return Err(Error::protocol(
                    "auto.offset.reset=none: no offset for manual assign",
                ));
            }
        };
        let starts = self.offsets_at(tps, timestamp, timeout).await?;
        let triples: Vec<(String, i32, i64)> = starts
            .into_iter()
            .map(|(tp, offset)| (tp.topic, tp.partition, offset))
            .collect();
        self.assign_all(&triples).await
    }

    /// Drop every assigned partition (Java `unsubscribe` for a manual consumer).
    pub fn unassign(&mut self) {
        self.clear_assignment();
    }

    /// Assign every partition of `topic` at `offset` (from metadata).
    ///
    /// Java `assign` calls [`crate::protocol::group::Topic::validate`] on the topic name.
    pub async fn assign_topic(&mut self, topic: impl Into<String>, offset: i64) -> Result<()> {
        let topic = topic.into();
        require_fetch_offset(offset)?;
        Topic::validate(&topic)?;
        self.reject_pending_wakeup()?;
        self.refresh_topic_metadata(&topic).await?;
        let Some(md) = self.metadata.as_ref() else {
            return Err(Error::UnknownTopic(topic));
        };
        let entries: Vec<(i16, Vec<i32>)> = md
            .topics
            .iter()
            .filter(|tmd| tmd.name.as_deref() == Some(topic.as_str()))
            .map(|tmd| {
                (
                    tmd.error_code,
                    tmd.partitions
                        .iter()
                        .map(|partition| partition.partition_index)
                        .collect(),
                )
            })
            .collect();
        let parts = match listed_partition_indexes(
            entries.iter().map(|(error, ids)| (*error, ids.as_slice())),
        ) {
            ListedPartitions::Indexes(indexes) if !indexes.is_empty() => indexes,
            ListedPartitions::Indexes(_) | ListedPartitions::Missing => {
                return Err(Error::UnknownTopic(topic));
            }
            ListedPartitions::Error(code) => return Err(Error::broker(code, topic)),
        };
        self.retain_assigned_topics(|name| name != topic.as_str());
        let _removed = self.assigned_topic_ids.remove(topic.as_str());
        let name = assigned_topic_name(&self.name_to_id, &topic);
        let drop_parts: Vec<(&str, i32)> = parts
            .iter()
            .map(|partition| (topic.as_str(), *partition))
            .collect();
        self.drop_pending_many(&drop_parts);
        for p in parts {
            self.push_assigned(Arc::clone(&name), p, offset);
        }
        self.cursor_index = None;
        self.cursor_slots = None;
        self.capture_assigned_topic_ids();
        Ok(())
    }

    /// Assigned partitions (Java `assignment`). Offsets are [`Self::positions`].
    #[must_use]
    pub fn assignment(&self) -> Vec<TopicPartition> {
        self.assigned
            .iter()
            .map(|(t, p, _)| TopicPartition::new(t.as_ref(), *p))
            .collect()
    }

    /// Same as [`Self::assignment`].
    ///
    /// Each name is copied. Order stays the same.
    #[must_use]
    pub async fn assignment_async(&self) -> Vec<TopicPartition> {
        self.assignment()
    }

    pub(crate) fn assignment_pairs(&self) -> Vec<(String, i32)> {
        let mut out = Vec::with_capacity(self.assigned.len());
        for (topic, partition, _) in &self.assigned {
            out.push((topic.as_ref().to_owned(), *partition));
        }
        out
    }

    /// Same as [`Self::assignment`].
    #[must_use]
    pub fn assigned_partitions(&self) -> Vec<TopicPartition> {
        self.assignment()
    }

    /// Delivered positions that can be committed, with the leader epoch for each.
    ///
    /// Partitions of one topic share that topic's leader-epoch list and pending
    /// queue. A negative delivered offset is omitted. `out` is cleared and
    /// refilled so a poll can keep the previous allocation.
    pub(crate) fn fill_delivered_positions_shared(&self, out: &mut Vec<(Arc<str>, i32, i64)>) {
        out.clear();
        let mut cached_topic = None;
        let mut cached_name: Option<&str> = None;
        let mut pending_parts: Option<&HashMap<i32, VecDeque<FetchedRecord>>> = None;
        for (topic, partition, offset) in &self.assigned {
            if !reuse_topic_cache(&mut cached_topic, &mut cached_name, topic) {
                pending_parts = self.pending.partitions.topic_partitions(topic.as_ref());
            }
            let front = pending_parts
                .and_then(|parts| parts.get(partition))
                .and_then(|records| records.front());
            let delivered = front.map(|record| record.offset).unwrap_or(*offset);
            let Some(position) = defined_position(delivered) else {
                continue;
            };
            out.push((Arc::clone(topic), *partition, position));
        }
    }

    pub(crate) fn delivered_commit_offsets(&self) -> Vec<(TopicPartition, OffsetAndMetadata)> {
        let mut cached_topic = None;
        let mut cached_name: Option<&str> = None;
        let mut epochs: &[i32] = &[];
        let mut pending_parts: Option<&HashMap<i32, VecDeque<FetchedRecord>>> = None;
        let mut out = Vec::new();
        for (slot, (topic, partition, offset)) in self.assigned.iter().enumerate() {
            let built = {
                if !reuse_topic_cache(&mut cached_topic, &mut cached_name, topic) {
                    epochs = self.cluster.leader_epochs_of(topic.as_ref());
                    pending_parts = self.pending.partitions.topic_partitions(topic.as_ref());
                }
                let front = pending_parts
                    .and_then(|parts| parts.get(partition))
                    .and_then(|records| records.front());
                let delivered = front.map(|record| record.offset).unwrap_or(*offset);
                defined_position(delivered).map(|position| {
                    let epoch = crate::group::commit_position_epoch(
                        front.and_then(|record| record.leader_epoch),
                        self.fetched_epochs
                            .get(slot)
                            .copied()
                            .unwrap_or(crate::RecordBatch::NO_PARTITION_LEADER_EPOCH),
                        cached_epoch(epochs, *partition),
                    );
                    (
                        TopicPartition::new(topic.as_ref(), *partition),
                        OffsetAndMetadata::from_wire(position, epoch, String::new()),
                    )
                })
            };
            if let Some(item) = built {
                out.push(item);
            }
        }
        out
    }

    /// Assigned partitions with their next consumable offsets (delivered positions).
    ///
    /// When [`ConsumerConfig::max_poll_records`](crate::ConsumerConfig::max_poll_records) leaves fetched records buffered,
    /// each partition reports its next undelivered record offset rather than the
    /// ahead-of-delivery broker fetch cursor, matching Java `position(TopicPartition)`.
    /// A partition waiting to be placed in the log is omitted.
    #[must_use]
    pub fn positions(&self) -> Vec<(TopicPartition, i64)> {
        self.assigned
            .iter()
            .filter_map(|(t, p, o)| {
                let pos = self.delivered_position(t, *p, *o);
                defined_position(pos).map(|pos| (TopicPartition::new(t.as_ref(), *p), pos))
            })
            .collect()
    }

    /// Same as [`Self::positions`].
    ///
    /// A negative position is still omitted. Order stays the same.
    #[must_use]
    pub async fn positions_async(&self) -> Vec<(TopicPartition, i64)> {
        self.positions()
    }

    /// Broker fetch cursor (next offset to request from the broker) for an assigned partition.
    ///
    /// This may be ahead of [`Self::position`] when records are buffered in the consumer
    /// under [`ConsumerConfig::max_poll_records`](crate::ConsumerConfig::max_poll_records). A cursor below zero is waiting to be
    /// placed in the log and is not returned.
    pub fn fetch_cursor(&self, topic: &str, partition: i32) -> Result<i64> {
        let offset = self
            .assigned_offset(topic, partition)
            .ok_or_else(reject_java_position_unassigned)?;
        defined_position(offset).ok_or_else(|| {
            Error::protocol(format!(
                "fetch cursor for {topic}-{partition} is not in the log"
            ))
        })
    }

    /// Assigned partitions with their current broker fetch cursors.
    ///
    /// A partition waiting to be placed in the log is omitted.
    #[must_use]
    pub fn fetch_cursors(&self) -> Vec<(TopicPartition, i64)> {
        self.assigned
            .iter()
            .filter_map(|(t, p, o)| {
                defined_position(*o).map(|offset| (TopicPartition::new(t.as_ref(), *p), offset))
            })
            .collect()
    }

    /// Record bytes (keys, values, and headers) currently buffered in
    /// the pending-record queue.
    ///
    /// Process RSS is not bounded by this value.
    #[must_use]
    pub fn buffered_bytes(&self) -> usize {
        self.buffered_bytes
    }

    pub(super) fn delivered_position(&self, topic: &str, partition: i32, fetch_cursor: i64) -> i64 {
        self.pending
            .partitions
            .get(topic, partition)
            .and_then(|records| records.front())
            .map_or(fetch_cursor, |record| record.offset)
    }

    pub(crate) fn is_assigned(&self, topic: &str, partition: i32) -> bool {
        self.fetched_epoch_slot(topic, partition).is_some()
    }

    pub(crate) fn assigned_offsets(&self) -> &[(Arc<str>, i32, i64)] {
        &self.assigned
    }

    pub(crate) fn cluster(&self) -> &crate::cluster::Cluster {
        &self.cluster
    }

    pub(crate) fn leader_epoch(&self, topic: &str, partition: i32) -> i32 {
        self.cluster.leader_epoch(topic, partition)
    }

    /// Leader epoch for the next undelivered record, else the fetch cursor's epoch.
    pub(crate) fn position_epoch(&self, topic: &str, partition: i32) -> i32 {
        let pending = self
            .pending
            .partitions
            .get(topic, partition)
            .and_then(|records| records.front())
            .and_then(|record| record.leader_epoch);
        crate::group::commit_position_epoch(
            pending,
            self.last_fetched_epoch(topic, partition),
            self.leader_epoch(topic, partition),
        )
    }

    pub(crate) fn last_fetched_epoch(&self, topic: &str, partition: i32) -> i32 {
        self.fetched_epoch_slot(topic, partition)
            .and_then(|slot| self.fetched_epochs.get(slot).copied())
            .unwrap_or(crate::RecordBatch::NO_PARTITION_LEADER_EPOCH)
    }

    fn fetched_epoch_slot(&self, topic: &str, partition: i32) -> Option<usize> {
        let slot = if self
            .cursor_slots
            .as_ref()
            .is_some_and(|(name, _)| name.as_ref() == topic)
        {
            self.cursor_slots
                .as_ref()
                .and_then(|(_, parts)| parts.get(&partition).copied())
        } else if let Some(index) = &self.cursor_index {
            index
                .get(topic)
                .and_then(|parts| parts.get(&partition).copied())
        } else {
            self.assigned
                .iter()
                .position(|(name, part, _)| name.as_ref() == topic && *part == partition)
        }?;
        self.assigned.get(slot).and_then(|(name, part, _)| {
            (name.as_ref() == topic && *part == partition).then_some(slot)
        })
    }

    pub(super) fn assigned_offset(&self, topic: &str, partition: i32) -> Option<i64> {
        let slot = self.fetched_epoch_slot(topic, partition)?;
        self.assigned.get(slot).map(|(_, _, offset)| *offset)
    }

    pub(crate) fn set_last_fetched_epoch(&mut self, topic: &str, partition: i32, epoch: i32) {
        let mut slot = if self.cursor_index.is_some() {
            self.cursor_slot(topic, partition)
        } else {
            None
        };
        if slot.is_none() {
            slot = self
                .assigned
                .iter()
                .position(|(name, part, _)| name.as_ref() == topic && *part == partition);
        }
        let Some(slot) = slot else {
            return;
        };
        if self
            .assigned
            .get(slot)
            .is_some_and(|(name, part, _)| name.as_ref() == topic && *part == partition)
        {
            if let Some(entry) = self.fetched_epochs.get_mut(slot) {
                *entry = if epoch >= 0 {
                    epoch
                } else {
                    crate::RecordBatch::NO_PARTITION_LEADER_EPOCH
                };
            }
        }
    }

    pub(super) fn push_assigned(&mut self, topic: Arc<str>, partition: i32, offset: i64) {
        self.assigned.push((topic, partition, offset));
        self.fetched_epochs
            .push(crate::RecordBatch::NO_PARTITION_LEADER_EPOCH);
    }

    fn remove_assigned_at(&mut self, pos: usize) {
        let _ = self.assigned.remove(pos);
        if pos < self.fetched_epochs.len() {
            let _ = self.fetched_epochs.remove(pos);
        }
    }

    fn retain_assigned_topics(&mut self, keep: impl Fn(&str) -> bool) {
        let assigned = std::mem::take(&mut self.assigned);
        let epochs = std::mem::take(&mut self.fetched_epochs);
        let mut epochs = epochs.into_iter();
        let mut kept_assigned = Vec::with_capacity(assigned.len());
        let mut kept_epochs = Vec::with_capacity(assigned.len());
        for entry in assigned {
            let epoch = epochs
                .next()
                .unwrap_or(crate::RecordBatch::NO_PARTITION_LEADER_EPOCH);
            if keep(entry.0.as_ref()) {
                kept_assigned.push(entry);
                kept_epochs.push(epoch);
            }
        }
        self.assigned = kept_assigned;
        self.fetched_epochs = kept_epochs;
    }

    /// Next consumable offset (delivered position) for an assigned partition.
    ///
    /// If records have been fetched and buffered (for example under
    /// [`ConsumerConfig::max_poll_records`](crate::ConsumerConfig::max_poll_records)), this returns the offset of the
    /// next undelivered record. If all fetched records have been delivered,
    /// this matches the broker fetch cursor.
    ///
    /// An unassigned partition is Java `IllegalStateException`
    /// (`You can only check the position for partitions assigned to this consumer.`).
    /// A position below zero is waiting to be placed in the log and is not returned.
    pub fn position(&self, topic: &str, partition: i32) -> Result<i64> {
        let fetch_offset = self
            .assigned_offset(topic, partition)
            .ok_or_else(reject_java_position_unassigned)?;
        let position = self.delivered_position(topic, partition, fetch_offset);
        defined_position(position).ok_or_else(|| {
            Error::protocol(format!(
                "position for {topic}-{partition} is not in the log"
            ))
        })
    }

    /// [`Self::position`] for a [`TopicPartition`].
    pub fn position_of(&self, partition: impl Into<TopicPartition>) -> Result<i64> {
        let tp = partition.into();
        self.position(&tp.topic, tp.partition)
    }

    /// Stop fetching these assigned partitions until [`resume`](Self::resume).
    ///
    /// Pause is stored on the consumer, so it survives group rebalance. Fetch
    /// skips a partition only while it is both assigned and paused. Records
    /// already buffered for a paused partition are held until resume.
    pub fn pause(&mut self, partitions: impl IntoIterator<Item = impl Into<TopicPartition>>) {
        for p in partitions {
            let tp = p.into();
            let _inserted = self.paused.insert(&tp.topic, tp.partition, ());
        }
    }

    /// Same as [`Self::pause`].
    ///
    /// A partition that was already paused stays paused. Order of later pauses
    /// stays the same.
    pub async fn pause_async(
        &mut self,
        partitions: impl IntoIterator<Item = impl Into<TopicPartition>>,
    ) {
        for partition in partitions {
            let partition = partition.into();
            let _inserted = self
                .paused
                .insert(&partition.topic, partition.partition, ());
        }
    }

    /// Undo [`pause`](Self::pause) for these partitions.
    pub fn resume(&mut self, partitions: impl IntoIterator<Item = impl Into<TopicPartition>>) {
        for p in partitions {
            let tp = p.into();
            let _removed = self.paused.remove(&tp.topic, tp.partition);
        }
    }

    /// Same as [`Self::resume`].
    ///
    /// A partition that was not paused stays resumed. An empty topic bucket is
    /// still removed.
    pub async fn resume_async(
        &mut self,
        partitions: impl IntoIterator<Item = impl Into<TopicPartition>>,
    ) {
        for partition in partitions {
            let partition = partition.into();
            let _removed = self.paused.remove(&partition.topic, partition.partition);
        }
    }

    /// Assigned partitions that [`fetch`](Self::fetch) currently skips.
    pub fn paused(&self) -> Vec<TopicPartition> {
        self.assigned
            .iter()
            .filter(|(t, p, _)| self.paused.contains(t.as_ref(), *p))
            .map(|(t, p, _)| TopicPartition::new(t.as_ref(), *p))
            .collect()
    }

    /// Same as [`Self::paused`].
    ///
    /// A partition that is not paused is still omitted. Order stays the
    /// assignment order.
    #[must_use]
    pub async fn paused_async(&self) -> Vec<TopicPartition> {
        let mut out = Vec::new();
        for (topic, partition, _) in &self.assigned {
            if self.paused.contains(topic.as_ref(), *partition) {
                out.push(TopicPartition::new(topic.as_ref(), *partition));
            }
        }
        out
    }

    pub(crate) fn clear_assignment(&mut self) {
        self.abort_inflight_fetches();
        self.ahead.abort();
        self.assigned.clear();
        self.cursor_index = None;
        self.cursor_slots = None;
        self.assigned_topic_ids.clear();
        self.pending.clear();
        self.retained.clear();
        self.retained_bytes = 0;
        self.buffered_bytes = 0;
        self.fetched_epochs.clear();
        self.aborted.clear();
    }

    /// Replace the assignment. One Metadata refresh for the topic set.
    ///
    /// A failed refresh leaves the previous assignment, fetch epochs, and
    /// aborted-transaction cursors in place. An empty list still clears them.
    pub(crate) async fn assign_all(&mut self, starts: &[(String, i32, i64)]) -> Result<()> {
        self.assign_all_opts(starts, false, false).await
    }

    pub(crate) async fn assign_all_opts(
        &mut self,
        starts: &[(String, i32, i64)],
        force_refresh: bool,
        preserve_retained_pending: bool,
    ) -> Result<()> {
        self.reject_pending_wakeup()?;
        self.finish_inflight_fetches(self.cfg.request_timeout).await;
        if starts.len() > crate::protocol::group::OffsetLimits::default().array_elements {
            return Err(Error::protocol("too many assigned partitions"));
        }
        let mut topics = Vec::new();
        {
            let mut named = HashSet::new();
            let mut seen: HashMap<&str, HashSet<i32>> = HashMap::new();
            for (topic, partition, offset) in starts {
                require_partition(*partition)?;
                require_fetch_offset(*offset)?;
                Topic::validate(topic)?;
                if named.insert(topic.as_str()) {
                    topics.push(topic.clone());
                }
                if !claim_topic_partition(&mut seen, topic, *partition) {
                    return Err(Error::protocol("duplicate assigned partition"));
                }
            }
        }
        if starts.is_empty() {
            self.clear_assignment();
            return Ok(());
        }
        // Keep the current positions, topic IDs and epochs available throughout
        // the network request. Dropping the future cannot run an error handler.
        if force_refresh
            || !topics
                .iter()
                .all(|topic| self.cluster.topic_fresh(topic, self.cfg.metadata_max_age))
        {
            self.refresh_metadata(Some(&topics)).await?;
        }
        let mut old_assigned = PartitionMap::new();
        Self::extend_assigned_rows(&mut old_assigned, &self.assigned, |offset| offset);
        let mut names: HashMap<&str, Arc<str>> = HashMap::new();
        let mut next = Vec::with_capacity(starts.len());
        let mut next_ids: HashMap<Arc<str>, HashMap<i32, [u8; 16]>> = HashMap::new();
        let mut keep = PartitionMap::new();
        let mut drop_parts = Vec::new();
        for (topic, part, offset) in starts {
            let name = names
                .entry(topic.as_str())
                .or_insert_with(|| assigned_topic_name(&self.name_to_id, topic));
            next.push((Arc::clone(name), *part, *offset));
            let _ = keep.insert_shared(name, *part, ());
            let metadata_id = self.name_to_id.get(topic.as_str()).copied();
            if let Some(id) = metadata_id.filter(|id| *id != [0; 16]) {
                let _ = next_ids
                    .entry(Arc::clone(name))
                    .or_default()
                    .insert(*part, id);
            }
            let effective_old = if preserve_retained_pending {
                old_assigned.get(topic, *part).copied()
            } else {
                self.pending
                    .partitions
                    .get(topic.as_str(), *part)
                    .and_then(|queue| queue.front().map(|rec| rec.offset))
                    .or_else(|| old_assigned.get(topic, *part).copied())
            };
            let drop_pending = if let Some(old_offset) = effective_old {
                old_offset != *offset
                    || self
                        .assigned_topic_ids
                        .get(topic.as_str())
                        .and_then(|parts| parts.get(part))
                        .copied()
                        != metadata_id
            } else {
                true
            };
            if drop_pending {
                drop_parts.push((topic.as_str(), *part));
            }
        }
        self.drop_pending_many(&drop_parts);
        self.pending
            .retain_assigned(&keep, &mut self.buffered_bytes);
        retain_held_topics(&mut self.retained, &mut self.retained_bytes, &keep);
        // Install the complete assignment together after the last cancellation point.
        self.assigned = next;
        self.assigned_topic_ids = next_ids;
        self.cursor_index = None;
        self.cursor_slots = None;
        self.fetched_epochs.clear();
        self.fetched_epochs
            .resize(starts.len(), crate::RecordBatch::NO_PARTITION_LEADER_EPOCH);
        self.aborted.clear();
        Ok(())
    }

    pub(super) fn index_live_partitions(
        assigned: &[(Arc<str>, i32, i64)],
    ) -> HashMap<Arc<str>, HashSet<i32>> {
        let mut live: HashMap<Arc<str>, HashSet<i32>> = HashMap::new();
        for (topic, partition, _) in assigned {
            if let Some(parts) = live.get_mut(topic.as_ref()) {
                let _ = parts.insert(*partition);
            } else {
                let mut parts = HashSet::new();
                let _ = parts.insert(*partition);
                let _ = live.insert(Arc::clone(topic), parts);
            }
        }
        live
    }

    /// Set the next fetch offset without a ListOffsets call.
    pub(crate) fn advance(&mut self, topic: &str, partition: i32, next_offset: i64) {
        if self.cursor_index.is_some() {
            self.advance_indexed(topic, partition, next_offset);
            return;
        }
        if let Some(slot) = self
            .assigned
            .iter_mut()
            .find(|(t, p, _)| t.as_ref() == topic && *p == partition)
        {
            slot.2 = next_offset;
        }
    }

    pub(super) fn ensure_cursor_index(&mut self) {
        if self.cursor_index.is_some() {
            return;
        }
        self.cursor_index = Some(build_cursor_index(&self.assigned));
        self.cursor_slots = None;
    }

    pub(super) fn cursor_slot(&mut self, topic: &str, partition: i32) -> Option<usize> {
        let cached = self
            .cursor_slots
            .as_ref()
            .is_some_and(|(name, _)| name.as_ref() == topic);
        if !cached {
            let index = self.cursor_index.as_ref()?;
            let (name, parts) = index.get_key_value(topic)?;
            self.cursor_slots = Some((Arc::clone(name), Arc::clone(parts)));
        }
        self.cursor_slots
            .as_ref()
            .and_then(|(_, parts)| parts.get(&partition).copied())
    }

    pub(super) fn cursor_at(&mut self, topic: &str, partition: i32) -> Option<i64> {
        let slot = self.cursor_slot(topic, partition)?;
        self.assigned.get(slot).and_then(|(name, part, offset)| {
            (name.as_ref() == topic && *part == partition).then_some(*offset)
        })
    }

    pub(super) fn advance_indexed(&mut self, topic: &str, partition: i32, next_offset: i64) {
        let Some(slot) = self.cursor_slot(topic, partition) else {
            return;
        };
        if let Some(entry) = self.assigned.get_mut(slot) {
            if entry.0.as_ref() == topic && entry.1 == partition {
                entry.2 = next_offset;
            }
        }
    }
}

/// Topic stored on an assignment.
///
/// Metadata that already holds the name is shared. A name the cache has not
/// seen is copied once.
fn assigned_topic_name(cached: &HashMap<Arc<str>, [u8; 16]>, topic: &str) -> Arc<str> {
    cached
        .get_key_value(topic)
        .map(|(name, _)| Arc::clone(name))
        .unwrap_or_else(|| Arc::from(topic))
}

pub(super) fn require_partition(partition: i32) -> Result<()> {
    if partition < 0 {
        Err(Error::protocol(
            "partition index must not be a negative number",
        ))
    } else {
        Ok(())
    }
}

pub(super) fn require_fetch_offset(offset: i64) -> Result<()> {
    if offset < 0 {
        Err(Error::protocol("seek offset must not be a negative number"))
    } else {
        Ok(())
    }
}

fn build_cursor_index(assigned: &[(Arc<str>, i32, i64)]) -> CursorIndex {
    let mut built: HashMap<Arc<str>, HashMap<i32, usize>> = HashMap::new();
    for (slot, (topic, partition, _)) in assigned.iter().enumerate() {
        if let Some(parts) = built.get_mut(topic.as_ref()) {
            let _ = parts.insert(*partition, slot);
        } else {
            let mut parts = HashMap::new();
            let _ = parts.insert(*partition, slot);
            let _ = built.insert(Arc::clone(topic), parts);
        }
    }
    let mut index = HashMap::with_capacity(built.len());
    for (topic, parts) in built {
        let _ = index.insert(topic, Arc::new(parts));
    }
    index
}

#[cfg(test)]
mod tests;
