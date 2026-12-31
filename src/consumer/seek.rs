//! Moving a partition to another offset.

use super::assignment::{require_fetch_offset, require_partition};
use super::list_offsets::offset_lookup_deadline;
use super::offset_queries::require_unique_offset_partitions;
use super::topic_partition::{OffsetAndMetadata, TopicPartition};
use super::{reject_java_no_current_assignment, Consumer};
use crate::error::Result;
use std::sync::Arc;

impl Consumer {
    /// Set the next fetch offset for an assigned partition (Java
    /// `seek(TopicPartition, long)`).
    ///
    /// A negative offset is Java `IllegalArgumentException` (`seek offset
    /// must not be a negative number`). An unassigned partition is Java
    /// `IllegalStateException` (`No current assignment for partition`).
    /// Clears Fetch `LastFetchedEpoch` (KIP-320). To keep a leader epoch,
    /// use [`Self::seek_with_metadata`].
    pub fn seek(&mut self, topic: &str, partition: i32, offset: i64) -> Result<()> {
        self.seek_with_epoch(
            topic,
            partition,
            offset,
            crate::RecordBatch::NO_PARTITION_LEADER_EPOCH,
        )
    }

    /// [`Self::seek`] for a [`TopicPartition`].
    pub fn seek_to(&mut self, partition: impl Into<TopicPartition>, offset: i64) -> Result<()> {
        let tp = partition.into();
        self.seek(&tp.topic, tp.partition, offset)
    }

    /// Seek using [`OffsetAndMetadata`] (Java `seek(TopicPartition, OffsetAndMetadata)`).
    ///
    /// The offset is the next fetch position. A negative offset and an
    /// unassigned partition use the same Java messages as [`Self::seek`].
    /// The leader epoch is sent as Fetch `LastFetchedEpoch` (KIP-320).
    /// Unknown epoch (`None`) clears it, matching Java `Optional.empty()`.
    /// The metadata string is ignored (Java does the same).
    pub fn seek_with_metadata(
        &mut self,
        partition: impl Into<TopicPartition>,
        offset: impl Into<OffsetAndMetadata>,
    ) -> Result<()> {
        let tp = partition.into();
        let md = offset.into();
        self.seek_with_epoch(&tp.topic, tp.partition, md.offset, md.wire_epoch())
    }

    fn seek_with_epoch(
        &mut self,
        topic: &str,
        partition: i32,
        offset: i64,
        last_fetched_epoch: i32,
    ) -> Result<()> {
        require_partition(partition)?;
        require_fetch_offset(offset)?;
        // The in-flight request still carries the pre-seek offset.
        self.abort_inflight_fetches();
        if let Some(slot) = self
            .assigned
            .iter_mut()
            .find(|(t, p, _)| t.as_ref() == topic && *p == partition)
        {
            slot.2 = offset;
            self.void_ahead(topic, partition);
            self.set_last_fetched_epoch(topic, partition, last_fetched_epoch);
            self.drop_pending_for(topic, partition);
            return Ok(());
        }
        Err(reject_java_no_current_assignment(topic, partition))
    }

    /// Write ListOffsets results back as seeks.
    ///
    /// Each seek scanned the assignment from the start. Offsets already written
    /// stay when the deadline fires. An unknown partition is still an error.
    fn apply_listed_seeks<T: AsRef<str>>(
        &mut self,
        queries: &[(T, i32, i64)],
        values: &[(i64, i64, i32)],
    ) -> Result<()> {
        let count = queries.len().min(values.len());
        if count == 0 {
            return Ok(());
        }
        self.ensure_cursor_index();
        let mut aborted = false;
        let mut dropping: Vec<(Arc<str>, i32)> = Vec::new();
        for index in 0..count {
            let Some((topic, partition, _)) = queries.get(index) else {
                break;
            };
            let Some((offset, _, _)) = values.get(index) else {
                break;
            };
            require_partition(*partition)?;
            require_fetch_offset(*offset)?;
            if !aborted {
                self.abort_inflight_fetches();
                aborted = true;
            }
            let name = topic.as_ref();
            let Some(slot) = self.cursor_slot(name, *partition) else {
                let error = reject_java_no_current_assignment(name, *partition);
                self.drop_seek_batch(&mut dropping);
                return Err(error);
            };
            let matches = self
                .assigned
                .get(slot)
                .is_some_and(|(assigned_name, part, _)| {
                    assigned_name.as_ref() == name && *part == *partition
                });
            if !matches {
                let error = reject_java_no_current_assignment(name, *partition);
                self.drop_seek_batch(&mut dropping);
                return Err(error);
            }
            if let Some(entry) = self.assigned.get_mut(slot) {
                entry.2 = *offset;
            }
            if let Some(epoch) = self.fetched_epochs.get_mut(slot) {
                *epoch = crate::RecordBatch::NO_PARTITION_LEADER_EPOCH;
            }
            if let Some((assigned_name, _, _)) = self.assigned.get(slot) {
                dropping.push((Arc::clone(assigned_name), *partition));
            }
        }
        self.drop_seek_batch(&mut dropping);
        Ok(())
    }

    /// Drop queued records for one slice of seeks.
    fn drop_seek_batch(&mut self, batch: &mut Vec<(Arc<str>, i32)>) {
        if batch.is_empty() {
            return;
        }
        let pairs: Vec<(&str, i32)> = batch
            .iter()
            .map(|(topic, partition)| (topic.as_ref(), *partition))
            .collect();
        self.drop_pending_many(&pairs);
        batch.clear();
    }

    /// Seek every assigned partition to the log start (`ListOffsets` earliest).
    pub async fn seek_to_beginning(&mut self) -> Result<()> {
        self.seek_assigned(crate::EARLIEST_TIMESTAMP).await
    }

    /// Seek these assigned partitions to the log start (Java `seekToBeginning`).
    pub async fn seek_to_beginning_of(
        &mut self,
        partitions: impl IntoIterator<Item = impl Into<TopicPartition>>,
    ) -> Result<()> {
        self.seek_partitions(crate::EARLIEST_TIMESTAMP, partitions)
            .await
    }

    /// Seek every assigned partition to the high watermark (`ListOffsets` latest).
    pub async fn seek_to_end(&mut self) -> Result<()> {
        self.seek_assigned(crate::LATEST_TIMESTAMP).await
    }

    /// Seek these assigned partitions to the high watermark (Java `seekToEnd`).
    pub async fn seek_to_end_of(
        &mut self,
        partitions: impl IntoIterator<Item = impl Into<TopicPartition>>,
    ) -> Result<()> {
        self.seek_partitions(crate::LATEST_TIMESTAMP, partitions)
            .await
    }

    async fn seek_assigned(&mut self, timestamp: i64) -> Result<()> {
        require_unique_offset_partitions(
            self.assigned
                .iter()
                .map(|(topic, partition, _)| (topic.as_ref(), *partition)),
        )?;
        // The in-flight fetch still carries the pre-seek offset. Abort only
        // schedules cancellation, so wait until that read has left the runtime
        // before ListOffsets uses the leader socket.
        self.finish_inflight_fetches(self.cfg.request_timeout).await;
        let deadline = offset_lookup_deadline(self.cfg.request_timeout)?;
        let queries: Vec<(Arc<str>, i32, i64)> = self
            .assigned
            .iter()
            .map(|(topic, partition, _)| (Arc::clone(topic), *partition, timestamp))
            .collect();
        let listed = self.list_offset_queries(&queries, deadline).await;
        self.apply_listed_seeks(&queries, &listed.values)?;
        match listed.error {
            Some(error) => Err(error),
            None => Ok(()),
        }
    }

    async fn seek_partitions(
        &mut self,
        timestamp: i64,
        partitions: impl IntoIterator<Item = impl Into<TopicPartition>>,
    ) -> Result<()> {
        let listed: Vec<(String, i32)> = partitions
            .into_iter()
            .map(|p| {
                let tp = p.into();
                (tp.topic, tp.partition)
            })
            .collect();
        self.seek_listed(timestamp, listed).await
    }

    async fn seek_listed(&mut self, timestamp: i64, partitions: Vec<(String, i32)>) -> Result<()> {
        require_unique_offset_partitions(
            partitions
                .iter()
                .map(|(topic, partition)| (topic.as_str(), *partition)),
        )?;
        // Same as `seek_assigned`: a blocked fetch must stop before ListOffsets.
        self.finish_inflight_fetches(self.cfg.request_timeout).await;
        let deadline = offset_lookup_deadline(self.cfg.request_timeout)?;
        let queries: Vec<(String, i32, i64)> = partitions
            .into_iter()
            .map(|(topic, partition)| (topic, partition, timestamp))
            .collect();
        let listed = self.list_offset_queries(&queries, deadline).await;
        self.apply_listed_seeks(&queries, &listed.values)?;
        match listed.error {
            Some(error) => Err(error),
            None => Ok(()),
        }
    }
}
