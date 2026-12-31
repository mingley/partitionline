//! Committing offsets.

use super::delivered_topic_ids::nested_topic_id;
use super::offset_topics::{refill_offset_topics, refill_shared_offset_topics};
use super::{ConsumerGroup, DeliveredTopicIds};
use crate::consumer::{OffsetAndMetadata, TopicPartition};
use crate::error::{Error, Result};
use crate::group::offsets;
use crate::protocol::group::{decode_offset_commit_response, OffsetTopic, COORDINATOR_GROUP};
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::{Duration, Instant};

impl ConsumerGroup {
    pub(super) fn note_commit(&self, ok: bool) {
        let counter = if ok {
            &self.m_commits_ok
        } else {
            &self.m_commits_failed
        };
        let _ = counter.fetch_add(1, Ordering::Relaxed);
    }

    /// Commit the delivered positions for the current assignment (Java
    /// `commitSync()` with no arguments).
    ///
    /// Commits each assigned partition's current delivered position (the next
    /// consumable offset), not the ahead-of-delivery broker fetch cursor. When
    /// [`ConsumerConfig::max_poll_records`](crate::ConsumerConfig::max_poll_records)
    /// leaves fetched records buffered in the consumer, undelivered records remain
    /// uncommitted so they are available on restart or rejoin. The committed leader
    /// epoch is the epoch of the next undelivered record when one is buffered,
    /// otherwise the epoch of the fetched records, and the metadata leader epoch
    /// only when neither is known.
    ///
    /// Waits up to
    /// [`ConsumerConfig::request_timeout`](crate::ConsumerConfig::request_timeout).
    /// To commit only partitions from the last poll, pass
    /// [`ConsumerRecords::next_offsets`](crate::ConsumerRecords::next_offsets) to
    /// [`Self::commit_with_metadata`].
    pub async fn commit(&mut self) -> Result<()> {
        let timeout = self.cfg.request_timeout;
        self.commit_timeout(timeout).await
    }

    /// [`Self::commit`] with its own timeout (Java `commitSync(Duration)`).
    pub async fn commit_timeout(&mut self, timeout: Duration) -> Result<()> {
        if self.consumer.take_wakeup() {
            return Err(Error::Wakeup);
        }
        self.reject_sticky_classic_heartbeat()?;
        let started = Instant::now();
        if self.kip848 {
            self.check_kip848_membership().await?;
            self.apply_pending_assignment().await?;
        }
        let mut offsets =
            crate::offsets::collect_bounded_commits(self.consumer.delivered_commit_offsets())?;
        if self.coord.offset_commit_version < 6 {
            for (_, md) in &mut offsets {
                md.leader_epoch = None;
            }
        }
        self.commit_prepared_offsets(&offsets, timeout.saturating_sub(started.elapsed()))
            .await?;
        self.snapshot_delivered_positions();
        self.last_auto_commit = Instant::now();
        Ok(())
    }

    /// Commit these offsets (`OffsetCommit`).
    ///
    /// Each item is a [`TopicPartition`] (or anything that converts to one)
    /// and the next fetch offset. Leader epoch is taken from Metadata. For
    /// epoch plus a metadata string, use [`Self::commit_with_metadata`].
    /// Waits up to [`ConsumerConfig::request_timeout`](crate::ConsumerConfig::request_timeout).
    pub async fn commit_offsets(
        &mut self,
        offsets: impl IntoIterator<Item = (impl Into<TopicPartition>, i64)>,
    ) -> Result<()> {
        let timeout = self.cfg.request_timeout;
        self.commit_offsets_timeout(offsets, timeout).await
    }

    /// [`Self::commit_offsets`] with its own timeout.
    pub async fn commit_offsets_timeout(
        &mut self,
        offsets: impl IntoIterator<Item = (impl Into<TopicPartition>, i64)>,
        timeout: Duration,
    ) -> Result<()> {
        if self.consumer.take_wakeup() {
            return Err(Error::Wakeup);
        }
        let started = Instant::now();
        let include_epochs = self.coord.offset_commit_version >= 6;
        let mut epochs = crate::cluster::EpochList::new();
        let items =
            crate::offsets::collect_bounded_commits(offsets.into_iter().map(|(tp, offset)| {
                let tp = tp.into();
                let epoch = if include_epochs {
                    epochs.epoch(self.consumer.cluster(), &tp.topic, tp.partition)
                } else {
                    -1
                };
                (
                    tp,
                    OffsetAndMetadata::from_wire(offset, epoch, String::new()),
                )
            }))?;
        self.commit_with_metadata_timeout(items, timeout.saturating_sub(started.elapsed()))
            .await
    }

    pub(super) fn auto_commit_epoch(&self, topic: &str, partition: i32) -> i32 {
        if self.coord.offset_commit_version >= 6 {
            self.consumer.position_epoch(topic, partition)
        } else {
            -1
        }
    }

    /// Commit offsets with optional leader epoch and user metadata.
    ///
    /// Pass [`ConsumerRecords::next_offsets`](crate::ConsumerRecords::next_offsets)
    /// to match Java `commitSync(records.nextOffsets())`. That commits only
    /// partitions present in the batch. [`Self::commit`] commits every assigned
    /// partition's current position. Waits up to
    /// [`ConsumerConfig::request_timeout`](crate::ConsumerConfig::request_timeout).
    pub async fn commit_with_metadata(
        &mut self,
        offsets: impl IntoIterator<Item = (impl Into<TopicPartition>, impl Into<OffsetAndMetadata>)>,
    ) -> Result<()> {
        let timeout = self.cfg.request_timeout;
        self.commit_with_metadata_timeout(offsets, timeout).await
    }

    /// [`Self::commit_with_metadata`] with its own timeout (Java `commitSync(Map,
    /// Duration)`).
    ///
    /// A pending [`crate::Consumer::wakeup`] fails this call once, before any
    /// OffsetCommit is sent.
    pub async fn commit_with_metadata_timeout(
        &mut self,
        offsets: impl IntoIterator<Item = (impl Into<TopicPartition>, impl Into<OffsetAndMetadata>)>,
        timeout: Duration,
    ) -> Result<()> {
        if self.consumer.take_wakeup() {
            return Err(Error::Wakeup);
        }
        self.commit_metadata_offsets(offsets, timeout).await
    }

    pub(super) async fn commit_shared_positions(
        &mut self,
        positions: &[(Arc<str>, i32, i64)],
        timeout: Duration,
    ) -> Result<()> {
        if positions.is_empty() {
            return Ok(());
        }
        let result = if self.coord.offset_commit_version == 10 {
            self.commit_shared_v10(positions, timeout).await
        } else {
            let mut topics = std::mem::take(&mut self.classic_commit_topics);
            refill_shared_offset_topics(&mut topics, positions, |topic, partition| {
                self.auto_commit_epoch(topic, partition)
            });
            if topics.is_empty() {
                self.classic_commit_topics = topics;
                return Ok(());
            }
            let committed = self.commit_classic(&[], &topics, timeout).await;
            self.classic_commit_topics = topics;
            committed
        };
        self.note_commit(result.is_ok());
        result
    }

    async fn commit_prepared_offsets(
        &mut self,
        offsets: &[(TopicPartition, OffsetAndMetadata)],
        timeout: Duration,
    ) -> Result<()> {
        if offsets.is_empty() {
            return Ok(());
        }
        let result = if self.coord.offset_commit_version == 10 {
            self.commit_offsets_v10(offsets, timeout, None).await
        } else {
            let mut topics = std::mem::take(&mut self.classic_commit_topics);
            refill_offset_topics(&mut topics, offsets);
            let committed = self.commit_classic(offsets, &topics, timeout).await;
            self.classic_commit_topics = topics;
            committed
        };
        self.note_commit(result.is_ok());
        result
    }

    pub(super) async fn commit_metadata_offsets(
        &mut self,
        offsets: impl IntoIterator<Item = (impl Into<TopicPartition>, impl Into<OffsetAndMetadata>)>,
        timeout: Duration,
    ) -> Result<()> {
        let started = Instant::now();
        let offsets = crate::offsets::collect_bounded_commits(offsets)?;
        self.commit_prepared_offsets(&offsets, timeout.saturating_sub(started.elapsed()))
            .await
    }

    async fn commit_classic(
        &mut self,
        offsets: &[(TopicPartition, OffsetAndMetadata)],
        topics: &[OffsetTopic],
        timeout: Duration,
    ) -> Result<()> {
        let bootstrap_keys = self.consumer.copy_api_keys();
        let address_keys = self.consumer.copy_learned_broker_keys();
        let request = offsets::LegacyOffsetRequest::Commit {
            group_id: &self.group_id,
            generation: self.generation_id,
            member_id: &self.member_id,
            instance: self.cfg.group_instance_id.as_deref(),
            topics,
        };
        let (version, body) = offsets::coord_offsets_typed(
            &mut self.coord,
            &self.cfg,
            &self.group_id,
            COORDINATOR_GROUP,
            &request,
            &bootstrap_keys,
            &address_keys,
            &mut self.prior_coords,
            timeout,
        )
        .await?;
        let err = decode_offset_commit_response(&mut body.clone(), version)?;
        if err != 0 {
            return Err(Error::broker(err, "OffsetCommit"));
        }
        self.cfg.interceptors.on_commit(offsets);
        Ok(())
    }

    /// Queue an OffsetCommit of the current assignment (Java `commitAsync()`).
    ///
    /// Snapshots delivered positions now, committing only records delivered to
    /// the application and leaving buffered-but-undelivered records uncommitted.
    /// The RPC is sent on the next [`Self::poll`], [`Self::leave`], [`Self::close`],
    /// or [`Self::unsubscribe`]. Does not spawn a task. Failures are not returned from
    /// poll; use [`Self::commit_async_with`] for a callback.
    ///
    /// The RPC is still queued, not waited for.
    pub async fn commit_async(&mut self) {
        let offsets = self.consumer.delivered_commit_offsets();
        self.queue_async_commit(offsets, None);
    }

    /// Java `commitAsync(OffsetCommitCallback)`.
    ///
    /// `callback` runs on the next poll / leave with the snapshotted delivered
    /// positions or the OffsetCommit error. Poll still returns the fetch result.
    ///
    /// The RPC is still queued, not waited for.
    pub async fn commit_async_with<F>(&mut self, callback: F)
    where
        F: FnOnce(Result<Vec<(TopicPartition, OffsetAndMetadata)>>) + Send + 'static,
    {
        let offsets = self.consumer.delivered_commit_offsets();
        self.queue_async_commit(offsets, Some(Box::new(callback)));
    }

    /// Queue these offsets (Java `commitAsync(Map, null)`).
    ///
    /// Same send timing as [`Self::commit_async`]. For a callback, use
    /// [`Self::commit_with_metadata_async_with`].
    pub fn commit_with_metadata_async(
        &mut self,
        offsets: impl IntoIterator<Item = (impl Into<TopicPartition>, impl Into<OffsetAndMetadata>)>,
    ) {
        let offsets = collect_commit_offsets(offsets);
        self.queue_async_commit(offsets, None);
    }

    /// Java `commitAsync(Map, OffsetCommitCallback)`.
    pub fn commit_with_metadata_async_with<F>(
        &mut self,
        offsets: impl IntoIterator<Item = (impl Into<TopicPartition>, impl Into<OffsetAndMetadata>)>,
        callback: F,
    ) where
        F: FnOnce(Result<Vec<(TopicPartition, OffsetAndMetadata)>>) + Send + 'static,
    {
        let offsets = collect_commit_offsets(offsets);
        self.queue_async_commit(offsets, Some(Box::new(callback)));
    }

    pub(super) async fn flush_async_commits(&mut self, deadline: Instant) {
        let pending = std::mem::take(self.pending_async_commits.get_mut());
        for (offsets, callback, ids) in pending {
            let timeout = deadline.saturating_duration_since(Instant::now());
            if timeout.is_zero() {
                if let Some(callback) = callback {
                    callback(Err(Error::Timeout));
                }
                continue;
            }
            let metadata_ids = self.consumer.topic_name_ids();
            let send = if self.coord.offset_commit_version == 10 {
                let sent = self.commit_offsets_v10(&offsets, timeout, Some(&ids)).await;
                self.note_commit(sent.is_ok());
                sent
            } else if offsets.iter().any(|(tp, _)| {
                nested_topic_id(&ids, &tp.topic, tp.partition)
                    != self
                        .consumer
                        .assigned_topic_id(&tp.topic, tp.partition)
                        .or_else(|| metadata_ids.get(tp.topic.as_str()).copied())
                        .filter(|id| *id != [0; 16])
            }) {
                self.note_commit(false);
                Err(Error::protocol(
                    "queued offset identity differs from the current assignment",
                ))
            } else if callback.is_some() {
                self.commit_metadata_offsets(offsets.clone(), timeout).await
            } else {
                let sent = self.commit_metadata_offsets(offsets, timeout).await;
                if let Err(err) = sent {
                    let _err = err;
                }
                continue;
            };
            if let Some(callback) = callback {
                callback(send.map(|()| offsets));
            } else if let Err(err) = send {
                let _err = err;
            }
        }
    }
}

fn collect_commit_offsets(
    offsets: impl IntoIterator<Item = (impl Into<TopicPartition>, impl Into<OffsetAndMetadata>)>,
) -> Vec<(TopicPartition, OffsetAndMetadata)> {
    offsets
        .into_iter()
        .map(|(tp, md)| (tp.into(), md.into()))
        .collect()
}

/// Write each ListOffsets reset into its assignment slot.
///
/// A negative broker offset is still an error. Each reset stays in the slot
/// it was reserved for.
pub(super) fn apply_reset_offsets(
    starts: &mut [Option<(String, i32, i64)>],
    reset_slots: &[usize],
    listed: Vec<(TopicPartition, i64)>,
) -> Result<()> {
    for (slot, (tp, offset)) in reset_slots.iter().copied().zip(listed) {
        let start = crate::consumer::reset_position(offset).ok_or_else(|| {
            Error::protocol(format!(
                "ListOffsets returned no reset offset for {}-{}",
                tp.topic, tp.partition
            ))
        })?;
        let Some(entry) = starts.get_mut(slot) else {
            return Err(Error::protocol(format!(
                "ListOffsets returned no reset offset for {}-{}",
                tp.topic, tp.partition
            )));
        };
        *entry = Some((tp.topic, tp.partition, start));
    }
    Ok(())
}

/// Drop assignment slots that are still waiting for a reset.
///
/// Finished resets stay in order. A slot that is still empty is dropped.
pub(super) fn flatten_reset_starts(
    starts: Vec<Option<(String, i32, i64)>>,
) -> Vec<(String, i32, i64)> {
    let mut out = Vec::with_capacity(starts.len());
    for start in starts.into_iter().flatten() {
        out.push(start);
    }
    out
}

/// A negative position is the reset marker after a topic is recreated.
/// It is not an offset that can be committed.
///
/// Commits for positions that `include` still wants.
///
/// A position that is not included is dropped. Kept positions stay in order.
pub(super) fn revoked_commits(
    positions: Vec<(TopicPartition, i64)>,
    mut epoch_of: impl FnMut(&str, i32) -> i32,
    mut include: impl FnMut(&TopicPartition, i64) -> bool,
) -> Vec<(TopicPartition, OffsetAndMetadata)> {
    let mut out = Vec::new();
    for (tp, offset) in positions {
        if include(&tp, offset) {
            let epoch = epoch_of(&tp.topic, tp.partition);
            out.push((
                tp,
                OffsetAndMetadata::from_wire(offset, epoch, String::new()),
            ));
        }
    }
    out
}

pub(super) fn position_is_committable(offset: i64) -> bool {
    offset >= 0
}

/// Copy delivered positions before an interval commit.
///
/// Each topic name stays on its existing allocation. Order stays the same.
pub(super) fn clone_delivered_positions(
    positions: &[(Arc<str>, i32, i64)],
) -> Vec<(Arc<str>, i32, i64)> {
    let mut out = Vec::with_capacity(positions.len());
    for (topic, partition, offset) in positions {
        out.push((Arc::clone(topic), *partition, *offset));
    }
    out
}

/// Keep positions that are still assigned and still name the same topic id.
///
/// A negative offset is dropped. A position that is no longer assigned, or
/// whose topic id changed, is dropped. Positions that stay keep their order.
pub(super) async fn retain_interval_commits(
    positions: &mut Vec<(Arc<str>, i32, i64)>,
    ids: &DeliveredTopicIds,
    mut assigned: impl FnMut(&str, i32) -> bool,
    mut topic_id: impl FnMut(&str, i32) -> Option<[u8; 16]>,
) {
    let mut write = 0usize;
    let len = positions.len();
    for read in 0..len {
        let keep = if let Some((topic, partition, offset)) = positions.get(read) {
            let stored = ids
                .get(topic.as_ref())
                .and_then(|parts| parts.get(partition))
                .copied();
            position_is_committable(*offset)
                && assigned(topic.as_ref(), *partition)
                && stored == topic_id(topic.as_ref(), *partition)
        } else {
            false
        };
        if keep {
            if write != read {
                positions.swap(write, read);
            }
            write = write.saturating_add(1);
        }
    }
    while positions.len() > write {
        let next_len = positions.len().saturating_sub(8 * 1024).max(write);
        positions.truncate(next_len);
        if positions.len() > write {
            tokio::task::yield_now().await;
        }
    }
}

pub(crate) fn commit_position_epoch(
    pending: Option<i32>,
    last_fetched: i32,
    metadata_epoch: i32,
) -> i32 {
    if let Some(epoch) = pending.filter(|epoch| *epoch >= 0) {
        return epoch;
    }
    if last_fetched >= 0 {
        return last_fetched;
    }
    metadata_epoch
}

#[cfg(test)]
mod tests;
