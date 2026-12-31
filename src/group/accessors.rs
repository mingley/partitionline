//! Methods that read or forward to the inner consumer.

use super::metadata::{ConsumerGroupMetadata, GroupProtocol};
use super::ConsumerGroup;
use crate::consumer::{OffsetAndMetadata, TopicPartition};
use crate::error::Result;
use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};

impl ConsumerGroup {
    /// Subscribed topic names, in join order.
    pub fn topics(&self) -> &[String] {
        &self.topics
    }

    /// Subscribed topic names. Same as [`Self::topics`] (Java `subscription`).
    #[must_use]
    pub fn subscription(&self) -> &[String] {
        self.topics()
    }

    /// Java `group.protocol` in effect ([`GroupProtocol`]).
    ///
    /// Classic JoinGroup members are [`GroupProtocol::Classic`].
    /// [`Self::join_consumer`] members are [`GroupProtocol::Consumer`].
    #[must_use]
    pub fn group_protocol(&self) -> GroupProtocol {
        if self.kip848 {
            GroupProtocol::Consumer
        } else {
            GroupProtocol::Classic
        }
    }

    /// For KIP-848 consumer groups, returns the broker-directed heartbeat interval.
    /// For classic groups, returns the configured [`ConsumerConfig::heartbeat_interval`](crate::ConsumerConfig::heartbeat_interval).
    #[must_use]
    pub fn heartbeat_interval(&self) -> Duration {
        if self.kip848 {
            let ms = self.hb_interval_ms.load(Ordering::SeqCst);
            if ms > 0 {
                if let Ok(ms_u64) = u64::try_from(ms) {
                    return Duration::from_millis(ms_u64);
                }
            }
        }
        self.cfg.heartbeat_interval
    }

    /// The recorded next heartbeat deadline computed from the broker interval,
    /// or `None` if no heartbeat is currently scheduled or the member has left.
    #[must_use]
    pub fn next_heartbeat_deadline(&self) -> Option<Instant> {
        *self.hb_deadline.lock()
    }

    /// Whether the heartbeat task has left the group due to `max.poll.interval.ms`.
    #[must_use]
    pub fn is_left_max_poll(&self) -> bool {
        self.left_max_poll.load(Ordering::SeqCst)
    }

    /// Assigned partitions (Java `assignment`). Offsets are [`Self::positions`].
    #[must_use]
    pub fn assignment(&self) -> Vec<TopicPartition> {
        self.consumer.assignment()
    }

    /// Same as [`Self::assignment`].
    ///
    /// Each name is copied. Order stays the same.
    #[must_use]
    pub async fn assignment_async(&self) -> Vec<TopicPartition> {
        self.consumer.assignment_async().await
    }

    /// Same as [`Self::assignment`].
    #[must_use]
    pub fn assigned_partitions(&self) -> Vec<TopicPartition> {
        self.assignment()
    }

    /// Assigned partitions with their next consumable offsets (delivered positions).
    ///
    /// If records are buffered in the consumer (e.g. via [`ConsumerConfig::max_poll_records`](crate::ConsumerConfig::max_poll_records)),
    /// each partition reports its next undelivered record offset rather than the
    /// ahead-of-delivery broker fetch cursor. A partition waiting to be placed
    /// in the log is omitted.
    #[must_use]
    pub fn positions(&self) -> Vec<(TopicPartition, i64)> {
        self.consumer.positions()
    }

    /// Same as [`Self::positions`].
    ///
    /// A negative position is still omitted. Order stays the same.
    #[must_use]
    pub async fn positions_async(&self) -> Vec<(TopicPartition, i64)> {
        self.consumer.positions_async().await
    }

    /// Broker fetch cursor (next offset to request from the broker) for an assigned partition.
    ///
    /// This may be ahead of [`Self::position`] when records are buffered in the consumer
    /// under [`ConsumerConfig::max_poll_records`](crate::ConsumerConfig::max_poll_records). A cursor below zero is waiting to be
    /// placed in the log and is not returned.
    pub fn fetch_cursor(&self, topic: &str, partition: i32) -> Result<i64> {
        self.consumer.fetch_cursor(topic, partition)
    }

    /// Assigned partitions with their current broker fetch cursors.
    #[must_use]
    pub fn fetch_cursors(&self) -> Vec<(TopicPartition, i64)> {
        self.consumer.fetch_cursors()
    }

    /// Kafka `group.id`.
    #[must_use]
    pub fn group_id(&self) -> &str {
        &self.group_id
    }

    /// Kafka member id assigned by the coordinator.
    pub fn member_id(&self) -> &str {
        &self.member_id
    }

    /// Classic generation, or KIP-848 member epoch.
    #[must_use]
    pub fn generation_id(&self) -> i32 {
        self.generation_id
    }

    /// Snapshot of group id, member id, generation, and instance id.
    #[must_use]
    pub fn group_metadata(&self) -> ConsumerGroupMetadata {
        ConsumerGroupMetadata {
            group_id: self.group_id.clone(),
            generation_id: self.generation_id,
            member_id: self.member_id.clone(),
            group_instance_id: self.cfg.group_instance_id.clone(),
        }
    }

    /// Stop fetching these assigned partitions until [`resume`](Self::resume).
    ///
    /// Pause is stored on the consumer, so it survives rebalance.
    pub fn pause(&mut self, partitions: impl IntoIterator<Item = impl Into<TopicPartition>>) {
        self.consumer.pause(partitions);
    }

    /// Same as [`Self::pause`].
    pub async fn pause_async(
        &mut self,
        partitions: impl IntoIterator<Item = impl Into<TopicPartition>>,
    ) {
        self.consumer.pause_async(partitions).await;
    }

    /// Undo [`pause`](Self::pause) for these partitions.
    pub fn resume(&mut self, partitions: impl IntoIterator<Item = impl Into<TopicPartition>>) {
        self.consumer.resume(partitions);
    }

    /// Same as [`Self::resume`].
    pub async fn resume_async(
        &mut self,
        partitions: impl IntoIterator<Item = impl Into<TopicPartition>>,
    ) {
        self.consumer.resume_async(partitions).await;
    }

    /// Assigned partitions that [`poll`](Self::poll) currently skips.
    pub fn paused(&self) -> Vec<TopicPartition> {
        self.consumer.paused()
    }

    /// Same as [`Self::paused`].
    ///
    /// A partition that is not paused is still omitted. Order stays the
    /// assignment order.
    #[must_use]
    pub async fn paused_async(&self) -> Vec<TopicPartition> {
        self.consumer.paused_async().await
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
    pub fn position(&self, topic: &str, partition: i32) -> Result<i64> {
        self.consumer.position(topic, partition)
    }

    /// [`Self::position`] for a [`TopicPartition`].
    pub fn position_of(&self, partition: impl Into<TopicPartition>) -> Result<i64> {
        self.consumer.position_of(partition)
    }

    /// Set the next fetch offset for an assigned partition (Java
    /// `seek(TopicPartition, long)`).
    ///
    /// A negative offset is Java `IllegalArgumentException` (`seek offset
    /// must not be a negative number`). An unassigned partition is Java
    /// `IllegalStateException` (`No current assignment for partition`).
    pub fn seek(&mut self, topic: &str, partition: i32, offset: i64) -> Result<()> {
        self.consumer.seek(topic, partition, offset)?;
        if self.last_delivered_positions.is_some() {
            self.snapshot_delivered_positions();
        }
        Ok(())
    }

    /// [`Self::seek`] for a [`TopicPartition`].
    pub fn seek_to(&mut self, partition: impl Into<TopicPartition>, offset: i64) -> Result<()> {
        self.consumer.seek_to(partition, offset)?;
        if self.last_delivered_positions.is_some() {
            self.snapshot_delivered_positions();
        }
        Ok(())
    }

    /// Seek using [`OffsetAndMetadata`] (Java `seek(TopicPartition, OffsetAndMetadata)`).
    ///
    /// A negative offset and an unassigned partition use the same Java
    /// messages as [`Self::seek`]. The leader epoch is sent as Fetch
    /// `LastFetchedEpoch`. The metadata string is ignored.
    pub fn seek_with_metadata(
        &mut self,
        partition: impl Into<TopicPartition>,
        offset: impl Into<OffsetAndMetadata>,
    ) -> Result<()> {
        self.consumer.seek_with_metadata(partition, offset)?;
        if self.last_delivered_positions.is_some() {
            self.snapshot_delivered_positions();
        }
        Ok(())
    }

    /// Seek every assigned partition to the log start (Java `seekToBeginning`).
    pub async fn seek_to_beginning(&mut self) -> Result<()> {
        self.consumer.seek_to_beginning().await
    }

    /// Seek these assigned partitions to the log start.
    pub async fn seek_to_beginning_of(
        &mut self,
        partitions: impl IntoIterator<Item = impl Into<TopicPartition>>,
    ) -> Result<()> {
        self.consumer.seek_to_beginning_of(partitions).await
    }

    /// Seek every assigned partition to the high watermark (Java `seekToEnd`).
    pub async fn seek_to_end(&mut self) -> Result<()> {
        self.consumer.seek_to_end().await
    }

    /// Seek these assigned partitions to the high watermark.
    pub async fn seek_to_end_of(
        &mut self,
        partitions: impl IntoIterator<Item = impl Into<TopicPartition>>,
    ) -> Result<()> {
        self.consumer.seek_to_end_of(partitions).await
    }

    /// High watermark minus position (Java `currentLag`).
    ///
    /// An unassigned partition is Java `IllegalStateException`
    /// (`No current assignment for partition`).
    pub async fn current_lag(
        &mut self,
        partition: impl Into<TopicPartition>,
    ) -> Result<Option<i64>> {
        self.consumer.current_lag(partition).await
    }

    /// [`Self::current_lag`] with its own timeout for the ListOffsets RPC.
    ///
    /// An unassigned partition is the same Java `IllegalStateException` as
    /// [`Self::current_lag`].
    pub async fn current_lag_timeout(
        &mut self,
        partition: impl Into<TopicPartition>,
        timeout: Duration,
    ) -> Result<Option<i64>> {
        self.consumer.current_lag_timeout(partition, timeout).await
    }

    /// Fetch counters for the underlying consumer.
    #[must_use]
    pub fn metrics(&self) -> crate::ConsumerMetrics {
        self.consumer.metrics()
    }

    /// [`Self::metrics`], pausing while topic rows are copied.
    #[must_use]
    pub async fn metrics_async(&self) -> crate::ConsumerMetrics {
        self.consumer.metrics_async().await
    }

    /// Rebalance and offset-commit counts since join. No group or member labels.
    #[must_use]
    pub fn outcomes(&self) -> crate::metrics::GroupOutcomes {
        crate::metrics::GroupOutcomes {
            rebalances: self.m_rebalances.load(Ordering::Relaxed),
            commits_succeeded: self.m_commits_ok.load(Ordering::Relaxed),
            commits_failed: self.m_commits_failed.load(Ordering::Relaxed),
        }
    }

    /// Java `clientInstanceId` (KIP-714). Delegates to [`crate::Consumer::client_instance_id`].
    ///
    /// Returns [`crate::Uuid`] (Java `Uuid`).
    pub async fn client_instance_id(&mut self) -> Result<crate::Uuid> {
        self.consumer.client_instance_id().await
    }

    /// [`Self::client_instance_id`] with its own timeout (Java
    /// `clientInstanceId(Duration)`).
    pub async fn client_instance_id_timeout(&mut self, timeout: Duration) -> Result<crate::Uuid> {
        self.consumer.client_instance_id_timeout(timeout).await
    }

    /// Interrupt [`Self::poll`]. See [`crate::Consumer::wakeup`].
    pub fn wakeup(&self) {
        self.consumer.wakeup();
    }

    /// Cloneable handle for [`Self::wakeup`] from another task.
    #[must_use]
    pub fn wakeup_handle(&self) -> crate::WakeupHandle {
        self.consumer.wakeup_handle()
    }

    /// Metadata for `topic` (Java `partitionsFor`: leader, replicas, ISR, offline
    /// replicas, leader epoch).
    ///
    /// Waits up to
    /// [`ConsumerConfig::request_timeout`](crate::ConsumerConfig::request_timeout).
    pub async fn partitions_for(
        &mut self,
        topic: impl Into<String>,
    ) -> Result<Vec<crate::PartitionInfo>> {
        self.consumer.partitions_for(topic).await
    }

    /// [`Self::partitions_for`] with its own timeout (Java `partitionsFor(String,
    /// Duration)`).
    pub async fn partitions_for_timeout(
        &mut self,
        topic: impl Into<String>,
        timeout: Duration,
    ) -> Result<Vec<crate::PartitionInfo>> {
        self.consumer.partitions_for_timeout(topic, timeout).await
    }

    /// Cluster Metadata for every topic (Java `listTopics`).
    ///
    /// Waits up to
    /// [`ConsumerConfig::request_timeout`](crate::ConsumerConfig::request_timeout).
    pub async fn list_topics(&mut self) -> Result<Vec<crate::PartitionInfo>> {
        self.consumer.list_topics().await
    }

    /// [`Self::list_topics`] with its own timeout (Java `listTopics(Duration)`).
    pub async fn list_topics_timeout(
        &mut self,
        timeout: Duration,
    ) -> Result<Vec<crate::PartitionInfo>> {
        self.consumer.list_topics_timeout(timeout).await
    }

    /// Log-start offset for each partition.
    ///
    /// Waits up to
    /// [`ConsumerConfig::request_timeout`](crate::ConsumerConfig::request_timeout).
    pub async fn beginning_offsets(
        &mut self,
        partitions: impl IntoIterator<Item = impl Into<TopicPartition>>,
    ) -> Result<Vec<(TopicPartition, i64)>> {
        self.consumer.beginning_offsets(partitions).await
    }

    /// [`Self::beginning_offsets`] with its own timeout (Java
    /// `beginningOffsets(Collection, Duration)`).
    pub async fn beginning_offsets_timeout(
        &mut self,
        partitions: impl IntoIterator<Item = impl Into<TopicPartition>>,
        timeout: Duration,
    ) -> Result<Vec<(TopicPartition, i64)>> {
        self.consumer
            .beginning_offsets_timeout(partitions, timeout)
            .await
    }

    /// High-watermark offset for each partition.
    ///
    /// Waits up to
    /// [`ConsumerConfig::request_timeout`](crate::ConsumerConfig::request_timeout).
    pub async fn end_offsets(
        &mut self,
        partitions: impl IntoIterator<Item = impl Into<TopicPartition>>,
    ) -> Result<Vec<(TopicPartition, i64)>> {
        self.consumer.end_offsets(partitions).await
    }

    /// [`Self::end_offsets`] with its own timeout (Java `endOffsets(Collection,
    /// Duration)`).
    pub async fn end_offsets_timeout(
        &mut self,
        partitions: impl IntoIterator<Item = impl Into<TopicPartition>>,
        timeout: Duration,
    ) -> Result<Vec<(TopicPartition, i64)>> {
        self.consumer.end_offsets_timeout(partitions, timeout).await
    }

    /// ListOffsets timestamp: `EARLIEST_TIMESTAMP` (-2), `LATEST_TIMESTAMP` (-1),
    /// `MAX_TIMESTAMP` (-3), `EARLIEST_LOCAL_TIMESTAMP` (-4),
    /// `LATEST_TIERED_TIMESTAMP` (-5), or ms.
    ///
    /// Waits up to
    /// [`ConsumerConfig::request_timeout`](crate::ConsumerConfig::request_timeout).
    pub async fn list_offsets(
        &mut self,
        topic: impl Into<String>,
        partition: i32,
        timestamp: i64,
    ) -> Result<i64> {
        self.consumer
            .list_offsets(topic, partition, timestamp)
            .await
    }

    /// [`Self::list_offsets`] with its own timeout.
    pub async fn list_offsets_timeout(
        &mut self,
        topic: impl Into<String>,
        partition: i32,
        timestamp: i64,
        timeout: Duration,
    ) -> Result<i64> {
        self.consumer
            .list_offsets_timeout(topic, partition, timestamp, timeout)
            .await
    }

    /// [`Self::list_offsets`] for a [`TopicPartition`].
    pub async fn list_offset(
        &mut self,
        partition: impl Into<TopicPartition>,
        timestamp: i64,
    ) -> Result<i64> {
        self.consumer.list_offset(partition, timestamp).await
    }

    /// [`Self::list_offset`] with its own timeout.
    pub async fn list_offset_timeout(
        &mut self,
        partition: impl Into<TopicPartition>,
        timestamp: i64,
        timeout: Duration,
    ) -> Result<i64> {
        self.consumer
            .list_offset_timeout(partition, timestamp, timeout)
            .await
    }

    /// First offset at or after each timestamp (Java `offsetsForTimes`).
    ///
    /// A negative timestamp is Java `IllegalArgumentException` (`The target time
    /// cannot be negative`). [`crate::OffsetAndTimestamp::leader_epoch`] is Java
    /// `getLeaderEpoch`. Waits up to
    /// [`ConsumerConfig::request_timeout`](crate::ConsumerConfig::request_timeout).
    pub async fn offsets_for_times(
        &mut self,
        queries: impl IntoIterator<Item = (impl Into<TopicPartition>, i64)>,
    ) -> Result<Vec<(TopicPartition, Option<crate::OffsetAndTimestamp>)>> {
        self.consumer.offsets_for_times(queries).await
    }

    /// [`Self::offsets_for_times`] with its own timeout (Java `offsetsForTimes(Map,
    /// Duration)`).
    pub async fn offsets_for_times_timeout(
        &mut self,
        queries: impl IntoIterator<Item = (impl Into<TopicPartition>, i64)>,
        timeout: Duration,
    ) -> Result<Vec<(TopicPartition, Option<crate::OffsetAndTimestamp>)>> {
        self.consumer
            .offsets_for_times_timeout(queries, timeout)
            .await
    }
}
