//! Beginning, end, lag and timestamp queries.

use super::assignment::require_partition;
use super::list_offsets::offset_lookup_deadline;
use super::metadata::topic_partition_ref;
use super::topic_partition::{OffsetAndTimestamp, TopicPartition};
use super::{reject_java_no_current_assignment, Consumer};
use crate::error::{Error, Result};
use crate::protocol::group::Topic;
use std::collections::{HashMap, HashSet};
use std::time::Duration;

impl Consumer {
    /// Log-start offset for each partition (`ListOffsets` earliest).
    ///
    /// Waits up to
    /// [`ConsumerConfig::request_timeout`](crate::ConsumerConfig::request_timeout).
    pub async fn beginning_offsets(
        &mut self,
        partitions: impl IntoIterator<Item = impl Into<TopicPartition>>,
    ) -> Result<Vec<(TopicPartition, i64)>> {
        let timeout = self.cfg.request_timeout;
        self.beginning_offsets_timeout(partitions, timeout).await
    }

    /// [`Self::beginning_offsets`] with its own timeout (Java
    /// `beginningOffsets(Collection, Duration)`).
    pub async fn beginning_offsets_timeout(
        &mut self,
        partitions: impl IntoIterator<Item = impl Into<TopicPartition>>,
        timeout: Duration,
    ) -> Result<Vec<(TopicPartition, i64)>> {
        self.offsets_at(partitions, crate::EARLIEST_TIMESTAMP, timeout)
            .await
    }

    /// High-watermark offset for each partition (`ListOffsets` latest).
    ///
    /// Waits up to
    /// [`ConsumerConfig::request_timeout`](crate::ConsumerConfig::request_timeout).
    pub async fn end_offsets(
        &mut self,
        partitions: impl IntoIterator<Item = impl Into<TopicPartition>>,
    ) -> Result<Vec<(TopicPartition, i64)>> {
        let timeout = self.cfg.request_timeout;
        self.end_offsets_timeout(partitions, timeout).await
    }

    /// [`Self::end_offsets`] with its own timeout (Java `endOffsets(Collection,
    /// Duration)`).
    pub async fn end_offsets_timeout(
        &mut self,
        partitions: impl IntoIterator<Item = impl Into<TopicPartition>>,
        timeout: Duration,
    ) -> Result<Vec<(TopicPartition, i64)>> {
        self.offsets_at(partitions, crate::LATEST_TIMESTAMP, timeout)
            .await
    }

    /// High watermark minus the delivered position (Java `currentLag`).
    ///
    /// Buffered records still count as lag. A position past the high
    /// watermark reports `0`. `None` when the high watermark is unknown
    /// (`-1`). An unassigned partition is Java `IllegalStateException`
    /// (`No current assignment for partition`).
    pub async fn current_lag(
        &mut self,
        partition: impl Into<TopicPartition>,
    ) -> Result<Option<i64>> {
        let timeout = self.cfg.request_timeout;
        self.current_lag_timeout(partition, timeout).await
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
        let tp = partition.into();
        let fetch_cursor = self
            .assigned_offset(&tp.topic, tp.partition)
            .ok_or_else(|| reject_java_no_current_assignment(&tp.topic, tp.partition))?;
        let pos = self.delivered_position(&tp.topic, tp.partition, fetch_cursor);
        let hw = self
            .list_offset_at(&tp.topic, tp.partition, crate::LATEST_TIMESTAMP, timeout)
            .await?
            .0;
        Ok(partition_lag(hw, pos))
    }

    /// First offset at or after each timestamp (Java `offsetsForTimes`).
    ///
    /// A negative timestamp is Java `IllegalArgumentException` (`The target time
    /// cannot be negative`). Use [`Self::beginning_offsets`] /
    /// [`Self::end_offsets`] (or [`Self::list_offsets`] with
    /// [`crate::EARLIEST_TIMESTAMP`] / [`crate::LATEST_TIMESTAMP`]) for those
    /// sentinels. Partitions with no matching record return `None`.
    /// [`OffsetAndTimestamp::leader_epoch`] is Java `getLeaderEpoch`. Waits up to
    /// [`ConsumerConfig::request_timeout`](crate::ConsumerConfig::request_timeout).
    pub async fn offsets_for_times(
        &mut self,
        queries: impl IntoIterator<Item = (impl Into<TopicPartition>, i64)>,
    ) -> Result<Vec<(TopicPartition, Option<OffsetAndTimestamp>)>> {
        let timeout = self.cfg.request_timeout;
        self.offsets_for_times_timeout(queries, timeout).await
    }

    /// [`Self::offsets_for_times`] with its own timeout (Java `offsetsForTimes(Map,
    /// Duration)`).
    pub async fn offsets_for_times_timeout(
        &mut self,
        queries: impl IntoIterator<Item = (impl Into<TopicPartition>, i64)>,
        timeout: Duration,
    ) -> Result<Vec<(TopicPartition, Option<OffsetAndTimestamp>)>> {
        let queries: Vec<(TopicPartition, i64)> = queries
            .into_iter()
            .map(|(tp, timestamp)| (tp.into(), timestamp))
            .collect();
        for (tp, timestamp) in &queries {
            if *timestamp < 0 {
                return Err(Error::protocol(format!(
                    "The target time for partition {tp} is {timestamp}. The target time cannot be negative."
                )));
            }
        }
        require_unique_offset_partitions(
            queries
                .iter()
                .map(|(tp, _)| (tp.topic.as_str(), tp.partition)),
        )?;
        let deadline = offset_lookup_deadline(timeout)?;
        let looked: Vec<(&str, i32, i64)> = queries
            .iter()
            .map(|(tp, timestamp)| (tp.topic.as_str(), tp.partition, *timestamp))
            .collect();
        let listed = self.list_offset_queries(&looked, deadline).await;
        if let Some(error) = listed.error {
            return Err(error);
        }
        let mut out = Vec::new();
        for ((tp, _), (offset, ts, epoch)) in queries.into_iter().zip(listed.values) {
            let found = if offset < 0 {
                None
            } else {
                Some(OffsetAndTimestamp {
                    offset,
                    timestamp: ts,
                    leader_epoch: (epoch >= 0).then_some(epoch),
                })
            };
            out.push((tp, found));
        }
        Ok(out)
    }

    pub(super) async fn offsets_at(
        &mut self,
        partitions: impl IntoIterator<Item = impl Into<TopicPartition>>,
        timestamp: i64,
        timeout: Duration,
    ) -> Result<Vec<(TopicPartition, i64)>> {
        let partitions: Vec<TopicPartition> = partitions.into_iter().map(Into::into).collect();
        require_unique_offset_partitions(partitions.iter().map(topic_partition_ref))?;
        let deadline = offset_lookup_deadline(timeout)?;
        let queries: Vec<(&str, i32, i64)> = partitions
            .iter()
            .map(|tp| (tp.topic.as_str(), tp.partition, timestamp))
            .collect();
        let listed = self.list_offset_queries(&queries, deadline).await;
        if let Some(error) = listed.error {
            return Err(error);
        }
        Ok(partitions
            .into_iter()
            .zip(listed.values)
            .map(|(tp, (offset, _, _))| (tp, offset))
            .collect())
    }
}

/// Java `SubscriptionState.partitionLag`: unknown watermark is empty, and a
/// position past the high watermark is zero rather than negative.
fn partition_lag(high_watermark: i64, position: i64) -> Option<i64> {
    if high_watermark < 0 || position < 0 {
        None
    } else {
        Some(high_watermark.saturating_sub(position).max(0))
    }
}

pub(super) fn require_list_offset_target(topic: &str, partition: i32) -> Result<()> {
    Topic::validate(topic)?;
    require_partition(partition)
}

pub(super) fn claim_topic_partition<'a>(
    seen: &mut HashMap<&'a str, HashSet<i32>>,
    topic: &'a str,
    partition: i32,
) -> bool {
    if let Some(parts) = seen.get_mut(topic) {
        return parts.insert(partition);
    }
    let mut parts = HashSet::new();
    let _ = parts.insert(partition);
    let _ = seen.insert(topic, parts);
    true
}

/// Check topic names.
///
/// An illegal name is still an error.
pub(super) fn validate_topic_partitions(partitions: &[TopicPartition]) -> Result<()> {
    for partition in partitions {
        Topic::validate(&partition.topic)?;
    }
    Ok(())
}

/// Reject a duplicate partition.
///
/// A repeated partition is still an error. A negative partition is still an
/// error.
pub(super) fn require_unique_offset_partitions<'a>(
    partitions: impl IntoIterator<Item = (&'a str, i32)>,
) -> Result<()> {
    let mut seen: HashMap<&str, HashSet<i32>> = HashMap::new();
    for (topic, partition) in partitions {
        require_list_offset_target(topic, partition)?;
        if !claim_topic_partition(&mut seen, topic, partition) {
            return Err(Error::protocol("duplicate offset partition"));
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests;
