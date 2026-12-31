//! Reading committed offsets.

use super::coordinator::group_decode_context;
use super::offset_topics::refill_topic_partitions;
use super::ConsumerGroup;
use crate::config::IsolationLevel;
use crate::consumer::{OffsetAndMetadata, TopicPartition};
use crate::error::{Error, Result};
use crate::group::offsets;
use crate::protocol::group::{
    decode_offset_fetch_response, FetchedOffset, FetchedOffsetTopic, OffsetFetchTopic,
    COORDINATOR_GROUP,
};
#[cfg(test)]
use crate::AutoOffsetReset;
use std::collections::{HashMap, HashSet};
use std::time::{Duration, Instant};

impl ConsumerGroup {
    /// Last committed offsets for the current assignment (`OffsetFetch`).
    ///
    /// Partitions with no committed offset return offset `-1`.
    /// Waits up to [`ConsumerConfig::request_timeout`](crate::ConsumerConfig::request_timeout).
    pub async fn committed(&mut self) -> Result<Vec<(TopicPartition, OffsetAndMetadata)>> {
        let assigned = self.consumer.assignment();
        self.committed_for(assigned).await
    }

    /// [`Self::committed`] with its own timeout (Java `committed(Duration)`).
    pub async fn committed_timeout(
        &mut self,
        timeout: Duration,
    ) -> Result<Vec<(TopicPartition, OffsetAndMetadata)>> {
        let assigned = self.consumer.assignment();
        self.committed_for_timeout(assigned, timeout).await
    }

    /// Last committed offsets for these partitions (`OffsetFetch`).
    ///
    /// Waits up to [`ConsumerConfig::request_timeout`](crate::ConsumerConfig::request_timeout).
    pub async fn committed_for(
        &mut self,
        partitions: impl IntoIterator<Item = impl Into<TopicPartition>>,
    ) -> Result<Vec<(TopicPartition, OffsetAndMetadata)>> {
        let timeout = self.cfg.request_timeout;
        self.committed_for_timeout(partitions, timeout).await
    }

    /// [`Self::committed_for`] with its own timeout.
    pub async fn committed_for_timeout(
        &mut self,
        partitions: impl IntoIterator<Item = impl Into<TopicPartition>>,
        timeout: Duration,
    ) -> Result<Vec<(TopicPartition, OffsetAndMetadata)>> {
        if self.consumer.take_wakeup() {
            return Err(Error::Wakeup);
        }
        let started = Instant::now();
        if self.kip848 {
            self.apply_pending_assignment().await?;
        }
        let partitions = crate::offsets::collect_bounded_partitions(partitions)?;
        if partitions.is_empty() {
            return Ok(Vec::new());
        }
        let mut topics = std::mem::take(&mut self.classic_fetch_topics);
        refill_topic_partitions(&mut topics, &partitions);
        let fetched = self
            .offset_fetch(&topics, timeout.saturating_sub(started.elapsed()))
            .await;
        self.classic_fetch_topics = topics;
        let fetched = fetched?;
        check_fetched_offsets(&fetched)?;
        let index = index_fetched_offsets(&fetched);
        let mut listed = Vec::with_capacity(partitions.len());
        for tp in partitions {
            let md = index
                .get(&(tp.topic.as_str(), tp.partition))
                .copied()
                .map(offset_and_metadata_from)
                .unwrap_or_else(|| OffsetAndMetadata::new(-1));
            listed.push((tp, md));
        }
        Ok(listed)
    }

    pub(super) async fn offset_fetch(
        &mut self,
        topics: &[OffsetFetchTopic],
        timeout: Duration,
    ) -> Result<Vec<FetchedOffsetTopic>> {
        if self.coord.offset_fetch_version == 10 {
            return self.fetch_offsets_v10(topics, timeout).await;
        }
        let require_stable = self.cfg.isolation_level == IsolationLevel::ReadCommitted;
        let (member_id, member_epoch) = if self.kip848 {
            (Some(self.member_id.as_str()), self.generation_id)
        } else {
            (None, -1)
        };
        let bootstrap_keys = self.consumer.copy_api_keys();
        let address_keys = self.consumer.copy_learned_broker_keys();
        let request = offsets::LegacyOffsetRequest::Fetch {
            group_id: &self.group_id,
            member_id,
            member_epoch,
            require_stable,
            topics: Some(topics),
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
        decode_offset_fetch_response(&mut body.clone(), version)
            .map_err(|e| group_decode_context(e, "OffsetFetch", version, body.len()))
    }
}

pub(crate) fn check_fetched_offsets(fetched: &[FetchedOffsetTopic]) -> Result<()> {
    for topic in fetched {
        for partition in &topic.partitions {
            if partition.has_error() {
                return Err(Error::broker(
                    partition.error_code,
                    format!("OffsetFetch {}-{}", topic.topic, partition.partition),
                ));
            }
        }
    }
    Ok(())
}

/// The last fetched commit for `topic`/`partition`.
///
/// A later copy of the same topic replaces an earlier partition, matching the
/// map used by [`committed_offset_map`].
pub(crate) fn index_fetched_offsets(
    fetched: &[FetchedOffsetTopic],
) -> HashMap<(&str, i32), &FetchedOffset> {
    let mut index = HashMap::new();
    for topic in fetched {
        // A later topic with the same name replaces earlier hits. Within one
        // topic, the first partition wins, matching `fetched_committed`.
        let mut seen_here = HashSet::new();
        for partition in &topic.partitions {
            if seen_here.insert(partition.partition) {
                let _ = index.insert((topic.topic.as_str(), partition.partition), partition);
            }
        }
    }
    index
}

#[cfg(test)]
pub(crate) fn fetched_committed<'a>(
    fetched: &'a [FetchedOffsetTopic],
    topic: &str,
    partition: i32,
) -> Option<&'a FetchedOffset> {
    let mut found = None;
    for item in fetched {
        if item.topic != topic {
            continue;
        }
        if let Some(part) = item
            .partitions
            .iter()
            .find(|part| part.partition == partition)
        {
            found = Some(part);
        }
    }
    found
}

pub(crate) fn offset_and_metadata_from(part: &FetchedOffset) -> OffsetAndMetadata {
    OffsetAndMetadata::from_wire(part.offset, part.leader_epoch, part.metadata.clone())
}

type CommittedOffsetIndex<'a> = HashMap<&'a str, HashMap<i32, &'a mut FetchedOffset>>;

/// Index validated rows in the decoded OffsetFetch reply. The final occurrence
/// of a partition wins, including when a broker repeats a topic section.
pub(crate) fn committed_offset_map(
    fetched: &mut [FetchedOffsetTopic],
) -> Result<CommittedOffsetIndex<'_>> {
    let mut map = CommittedOffsetIndex::new();
    for topic in fetched.iter_mut() {
        if topic.partitions.is_empty() {
            continue;
        }
        let parts = map.entry(topic.topic.as_str()).or_default();
        for partition in &mut topic.partitions {
            if partition.has_error() {
                return Err(Error::broker(
                    partition.error_code,
                    format!("OffsetFetch {}-{}", topic.topic, partition.partition),
                ));
            }
            let _previous = parts.insert(partition.partition, partition);
        }
    }
    Ok(map)
}

pub(super) fn expand_topic_partitions(topics: Vec<(String, Vec<i32>)>) -> Vec<(String, i32)> {
    let mut out = Vec::new();
    for (mut topic, partitions) in topics {
        let count = partitions.len();
        for (index, partition) in partitions.into_iter().enumerate() {
            let name = if index.saturating_add(1) == count {
                std::mem::take(&mut topic)
            } else {
                topic.clone()
            };
            out.push((name, partition));
        }
    }
    out
}

pub(crate) fn committed_offset_pairs(
    map: CommittedOffsetIndex<'_>,
) -> Vec<(TopicPartition, OffsetAndMetadata)> {
    let mut out = Vec::new();
    for (topic, parts) in map {
        for (partition, row) in parts {
            let metadata = OffsetAndMetadata::from_wire(
                row.offset,
                row.leader_epoch,
                std::mem::take(&mut row.metadata),
            );
            out.push((TopicPartition::new(topic, partition), metadata));
        }
    }
    out
}

#[cfg(test)]
fn committed_starts(
    wanted: &[(String, i32)],
    fetched: &[FetchedOffsetTopic],
    reset: AutoOffsetReset,
) -> Result<Vec<(String, i32, i64)>> {
    check_fetched_offsets(fetched)?;
    let mut out = Vec::with_capacity(wanted.len());
    for (topic, part) in wanted {
        let committed = fetched_committed(fetched, topic, *part)
            .map(|part| part.offset)
            .unwrap_or(OffsetAndMetadata::INVALID_OFFSET);
        let start = if committed >= 0 {
            committed
        } else {
            match reset {
                AutoOffsetReset::Earliest | AutoOffsetReset::Latest => {
                    return Err(Error::protocol(
                        "auto.offset.reset needs ListOffsets at assign",
                    ));
                }
                AutoOffsetReset::None => {
                    return Err(Error::protocol(format!(
                        "no committed offset for {topic}-{part}"
                    )));
                }
            }
        };
        out.push((topic.clone(), *part, start));
    }
    Ok(out)
}

#[cfg(test)]
mod tests;
