//! Leader epochs and log truncation (KIP-320).

use super::list_offsets::{remaining_offset_timeout, PreparedListOffsets};
use super::reuse::{fill_reused_topics, keep_buf};
use super::Consumer;
use crate::cluster::Cluster;
use crate::error;
use crate::error::{Error, Result};
use crate::protocol::api_keys::{pick_version, OFFSET_FOR_LEADER_EPOCH};
use crate::protocol::epoch::{
    decode_offset_for_leader_epoch_topics_response, encode_borrowed_offset_for_leader_epoch_topics,
    OffsetForLeaderPartition, OffsetForLeaderTopicResult,
};
use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::time::Instant;

impl Consumer {
    pub(super) async fn recover_leader_epoch(
        &mut self,
        topic: &str,
        partition: i32,
        deadline: Instant,
    ) -> Result<()> {
        let topic: Arc<str> = Arc::from(topic);
        self.recover_leader_epochs(&[(topic, partition)], deadline)
            .await
    }

    fn offset_for_leader_epoch_version(&self, node: i32) -> Result<i16> {
        let uses_bootstrap = !self.conns.contains_key(&node)
            && self
                .cluster
                .brokers
                .get(&node)
                .is_some_and(|addr| addr == self.conn.addr());
        let version = if uses_bootstrap {
            self.versions
                .get(&OFFSET_FOR_LEADER_EPOCH)
                .and_then(|v| pick_version(v.min_version, v.max_version, 0, 4))
        } else {
            self.leader_epoch_ranges
                .get(&node)
                .copied()
                .and_then(|(min_version, max_version)| pick_version(min_version, max_version, 0, 4))
        };
        version.ok_or_else(|| {
            Error::Unsupported("broker does not support OffsetForLeaderEpoch v0-4".into())
        })
    }

    pub(super) async fn recover_leader_epochs(
        &mut self,
        coords: &[(Arc<str>, i32)],
        deadline: Instant,
    ) -> Result<()> {
        let mut names = std::mem::take(&mut self.epoch_topics);
        let mut fetched = std::mem::take(&mut self.epoch_fetched);
        let result = self
            .recover_leader_epochs_with(&mut names, &mut fetched, coords, deadline)
            .await;
        self.restore_epoch_topics(names);
        keep_buf(&mut self.epoch_fetched, fetched);
        result
    }

    async fn recover_leader_epochs_with(
        &mut self,
        names: &mut Vec<String>,
        fetched: &mut Vec<i32>,
        coords: &[(Arc<str>, i32)],
        deadline: Instant,
    ) -> Result<()> {
        if coords.is_empty() {
            return Ok(());
        }
        if Instant::now() >= deadline {
            return Err(Error::Timeout);
        }
        // Preferred replica may have returned the fence; OffsetForLeaderEpoch is leader-only.
        // Refresh Metadata first so `current_leader_epoch` is not the value that just fenced us.
        for (topic, partition) in coords {
            let _ = self.preferred.remove(topic, *partition);
        }
        fill_reused_topics(names, coords.iter().map(|(topic, _)| topic.as_ref()));
        names.sort();
        self.refresh_metadata_timeout(
            Some(names),
            remaining_offset_timeout(deadline, Instant::now()),
        )
        .await?;
        let mut remaining: Vec<(&str, i32)> = coords
            .iter()
            .map(|(topic, partition)| (topic.as_ref(), *partition))
            .collect();
        remaining.sort();
        remaining.dedup();
        loop {
            if remaining.is_empty() {
                return Ok(());
            }
            let mut leaders = crate::cluster::LeaderList::new();
            let mut missing_leader = false;
            for (topic, partition) in &remaining {
                if leaders.node(&self.cluster, topic, *partition).is_err() {
                    missing_leader = true;
                    break;
                }
            }
            if missing_leader {
                if Instant::now() >= deadline {
                    return Err(Error::Timeout);
                }
                self.refresh_metadata_timeout(
                    Some(names),
                    remaining_offset_timeout(deadline, Instant::now()),
                )
                .await?;
                leaders = crate::cluster::LeaderList::new();
            }
            let mut by_leader: HashMap<i32, Vec<(&str, i32)>> = HashMap::new();
            let mut retry = Vec::new();
            for (topic, partition) in remaining {
                match leaders.node(&self.cluster, topic, partition) {
                    Ok(node) => by_leader.entry(node).or_default().push((topic, partition)),
                    Err(_) => retry.push((topic, partition)),
                }
            }
            let mut nodes: Vec<i32> = by_leader.keys().copied().collect();
            nodes.sort_unstable();
            if nodes.len() > 1 {
                self.recover_epochs_parallel(&mut by_leader, &nodes, deadline, &mut retry)
                    .await?;
                remaining = retry;
                remaining.sort();
                remaining.dedup();
                if remaining.is_empty() {
                    return Ok(());
                }
                if Instant::now() >= deadline {
                    return Err(Error::Timeout);
                }
                fill_reused_topics(
                    names,
                    remaining.iter().map(|(topic, _): &(&str, i32)| *topic),
                );
                names.sort();
                self.refresh_metadata_timeout(
                    Some(names),
                    remaining_offset_timeout(deadline, Instant::now()),
                )
                .await?;
                continue;
            }
            for node in nodes {
                let Some(parts) = by_leader.remove(&node) else {
                    continue;
                };
                if Instant::now() >= deadline {
                    return Err(Error::Timeout);
                }
                self.connect_node(node, deadline).await?;
                let version = self.offset_for_leader_epoch_version(node)?;
                self.ensure_cursor_index();
                push_fetched_epochs(&mut *fetched, &parts, |topic, partition| {
                    self.last_fetched_epoch(topic, partition)
                });
                let topics = offset_for_leader_epoch_topics(&self.cluster, fetched, &parts);
                let mut encoded = bytes::BytesMut::new();
                encode_borrowed_offset_for_leader_epoch_topics(&mut encoded, version, &topics)?;
                let body = {
                    let request_deadline = crate::net::Deadline::from_std(deadline);
                    request_deadline.check_expired()?;
                    let conn = self.broker_conn_mut(node)?;
                    conn.roundtrip_deadline(
                        OFFSET_FOR_LEADER_EPOCH,
                        version,
                        |buf| {
                            buf.extend_from_slice(&encoded);
                            Ok(())
                        },
                        request_deadline,
                    )
                    .await
                };
                let body = match body {
                    Ok(b) => b,
                    Err(e) if e.is_retriable() => {
                        self.drop_broker_conn(node).await;
                        retry.extend(parts);
                        continue;
                    }
                    Err(e) => return Err(e),
                };
                match decode_offset_for_leader_epoch_topics_response(&mut body.clone(), version) {
                    Ok((got, ..)) => {
                        let more = self.apply_epoch_end_offsets(&parts, &got)?;
                        if !more.is_empty() {
                            self.drop_broker_conn(node).await;
                            retry.extend(more);
                        }
                    }
                    Err(e) if e.is_retriable() => {
                        self.drop_broker_conn(node).await;
                        retry.extend(parts);
                    }
                    Err(e) => return Err(e),
                }
            }
            remaining = retry;
            remaining.sort();
            remaining.dedup();
            if remaining.is_empty() {
                return Ok(());
            }
            if Instant::now() >= deadline {
                return Err(Error::Timeout);
            }
            fill_reused_topics(
                names,
                remaining.iter().map(|(topic, _): &(&str, i32)| *topic),
            );
            names.sort();
            self.refresh_metadata_timeout(
                Some(names),
                remaining_offset_timeout(deadline, Instant::now()),
            )
            .await?;
        }
    }

    async fn recover_epochs_parallel<'a>(
        &mut self,
        by_leader: &mut HashMap<i32, Vec<(&'a str, i32)>>,
        nodes: &[i32],
        deadline: Instant,
        retry: &mut Vec<(&'a str, i32)>,
    ) -> Result<()> {
        let mut prepared = Vec::new();
        let mut parts_of: HashMap<i32, Vec<(&str, i32)>> = HashMap::new();
        self.warm_leader_conns(nodes, deadline).await;
        for node in nodes {
            let Some(parts) = by_leader.remove(node) else {
                continue;
            };
            if Instant::now() >= deadline {
                return Err(Error::Timeout);
            }
            self.connect_node(*node, deadline).await?;
            let version = self.offset_for_leader_epoch_version(*node)?;
            self.ensure_cursor_index();
            let mut fetched = Vec::with_capacity(parts.len());
            push_fetched_epochs(&mut fetched, &parts, |topic, partition| {
                self.last_fetched_epoch(topic, partition)
            });
            let topics = offset_for_leader_epoch_topics(&self.cluster, &fetched, &parts);
            let mut payload = bytes::BytesMut::new();
            encode_borrowed_offset_for_leader_epoch_topics(&mut payload, version, &topics)?;
            let uses_bootstrap = !self.conns.contains_key(node)
                && self
                    .cluster
                    .brokers
                    .get(node)
                    .is_some_and(|addr| addr == self.conn.addr());
            let _ = parts_of.insert(*node, parts);
            prepared.push(PreparedListOffsets {
                node: *node,
                api_key: OFFSET_FOR_LEADER_EPOCH,
                version,
                indexes: Vec::new(),
                payload: payload.freeze(),
                uses_bootstrap,
            });
        }
        let mut flights = self.exchange_list_offsets(prepared, deadline).await;
        flights.sort_by_key(|flight| flight.node);
        for flight in flights {
            let Some(parts) = parts_of.remove(&flight.node) else {
                continue;
            };
            let body = match flight.body.ok_or(Error::Timeout)? {
                Ok(body) => body,
                Err(error) if error.is_retriable() => {
                    self.drop_broker_conn(flight.node).await;
                    retry.extend(parts);
                    continue;
                }
                Err(error) => return Err(error),
            };
            match decode_offset_for_leader_epoch_topics_response(&mut body.clone(), flight.version)
            {
                Ok((got, ..)) => {
                    let more = self.apply_epoch_end_offsets(&parts, &got)?;
                    if !more.is_empty() {
                        self.drop_broker_conn(flight.node).await;
                        retry.extend(more);
                    }
                }
                Err(error) if error.is_retriable() => {
                    self.drop_broker_conn(flight.node).await;
                    retry.extend(parts);
                }
                Err(error) => return Err(error),
            }
        }
        Ok(())
    }

    fn apply_epoch_end_offsets<'a>(
        &mut self,
        requested: &[(&'a str, i32)],
        topics: &[OffsetForLeaderTopicResult],
    ) -> Result<Vec<(&'a str, i32)>> {
        self.ensure_cursor_index();
        let mut cluster = std::mem::take(&mut self.cluster);
        let mut dropped: Vec<(String, i32)> = Vec::new();
        let outcome = walk_epoch_topics(
            &mut cluster,
            requested,
            topics,
            |topic, partition, epoch, end_offset| {
                let assigned = self.cursor_at(topic, partition);
                if let Some(off) = assigned {
                    if let Some(next) = truncated_fetch_offset(off, end_offset) {
                        self.advance(topic, partition, next);
                        self.set_last_fetched_epoch(topic, partition, epoch);
                        dropped.push((topic.to_owned(), partition));
                    }
                }
            },
        );
        self.cluster = cluster;
        let drop_parts: Vec<(&str, i32)> = dropped
            .iter()
            .map(|(topic, partition)| (topic.as_str(), *partition))
            .collect();
        self.drop_pending_many(&drop_parts);
        outcome
    }
}

/// Next fetch offset when `position` sits past the epoch end.
///
/// [`crate::protocol::epoch::EpochEndOffset::UNDEFINED_EPOCH_OFFSET`] is not a
/// log position. A successful lookup with that sentinel must not rewind.
fn truncated_fetch_offset(position: i64, end_offset: i64) -> Option<i64> {
    if end_offset >= 0 && position > end_offset {
        Some(end_offset)
    } else {
        None
    }
}

fn offset_for_leader_epoch_topics<'a>(
    cluster: &Cluster,
    last_fetched: &[i32],
    parts: &[(&'a str, i32)],
) -> Vec<(&'a str, Vec<OffsetForLeaderPartition>)> {
    let mut epochs = crate::cluster::EpochList::new();
    let mut groups: Vec<(&str, Vec<OffsetForLeaderPartition>)> = Vec::new();
    let mut slots: HashMap<&str, usize> = HashMap::new();
    for (index, (topic, partition)) in parts.iter().enumerate() {
        let current = epochs.epoch(cluster, topic, *partition);
        // KIP-320: current_leader_epoch fences the leader. The epoch to resolve
        // is the one already fetched. An unknown fetch epoch keeps the current
        // epoch so a broker does not treat -1 as older than the log.
        let looked_up = last_fetched
            .get(index)
            .copied()
            .filter(|epoch| *epoch >= 0)
            .unwrap_or(current);
        let part = OffsetForLeaderPartition::new(*partition, current, looked_up);
        if let Some(slot) = slots.get(*topic).copied() {
            if let Some((_, stored)) = groups.get_mut(slot) {
                stored.push(part);
            } else {
                let slot = groups.len();
                groups.push((*topic, vec![part]));
                let _ = slots.insert(*topic, slot);
            }
        } else {
            let slot = groups.len();
            groups.push((*topic, vec![part]));
            let _ = slots.insert(*topic, slot);
        }
    }
    for (_, partitions) in &mut groups {
        partitions.sort_by_key(|partition| partition.partition);
    }
    groups
}

#[cfg(test)]
pub(super) fn epoch_at(epochs: &HashMap<String, Vec<i32>>, topic: &str, partition: i32) -> i32 {
    usize::try_from(partition)
        .ok()
        .and_then(|index| {
            epochs
                .get(topic)
                .and_then(|values| values.get(index).copied())
        })
        .unwrap_or(crate::RecordBatch::NO_PARTITION_LEADER_EPOCH)
}

fn push_fetched_epochs(
    out: &mut Vec<i32>,
    parts: &[(&str, i32)],
    mut epoch_of: impl FnMut(&str, i32) -> i32,
) {
    out.clear();
    for (topic, partition) in parts {
        out.push(epoch_of(topic, *partition));
    }
}

fn walk_epoch_topics<'a, F>(
    cluster: &mut Cluster,
    requested: &[(&'a str, i32)],
    topics: &[OffsetForLeaderTopicResult],
    mut on_success: F,
) -> Result<Vec<(&'a str, i32)>>
where
    F: FnMut(&str, i32, i32, i64),
{
    let mut seen: HashMap<&str, HashSet<i32>> = HashMap::new();
    let mut requested_at: HashMap<(&str, i32), &str> = HashMap::with_capacity(requested.len());
    for &(name, partition) in requested {
        if let std::collections::hash_map::Entry::Vacant(slot) =
            requested_at.entry((name, partition))
        {
            let _ = slot.insert(name);
        }
    }
    let mut retry = Vec::new();
    for topic in topics {
        let answered = seen.entry(topic.topic.as_str()).or_default();
        for partition in &topic.partitions {
            let _ = answered.insert(partition.partition);
            if partition.error_code == 0 {
                cluster.set_leader_epoch(&topic.topic, partition.partition, partition.leader_epoch);
                on_success(
                    topic.topic.as_str(),
                    partition.partition,
                    partition.leader_epoch,
                    partition.end_offset,
                );
            } else {
                let error = Error::broker(
                    partition.error_code,
                    format!(
                        "OffsetForLeaderEpoch {}-{}",
                        topic.topic, partition.partition
                    ),
                );
                let fence = partition.error_code == error::FENCED_LEADER_EPOCH
                    || partition.error_code == error::UNKNOWN_LEADER_EPOCH;
                if error.is_retriable() || fence {
                    cluster.invalidate_topic(&topic.topic);
                    if let Some(name) = requested_at
                        .get(&(topic.topic.as_str(), partition.partition))
                        .copied()
                    {
                        retry.push((name, partition.partition));
                    }
                } else {
                    return Err(error);
                }
            }
        }
    }
    for (topic, partition) in requested {
        let answered = seen
            .get(*topic)
            .is_some_and(|parts| parts.contains(partition));
        if !answered {
            retry.push((*topic, *partition));
        }
    }
    Ok(retry)
}

#[cfg(test)]
mod tests;
