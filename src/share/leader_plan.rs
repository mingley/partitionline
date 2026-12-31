//! Which broker leads each assigned partition.

use super::assignment::refill_stale_names;
use super::topics::fill_unique_topic_names;
use super::versions::share_ack_ownership_lost;
use super::{ShareGroup, ShareLeaderPlan};
use crate::consumer::Consumer;
use crate::error;
use crate::error::{Error, Result};
use crate::protocol::share::ShareFetchPartition;
use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::time::Instant;

pub(super) fn share_nodes_for(
    assigned: &[(Arc<str>, i32)],
    leaders: &HashMap<Arc<str>, Vec<i32>>,
) -> Vec<i32> {
    let mut nodes = Vec::new();
    let mut seen = HashSet::new();
    for (topic, partition) in assigned {
        let node = leaders
            .get(topic.as_ref())
            .and_then(|ids| {
                usize::try_from(*partition)
                    .ok()
                    .and_then(|index| ids.get(index))
            })
            .copied()
            .filter(|node| *node >= 0);
        if let Some(node) = node {
            Consumer::remember_node(&mut nodes, &mut seen, node);
        }
    }
    nodes
}

fn build_share_leader_plan(
    assigned: &[(Arc<str>, i32)],
    cluster: &crate::cluster::Cluster,
    plan: &mut ShareLeaderPlan,
    leader_topic: &mut Option<Arc<str>>,
    leader_ids: &mut Vec<i32>,
) -> Result<()> {
    clear_share_leader_plan(plan);
    *leader_topic = None;
    for (topic, partition) in assigned {
        if remember_share_leader_topic(leader_topic, topic) {
            let ids = cluster
                .leaders
                .get(topic.as_ref())
                .map(Vec::as_slice)
                .ok_or_else(|| Error::UnknownTopic(topic.as_ref().to_string()))?;
            leader_ids.clear();
            leader_ids.extend_from_slice(ids);
        }
        let node = share_partition_leader(topic, *partition, leader_ids)?;
        if !cluster.brokers.contains_key(&node) {
            return Err(Error::NoLeader {
                topic: topic.as_ref().to_owned(),
                partition: *partition,
            });
        }
        remember_share_leader(plan, node, topic, *partition);
    }
    prune_share_leader_plan(plan);
    Ok(())
}

/// Clear every planned partition list.
///
/// Topic names stay in the map so the next plan can reuse them.
fn clear_share_leader_plan(plan: &mut ShareLeaderPlan) {
    for topics in plan.values_mut() {
        for parts in topics.values_mut() {
            parts.clear();
        }
    }
}

/// Record `topic` as the one whose leader list is loaded.
///
/// Returns whether the caller must load that list. The same name keeps the
/// allocation already stored, including when `topic` is a different copy.
pub(super) fn remember_share_leader_topic(cached: &mut Option<Arc<str>>, topic: &Arc<str>) -> bool {
    if cached
        .as_ref()
        .is_some_and(|stored| stored.as_ref() == topic.as_ref())
    {
        return false;
    }
    *cached = Some(Arc::clone(topic));
    true
}

fn remember_share_leader(plan: &mut ShareLeaderPlan, node: i32, topic: &Arc<str>, partition: i32) {
    let topics = plan.entry(node).or_default();
    if let Some(parts) = topics.get_mut(topic.as_ref()) {
        parts.push(partition);
        return;
    }
    let _ = topics.insert(Arc::clone(topic), vec![partition]);
}

/// Drop topics left empty, and leaders that have none left.
///
/// A topic that still has partitions stays, including its list allocation.
fn prune_share_leader_plan(plan: &mut ShareLeaderPlan) {
    let nodes: Vec<i32> = plan.keys().copied().collect();
    let mut drop_nodes = Vec::new();
    for node in nodes {
        if let Some(topics) = plan.get_mut(&node) {
            prune_share_leader_topics(topics);
            if topics.is_empty() {
                drop_nodes.push(node);
            }
        }
    }
    for node in drop_nodes {
        let _removed = plan.remove(&node);
    }
}

fn prune_share_leader_topics(topics: &mut HashMap<Arc<str>, Vec<i32>>) {
    let mut pending = std::mem::take(topics);
    let mut kept = Vec::new();
    {
        let mut drain = pending.drain();
        for (key, parts) in &mut drain {
            if !parts.is_empty() {
                kept.push((key, parts));
            }
        }
    }
    if topics.capacity() < pending.capacity() {
        *topics = pending;
    }
    for (topic, parts) in kept {
        let _stored = topics.insert(topic, parts);
    }
}

pub(super) fn reserve_share_len<T>(items: &mut Vec<T>, count: usize) {
    if items.capacity() < count {
        items.reserve(count - items.len());
    }
}

pub(super) fn refill_share_partitions(
    dest: &mut Vec<ShareFetchPartition>,
    parts: &[i32],
    max_bytes: i32,
) {
    reserve_share_len(dest, parts.len());
    let mut used = 0usize;
    for &partition in parts {
        if let Some(slot) = dest.get_mut(used) {
            slot.partition = partition;
            slot.partition_max_bytes = max_bytes;
            slot.acknowledgements.clear();
        } else {
            dest.push(ShareFetchPartition {
                partition,
                partition_max_bytes: max_bytes,
                acknowledgements: Vec::new(),
            });
        }
        used = used.saturating_add(1);
    }
    dest.truncate(used);
}

fn share_partition_leader(topic: &str, partition: i32, leaders: &[i32]) -> Result<i32> {
    let idx = usize::try_from(partition).map_err(|_| Error::NoLeader {
        topic: topic.to_string(),
        partition,
    })?;
    leaders
        .get(idx)
        .copied()
        .filter(|&id| id >= 0)
        .ok_or_else(|| Error::NoLeader {
            topic: topic.to_string(),
            partition,
        })
}

impl Drop for ShareGroup {
    fn drop(&mut self) {
        // Leave waits for this task. Dropping the group without leave only
        // drops the handle, which would detach a heartbeat stuck in a broker
        // read. Abort it so the next poll of the runtime stops that call.
        if let Some(task) = self.hb_task.take() {
            task.abort();
        }
    }
}

impl ShareGroup {
    pub(super) async fn leaders_of(&mut self, deadline: Instant) -> Result<()> {
        // One stored name per topic. A fresh topic skips the metadata RPC
        // without copying that name again.
        fill_unique_topic_names(&mut self.metadata_names, &self.assigned);
        let mut stale = std::mem::take(&mut self.stale_metadata_names);
        refill_stale_names(&mut stale, &self.metadata_names, |topic| {
            self.consumer.topic_metadata_fresh(topic)
        });
        if !stale.is_empty() {
            let rest = deadline.saturating_duration_since(Instant::now());
            if rest.is_zero() {
                self.stale_metadata_names = stale;
                return Err(Error::Timeout);
            }
            // Cached leaders can be dialed while metadata reloads. A leader
            // that moves is opened afterward by the normal warm path.
            let cached = self.cached_share_nodes();
            let targets = self.share_dial_targets(&cached).await;
            if targets.is_empty() {
                let refreshed = self
                    .consumer
                    .refresh_metadata_timeout(Some(&stale), rest)
                    .await;
                self.stale_metadata_names = stale;
                refreshed?;
            } else {
                let wakeup = self.consumer.wakeup_flag();
                let wakeup_rx = self.consumer.subscribe_wakeup();
                let opened = Self::open_share_dials(
                    self.share_dial_config(),
                    targets,
                    deadline,
                    wakeup,
                    wakeup_rx,
                );
                let refreshed = self.consumer.refresh_metadata_timeout(Some(&stale), rest);
                let (opened, refreshed) = tokio::join!(opened, refreshed);
                self.store_opened_share_dials(opened);
                self.stale_metadata_names = stale;
                refreshed?;
            }
        } else {
            self.stale_metadata_names = stale;
        }
        build_share_leader_plan(
            &self.assigned,
            self.consumer.cluster(),
            &mut self.leader_plan,
            &mut self.leader_topic,
            &mut self.leader_ids,
        )
    }
}

/// Dial addresses for the leaders named in `nodes`.
///
/// Once every requested leader has an address, the scan stops. A partition
/// with no leader is skipped.
pub(super) fn share_node_addresses(
    nodes: &[i32],
    assigned: &[(Arc<str>, i32)],
    mut leader_of: impl FnMut(&str, i32) -> Option<(i32, String)>,
) -> HashMap<i32, String> {
    let wanted: HashSet<i32> = nodes.iter().copied().collect();
    let mut addresses = HashMap::new();
    if wanted.is_empty() {
        return addresses;
    }
    for (topic, part) in assigned {
        if addresses.len() == wanted.len() {
            break;
        }
        if let Some((node, addr)) = leader_of(topic.as_ref(), *part) {
            if wanted.contains(&node) && !addresses.contains_key(&node) {
                let _stored = addresses.insert(node, addr);
            }
        }
    }
    addresses
}

/// One KIP-951 CurrentLeader learned from a share fetch or acknowledge.
pub(super) struct ShareLeaderPatch {
    pub(super) topic: String,
    pub(super) partition: i32,
    leader_id: i32,
    pub(super) leader_epoch: i32,
}

/// Broker errors that can name the partition's new leader.
pub(super) fn share_leader_moved(code: i16) -> bool {
    share_ack_ownership_lost(code) || code == error::LEADER_NOT_AVAILABLE
}

pub(super) fn share_leader_patch(
    applied: bool,
    topic: &str,
    partition: i32,
    error_code: i16,
    leader_id: i32,
    leader_epoch: i32,
) -> Option<ShareLeaderPatch> {
    if applied && share_leader_moved(error_code) {
        Some(ShareLeaderPatch {
            topic: topic.to_owned(),
            partition,
            leader_id,
            leader_epoch,
        })
    } else {
        None
    }
}

pub(super) fn remember_share_leader_patch(
    patches: &mut Vec<ShareLeaderPatch>,
    slots: &mut HashMap<String, HashMap<i32, usize>>,
    patch: ShareLeaderPatch,
) {
    if let Some(parts) = slots.get_mut(patch.topic.as_str()) {
        if let Some(&slot) = parts.get(&patch.partition) {
            if let Some(existing) = patches.get_mut(slot) {
                if patch.leader_epoch >= existing.leader_epoch {
                    *existing = patch;
                }
            }
            return;
        }
        let slot = patches.len();
        let _stored = parts.insert(patch.partition, slot);
        patches.push(patch);
        return;
    }
    let mut parts = HashMap::new();
    let slot = patches.len();
    let _stored = parts.insert(patch.partition, slot);
    let _stored_topic = slots.insert(patch.topic.clone(), parts);
    patches.push(patch);
}

pub(super) fn index_share_leader_patches(
    patches: &[ShareLeaderPatch],
) -> HashMap<String, HashMap<i32, usize>> {
    let mut slots: HashMap<String, HashMap<i32, usize>> = HashMap::new();
    for (slot, patch) in patches.iter().enumerate() {
        if let Some(parts) = slots.get_mut(patch.topic.as_str()) {
            let _stored = parts.insert(patch.partition, slot);
            continue;
        }
        let mut parts = HashMap::new();
        let _stored = parts.insert(patch.partition, slot);
        let _stored_topic = slots.insert(patch.topic.clone(), parts);
    }
    slots
}

pub(super) fn reapply_share_leader_patches(consumer: &mut Consumer, patches: &[ShareLeaderPatch]) {
    for patch in patches {
        let _applied = consumer.apply_share_leader(
            &patch.topic,
            patch.partition,
            patch.leader_id,
            patch.leader_epoch,
        );
    }
}

#[cfg(test)]
fn reapply_share_leader_patches_on(
    cluster: &mut crate::cluster::Cluster,
    patches: &[ShareLeaderPatch],
) {
    for patch in patches {
        let _applied = cluster.apply_current_leader(
            &patch.topic,
            patch.partition,
            patch.leader_id,
            patch.leader_epoch,
        );
    }
}

#[cfg(test)]
mod tests;
