//! Which replica to fetch from.

#[cfg(test)]
use super::epochs::epoch_at;
use super::metadata::cached_epoch;
use super::partition_map::PartitionMap;
use super::record::TopicName;
use crate::cluster::Cluster;
use crate::protocol::fetch::FetchPartition;
use crate::protocol::records::SlotList;
use std::collections::HashMap;

type PreferredEpochs = (TopicName, SlotList<(i32, i32)>);

/// Preferred partitions and the leader epoch cached for each one.
///
/// Pause every 1,024 partitions. Keep a single replica inline so canceling
/// a refresh need not free one allocation per single-partition topic.
pub(super) fn snapshot_preferred_epochs(
    preferred: &PartitionMap<i32>,
    cluster: &Cluster,
) -> Vec<PreferredEpochs> {
    let mut out = Vec::with_capacity(preferred.topics.len());
    for (topic, partitions) in &preferred.topics {
        let epochs = cluster.leader_epochs_of(topic.as_str());
        let mut rows = if partitions.len() <= 1 {
            SlotList::Empty
        } else {
            SlotList::Many(Vec::with_capacity(partitions.len()))
        };
        for partition in partitions.keys().copied() {
            rows.push((partition, cached_epoch(epochs, partition)));
        }
        out.push((topic.clone(), rows));
    }
    out
}

/// Drop a preferred replica when its leader epoch changed.
///
/// Pause every 1,024 partitions. Finished slices stay dropped.
pub(super) fn drop_stale_preferred(
    preferred: &mut PartitionMap<i32>,
    cluster: &Cluster,
    watched: &[PreferredEpochs],
) {
    for (topic, rows) in watched {
        let epochs = cluster.leader_epochs_of(topic.as_str());
        for &(partition, previous) in rows {
            if cached_epoch(epochs, partition) != previous {
                let _removed = preferred.remove(topic.as_str(), partition);
            }
        }
    }
}

/// True when every partition on `node` is a rack hint for a different leader.
pub(super) fn is_preferred_only_target<T>(
    preferred: &PartitionMap<i32>,
    cluster: &Cluster,
    node: i32,
    by_leader: &HashMap<i32, HashMap<T, Vec<FetchPartition>>>,
) -> bool
where
    T: std::hash::Hash + Eq + AsRef<str>,
{
    let Some(by_topic) = by_leader.get(&node) else {
        return false;
    };
    let mut leaders = crate::cluster::LeaderList::new();
    let mut saw_partition = false;
    for (topic, parts) in by_topic {
        for part in parts {
            saw_partition = true;
            if preferred.get(topic.as_ref(), part.partition).copied() != Some(node) {
                return false;
            }
            match leaders.node(cluster, topic.as_ref(), part.partition) {
                Ok(leader) if leader != node => {}
                _ => return false,
            }
        }
    }
    saw_partition
}

/// Move partitions off a preferred replica that could not be dialed.
///
/// The hint is dropped and the partitions return to their metadata leaders.
/// A node that is itself the leader is left unchanged so the caller reports
/// the connection failure.
pub(super) fn reroute_unreachable_preferred<T>(
    preferred: &mut PartitionMap<i32>,
    cluster: &Cluster,
    node: i32,
    by_leader: &mut HashMap<i32, HashMap<T, Vec<FetchPartition>>>,
) -> bool
where
    T: std::hash::Hash + Eq + Clone + AsRef<str> + std::borrow::Borrow<str>,
{
    if !is_preferred_only_target(preferred, cluster, node, by_leader) {
        return false;
    }
    let Some(by_topic) = by_leader.remove(&node) else {
        return false;
    };
    let mut leaders = crate::cluster::LeaderList::new();
    for (topic, parts) in by_topic {
        for part in parts {
            let leader = leaders
                .node(cluster, topic.as_ref(), part.partition)
                .unwrap_or(node);
            if leader != node {
                let _removed = preferred.remove(topic.as_ref(), part.partition);
            }
            let topics = by_leader.entry(leader).or_default();
            if let Some(slot) = topics.get_mut(topic.as_ref()) {
                slot.push(part);
            } else {
                let _ = topics.insert(topic.clone(), vec![part]);
            }
        }
    }
    true
}

/// Use a rack-local replica only when its address is already cached.
///
/// Fetch can name a preferred replica before Metadata or NodeEndpoints have
/// supplied a dialable host. That id stays remembered, and this fetch uses the
/// leader until the address arrives.
pub(super) fn fetch_target(
    preferred: Option<i32>,
    preferred_known: bool,
    leader: Option<i32>,
) -> Option<i32> {
    match preferred {
        Some(node) if preferred_known => Some(node),
        _ => leader,
    }
}

/// Preferred replicas belong to a leader epoch. Drop one when that epoch changes.
#[cfg(test)]
fn preferred_partitions_to_drop(
    preferred: &[(String, i32)],
    previous: &HashMap<String, Vec<i32>>,
    current: &HashMap<String, Vec<i32>>,
) -> Vec<(String, i32)> {
    preferred
        .iter()
        .filter(|(topic, partition)| {
            epoch_at(previous, topic, *partition) != epoch_at(current, topic, *partition)
        })
        .cloned()
        .collect()
}

#[cfg(test)]
mod tests;
